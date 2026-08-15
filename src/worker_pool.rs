// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    compaction::worker::run as run_compaction,
    flush::worker::run as run_flush,
    journal::manager::EvictionWatermark,
    maintenance::{ClaimedMaintenance, ClaimedTask, MaintenanceKind},
    poison_dart::PoisonDart,
    stats::Stats,
    supervisor::Supervisor,
};
use lsm_tree::AbstractTree;
use std::{
    borrow::Cow,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{atomic::AtomicUsize, Arc, Mutex},
    thread::JoinHandle,
};

pub enum WorkerMessage {
    Maintenance,
    Close,
}

impl std::fmt::Debug for WorkerMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Maintenance => Cow::Borrowed("WorkerMessage:Maintenance"),
                Self::Close => Cow::Borrowed("WorkerMessage:Close"),
            }
        )
    }
}

type WorkerHandle = JoinHandle<Result<(), crate::Error>>;

pub(crate) struct WorkerStartFailure {
    pub(crate) worker_index: usize,
    pub(crate) workers_started: usize,
    pub(crate) primary: crate::Error,
}

struct ActiveWorkerGuard(Arc<AtomicUsize>);

impl ActiveWorkerGuard {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(feature = "test-faults")]
        crate::test_faults::record_worker_started();
        Self(counter)
    }
}

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(feature = "test-faults")]
        crate::test_faults::record_worker_stopped();
    }
}

pub struct WorkerPool {
    thread_handles: Mutex<Vec<WorkerHandle>>,
    pub(crate) rx: flume::Receiver<WorkerMessage>,
    pub(crate) sender: flume::Sender<WorkerMessage>,
}

impl WorkerPool {
    pub fn prepare(pool_size: usize) -> Self {
        let (sender, rx) = flume::bounded(pool_size.max(1));

        Self {
            thread_handles: Mutex::default(),
            rx,
            sender,
        }
    }

    pub(crate) fn start(
        &self,
        pool_size: usize,
        supervisor: &Supervisor,
        stats: &Arc<Stats>,
        poison_dart: &PoisonDart,
        thread_counter: &Arc<AtomicUsize>,
    ) -> Result<usize, WorkerStartFailure> {
        log::debug!("Starting worker pool with {pool_size} threads");

        let mut thread_handles = self.thread_handles.lock().expect("lock is poisoned");
        debug_assert!(thread_handles.is_empty());
        for i in 0..pool_size {
            #[cfg(feature = "test-faults")]
            if crate::test_faults::maybe_fail_worker_spawn(i) {
                let failure = WorkerStartFailure {
                    worker_index: i,
                    workers_started: thread_handles.len(),
                    primary: std::io::Error::other("injected maintenance worker spawn failure")
                        .into(),
                };
                drop(thread_handles);
                self.close_and_join();
                return Err(failure);
            }

            let active_worker = ActiveWorkerGuard::new(thread_counter.clone());
            let spawn = std::thread::Builder::new()
                .name("fjall:worker".to_string())
                .spawn({
                    log::trace!("Starting fjall worker thread #{i}");

                    let worker_state = WorkerState {
                        worker_id: i,
                        rx: self.rx.clone(),
                        supervisor: supervisor.clone(),
                        stats: stats.clone(),
                        sender: self.sender.clone(),
                    };

                    let poison_dart = poison_dart.clone();

                    move || {
                        let _active_worker = active_worker;
                        match catch_unwind(AssertUnwindSafe(|| loop {
                            match worker_tick(&worker_state) {
                                Ok(true) => {
                                    log::debug!("Worker #{i} closes because DB is dropping");
                                    return Ok(());
                                }
                                Ok(false) => {}
                                Err(error) => {
                                    log::error!("Worker #{i} crashed: {error:?}");
                                    poison_dart.poison();
                                    worker_state.supervisor.notify_journal_progress();
                                    return Err(error);
                                }
                            }
                        })) {
                            Ok(result) => result,
                            Err(_) => {
                                let error = worker_state.supervisor.retain_maintenance_error(
                                    crate::Error::maintenance_worker_panicked(),
                                );
                                poison_dart.poison();
                                Err(error)
                            }
                        }
                    }
                });
            let handle = match spawn {
                Ok(handle) => handle,
                Err(primary) => {
                    let failure = WorkerStartFailure {
                        worker_index: i,
                        workers_started: thread_handles.len(),
                        primary: primary.into(),
                    };
                    drop(thread_handles);
                    self.close_and_join();
                    return Err(failure);
                }
            };
            thread_handles.push(handle);
        }

        Ok(thread_handles.len())
    }

    pub(crate) fn close_and_join(&self) {
        let handles = {
            let mut registered = self.thread_handles.lock().expect("lock is poisoned");
            std::mem::take(&mut *registered)
        };

        for _ in 0..handles.len() {
            if self.sender.send(WorkerMessage::Close).is_err() {
                break;
            }
        }

        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    log::debug!("Maintenance worker exited with retained terminal: {error:?}");
                }
                Err(_) => {
                    log::error!("Maintenance worker escaped its panic boundary");
                }
            }
        }
    }
}

struct WorkerState {
    worker_id: usize,
    supervisor: Supervisor,
    rx: flume::Receiver<WorkerMessage>,
    sender: flume::Sender<WorkerMessage>,
    stats: Arc<Stats>,
}

fn worker_tick(ctx: &WorkerState) -> crate::Result<bool> {
    let item = match ctx.rx.recv() {
        Ok(item) => item,
        Err(_) if ctx.supervisor.maintenance.is_shutting_down() => return Ok(true),
        Err(_) => {
            let error = ctx
                .supervisor
                .retain_maintenance_error(crate::Error::maintenance_channel_closed());
            return Err(error);
        }
    };

    log::trace!("Worker #{} got message: {item:?}", ctx.worker_id);

    match item {
        WorkerMessage::Close => {
            return Ok(true);
        }
        WorkerMessage::Maintenance => {
            while ctx.supervisor.current_maintenance_error().is_none() {
                let Some(task) = ctx.supervisor.claim_maintenance() else {
                    break;
                };
                let recovered = task.is_recovered();

                let task_result =
                    catch_unwind(AssertUnwindSafe(|| run_maintenance_task(ctx, &task)));
                let task_result = match task_result {
                    Ok(result) => result,
                    Err(_) => {
                        return finish_failed_task(
                            ctx,
                            &task,
                            crate::Error::maintenance_worker_panicked(),
                        );
                    }
                };

                match task_result {
                    Ok(metadata_debt_remains) => {
                        if let Err(error) = ctx.supervisor.complete_maintenance(
                            &task,
                            metadata_debt_remains,
                            &ctx.sender,
                        ) {
                            return finish_failed_task(ctx, &task, error);
                        }
                        if recovered {
                            break;
                        }
                    }
                    Err(error) => return finish_failed_task(ctx, &task, error),
                }
            }
        }
    }

    Ok(false)
}

#[cfg(feature = "test-faults")]
pub(crate) fn run_next_maintenance(database: &crate::Database) -> crate::Result<bool> {
    let Some(task) = database.supervisor.claim_maintenance() else {
        return Ok(false);
    };
    let ctx = WorkerState {
        worker_id: usize::MAX,
        supervisor: database.supervisor.clone(),
        rx: database.worker_pool.rx.clone(),
        sender: database.worker_pool.sender.clone(),
        stats: database.stats.clone(),
    };

    match run_maintenance_task(&ctx, &task) {
        Ok(metadata_debt_remains) => {
            ctx.supervisor
                .complete_maintenance(&task, metadata_debt_remains, &ctx.sender)?;
            Ok(true)
        }
        Err(error) => finish_failed_test_task(&ctx, &task, error),
    }
}

fn run_maintenance_task(ctx: &WorkerState, task: &ClaimedMaintenance) -> crate::Result<bool> {
    #[cfg(feature = "test-faults")]
    if matches!(
        task,
        ClaimedMaintenance::Keyspace(ClaimedTask {
            kind: MaintenanceKind::Flush,
            ..
        })
    ) {
        crate::test_faults::maybe_pause_flush_start();
    }
    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_panic_maintenance_task();

    match task {
        ClaimedMaintenance::Keyspace(task) => {
            match task.kind {
                MaintenanceKind::Rotate => run_rotation(task),
                MaintenanceKind::Flush => run_flush_task(ctx, task),
                MaintenanceKind::Compact => {
                    run_compaction(&task.keyspace, &ctx.supervisor.snapshot_tracker, &ctx.stats)
                }
            }?;
            Ok(false)
        }
        ClaimedMaintenance::Metadata(_) => {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_pause_metadata_start();
            ctx.supervisor
                .meta_keyspace
                .run_compaction(&ctx.supervisor.snapshot_tracker, &ctx.stats)?;
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_pause_metadata_after_compaction();
            Ok(ctx.supervisor.meta_keyspace.has_compaction_debt()?)
        }
    }
}

fn run_rotation(task: &ClaimedTask) -> crate::Result<()> {
    let memtable_id = task
        .rotation_memtable
        .ok_or(crate::Error::unrecoverable())?;
    log::trace!("acquiring journal lock");
    let journal_writer = task.keyspace.supervisor.journal.get_writer();
    task.keyspace
        .inner_rotate_memtable(journal_writer, memtable_id)
        .map(|_| ())
}

fn run_flush_task(ctx: &WorkerState, task: &ClaimedTask) -> crate::Result<()> {
    prepare_flush_journal(ctx)?;

    let flush_task = crate::flush::Task {
        keyspace: task.keyspace.clone(),
    };
    let outcome = run_flush(
        &flush_task,
        &ctx.supervisor.write_buffer_size,
        &ctx.supervisor.snapshot_tracker,
        &ctx.stats,
    );

    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_pause_flush_after_publication();

    let journal_result = {
        let maintenance = ctx
            .supervisor
            .journal_manager
            .write()
            .expect("lock is poisoned")
            .maintenance();
        match maintenance {
            Ok(evicted) => {
                if evicted {
                    ctx.supervisor.notify_journal_progress();
                }
                Ok(())
            }
            Err(error) => Err(error),
        }
    };

    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_pause_flush_after_journal_maintenance();

    combine_maintenance_results(outcome.result, journal_result)?;

    if outcome.committed {
        ctx.supervisor.request_maintenance(
            &task.keyspace,
            MaintenanceKind::Compact,
            crate::maintenance::MaintenancePayload::None,
            &ctx.sender,
        )?;
    }

    Ok(())
}

fn combine_maintenance_results(
    primary: crate::Result<()>,
    followup: crate::Result<()>,
) -> crate::Result<()> {
    match (primary, followup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(followup)) => Err(followup),
        (Err(primary), Err(followup)) => {
            Err(crate::Error::maintenance_followup_failed(primary, followup))
        }
    }
}

fn prepare_flush_journal(ctx: &WorkerState) -> crate::Result<()> {
    let mut rotation_stragglers = Vec::new();
    let mut evicted_before_flush = false;
    {
        log::trace!("acquiring journal lock to maybe rotate journal");
        let mut journal_writer = ctx.supervisor.journal.get_writer();
        ctx.supervisor.check_mutation_health()?;

        let journal_position = journal_writer.pos()?;
        let rotation_due = journal_position > 64_000_000;
        #[cfg(feature = "test-faults")]
        let rotation_due =
            rotation_due || crate::test_faults::maybe_force_worker_journal_rotation();
        if rotation_due {
            let mut journal_manager = ctx
                .supervisor
                .journal_manager
                .write()
                .expect("lock is poisoned");

            evicted_before_flush = journal_manager.maintenance()?;

            if journal_manager.rotation_capacity_available() {
                let seqno_map = {
                    let keyspaces = ctx.supervisor.keyspaces.write().expect("lock is poisoned");
                    let mut seqnos = Vec::with_capacity(keyspaces.len());

                    for keyspace in keyspaces.values() {
                        if let Some(lsn) = keyspace.tree.get_highest_memtable_seqno() {
                            seqnos.push(EvictionWatermark {
                                lsn,
                                keyspace: keyspace.clone(),
                            });
                        }
                    }
                    seqnos
                };

                journal_manager.rotate_journal(&mut journal_writer, seqno_map)?;
            }

            if journal_manager.disk_space_used()
                >= ctx.supervisor.db_config.max_journaling_size_in_bytes
                || !journal_manager.rotation_capacity_available()
            {
                rotation_stragglers =
                    journal_manager.get_keyspaces_to_flush_for_oldest_journal_eviction();
            }
        }
    }

    if evicted_before_flush {
        ctx.supervisor.notify_journal_progress();
    }
    for keyspace in rotation_stragglers {
        log::info!(
            "Rotating {:?} to make journal-file capacity available",
            keyspace.name,
        );
        keyspace.request_rotation()?;
    }

    Ok(())
}

fn finish_failed_task(
    ctx: &WorkerState,
    task: &ClaimedMaintenance,
    error: crate::Error,
) -> crate::Result<bool> {
    let is_direct_denial = error.direct_resource_denial().is_some();
    let retained = retain_failed_task(ctx, task, error);

    if is_direct_denial {
        log::warn!(
            "Worker #{} retained a storage-policy maintenance terminal: {retained:?}",
            ctx.worker_id,
        );
        Ok(false)
    } else {
        Err(retained)
    }
}

#[cfg(feature = "test-faults")]
fn finish_failed_test_task(
    ctx: &WorkerState,
    task: &ClaimedMaintenance,
    error: crate::Error,
) -> crate::Result<bool> {
    Err(retain_failed_task(ctx, task, error))
}

fn retain_failed_task(
    ctx: &WorkerState,
    task: &ClaimedMaintenance,
    error: crate::Error,
) -> crate::Error {
    match task {
        ClaimedMaintenance::Keyspace(_) => {
            ctx.supervisor.maintenance.abandon(task);
            let _journal_writer = ctx.supervisor.journal.get_writer();
            ctx.supervisor.retain_maintenance_error(error)
        }
        ClaimedMaintenance::Metadata(_) => {
            let _catalog = ctx
                .supervisor
                .catalog_publication_lock
                .lock()
                .expect("lock is poisoned");
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_pause_metadata_failure_with_permit();
            ctx.supervisor.maintenance.abandon(task);
            ctx.supervisor.retain_maintenance_error(error)
        }
    }
}
