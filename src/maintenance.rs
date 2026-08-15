// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    keyspace::{InternalKeyspaceId, KeyspaceInner},
    HashMap, Keyspace,
};
use lsm_tree::MemtableId;
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex, Weak},
};

mod completion;
mod metadata;
mod recovery;

pub(crate) use recovery::{MaintenanceOrigin, RecoveredMaintenancePlan};

#[cfg(feature = "test-faults")]
mod test_support;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MaintenanceKind {
    Rotate,
    Flush,
    Compact,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MaintenanceTarget {
    keyspace_id: InternalKeyspaceId,
    kind: MaintenanceKind,
    generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MetadataMaintenanceTarget {
    generation: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum MaintenancePayload {
    None,
    Rotation(MemtableId),
}

#[derive(Debug)]
enum QueuedTask {
    Keyspace {
        keyspace_id: InternalKeyspaceId,
        kind: MaintenanceKind,
    },
    Metadata,
    RecoveredPlan,
}

pub(crate) struct ClaimedTask {
    pub(crate) keyspace: Keyspace,
    pub(crate) kind: MaintenanceKind,
    pub(crate) generation: u64,
    pub(crate) rotation_memtable: Option<MemtableId>,
    pub(crate) origin: MaintenanceOrigin,
}

pub(crate) struct ClaimedMetadataTask {
    pub(crate) generation: u64,
    pub(crate) origin: MaintenanceOrigin,
}

pub(crate) enum ClaimedMaintenance {
    Keyspace(ClaimedTask),
    Metadata(ClaimedMetadataTask),
}

#[derive(Default)]
struct WorkProgress {
    requested: u64,
    completed: u64,
    queued: bool,
    active: Option<u64>,
    plan_owned: bool,
    rotation_memtable: Option<MemtableId>,
    waiters: usize,
}

struct KeyspaceProgress {
    keyspace: Weak<KeyspaceInner>,
    rotation: WorkProgress,
    flush: WorkProgress,
    compaction: WorkProgress,
}

#[derive(Default)]
struct MaintenanceState {
    keyspaces: HashMap<InternalKeyspaceId, KeyspaceProgress>,
    metadata: WorkProgress,
    queue: VecDeque<QueuedTask>,
    recovered_plan: Option<RecoveredMaintenancePlan>,
    shutting_down: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RequestOutcome {
    pub(crate) target: MaintenanceTarget,
    pub(crate) enqueued: bool,
}

pub(crate) struct MaintenanceManager {
    state: Mutex<MaintenanceState>,
    changed: Condvar,
}

struct WaiterRegistration<'a> {
    manager: &'a MaintenanceManager,
    target: MaintenanceTarget,
}

struct MetadataWaiterRegistration<'a> {
    manager: &'a MaintenanceManager,
}

impl Drop for WaiterRegistration<'_> {
    fn drop(&mut self) {
        let mut state = self.manager.state.lock().expect("lock is poisoned");
        if let Some(progress) = state.keyspaces.get_mut(&self.target.keyspace_id) {
            let work = work_mut(progress, self.target.kind);
            work.waiters = work.waiters.saturating_sub(1);
        }
        self.manager.changed.notify_all();
    }
}

impl Drop for MetadataWaiterRegistration<'_> {
    fn drop(&mut self) {
        let mut state = self.manager.state.lock().expect("lock is poisoned");
        state.metadata.waiters = state.metadata.waiters.saturating_sub(1);
        self.manager.changed.notify_all();
    }
}

impl Default for MaintenanceManager {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            changed: Condvar::new(),
        }
    }
}

impl MaintenanceManager {
    pub(crate) fn register(&self, keyspace: &Keyspace) -> crate::Result<()> {
        let mut state = self.state.lock().expect("lock is poisoned");
        if state.shutting_down {
            return Err(crate::Error::maintenance_shutdown());
        }

        if let Some(existing) = state.keyspaces.get(&keyspace.id) {
            if existing
                .keyspace
                .upgrade()
                .is_some_and(|current| Arc::ptr_eq(&current, &keyspace.0))
            {
                return Ok(());
            }
            return Err(crate::Error::unrecoverable());
        }

        state.keyspaces.insert(
            keyspace.id,
            KeyspaceProgress {
                keyspace: Arc::downgrade(&keyspace.0),
                rotation: WorkProgress::default(),
                flush: WorkProgress::default(),
                compaction: WorkProgress::default(),
            },
        );
        Ok(())
    }

    pub(crate) fn unregister(&self, keyspace_id: InternalKeyspaceId) {
        let mut state = self.state.lock().expect("lock is poisoned");
        state.keyspaces.remove(&keyspace_id);
        state.queue.retain(|task| {
            !matches!(
                task,
                QueuedTask::Keyspace {
                    keyspace_id: queued_id,
                    ..
                } if *queued_id == keyspace_id
            )
        });
        self.changed.notify_all();
    }

    pub(crate) fn request(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
        payload: MaintenancePayload,
        check_health: impl FnOnce() -> crate::Result<()>,
    ) -> crate::Result<RequestOutcome> {
        let mut state = self.state.lock().expect("lock is poisoned");
        check_health()?;
        if state.shutting_down {
            return Err(crate::Error::maintenance_shutdown());
        }

        let Some(progress) = state.keyspaces.get_mut(&keyspace.id) else {
            return Err(crate::Error::unrecoverable());
        };
        if !progress
            .keyspace
            .upgrade()
            .is_some_and(|current| Arc::ptr_eq(&current, &keyspace.0))
        {
            return Err(crate::Error::unrecoverable());
        }

        let work = work_mut(progress, kind);
        work.requested = work
            .requested
            .checked_add(1)
            .ok_or(crate::Error::maintenance_generation_exhausted())?;
        if let MaintenancePayload::Rotation(memtable_id) = payload {
            work.rotation_memtable = Some(memtable_id);
        }

        let generation = work.requested;
        let enqueued = !work.queued && work.active.is_none();
        if enqueued {
            work.queued = true;
            state.queue.push_back(QueuedTask::Keyspace {
                keyspace_id: keyspace.id,
                kind,
            });
        }

        self.changed.notify_all();
        Ok(RequestOutcome {
            target: MaintenanceTarget {
                keyspace_id: keyspace.id,
                kind,
                generation,
            },
            enqueued,
        })
    }

    pub(crate) fn claim_next(
        &self,
        may_claim: impl FnOnce() -> bool,
    ) -> Option<ClaimedMaintenance> {
        let mut state = self.state.lock().expect("lock is poisoned");
        if !may_claim() {
            return None;
        }

        while let Some(task) = state.queue.pop_front() {
            match task {
                QueuedTask::Keyspace { keyspace_id, kind } => {
                    let Some(progress) = state.keyspaces.get_mut(&keyspace_id) else {
                        continue;
                    };
                    let Some(keyspace) = progress.keyspace.upgrade().map(Keyspace) else {
                        state.keyspaces.remove(&keyspace_id);
                        continue;
                    };
                    let work = work_mut(progress, kind);
                    if !work.queued || work.active.is_some() {
                        continue;
                    }
                    work.queued = false;
                    work.active = Some(work.requested);

                    return Some(ClaimedMaintenance::Keyspace(ClaimedTask {
                        keyspace,
                        kind,
                        generation: work.requested,
                        rotation_memtable: work.rotation_memtable,
                        origin: MaintenanceOrigin::Runtime,
                    }));
                }
                QueuedTask::Metadata => {
                    let work = &mut state.metadata;
                    if !work.queued || work.active.is_some() {
                        continue;
                    }
                    work.queued = false;
                    work.active = Some(work.requested);

                    return Some(ClaimedMaintenance::Metadata(ClaimedMetadataTask {
                        generation: work.requested,
                        origin: MaintenanceOrigin::Runtime,
                    }));
                }
                QueuedTask::RecoveredPlan => {
                    if let Some(claimed) = recovery::claim_recovered(&mut state) {
                        return Some(claimed);
                    }
                }
            }
        }

        None
    }

    pub(crate) fn abandon(&self, task: &ClaimedMaintenance) {
        let mut state = self.state.lock().expect("lock is poisoned");
        if task.is_recovered() {
            recovery::abandon_recovered(&mut state, task);
            self.changed.notify_all();
            return;
        }

        match task {
            ClaimedMaintenance::Keyspace(task) => {
                if let Some(progress) = state.keyspaces.get_mut(&task.keyspace.id) {
                    let work = work_mut(progress, task.kind);
                    if work.active == Some(task.generation) {
                        work.active = None;
                    }
                }
            }
            ClaimedMaintenance::Metadata(task) => {
                if state.metadata.active == Some(task.generation) {
                    state.metadata.active = None;
                }
            }
        }
        self.changed.notify_all();
    }

    pub(crate) fn wait(
        &self,
        keyspace: &Keyspace,
        target: MaintenanceTarget,
        mut terminal: impl FnMut() -> Option<crate::Error>,
    ) -> crate::Result<()> {
        if target.keyspace_id != keyspace.id {
            return Err(crate::Error::unrecoverable());
        }
        {
            let mut state = self.state.lock().expect("lock is poisoned");
            let Some(progress) = state.keyspaces.get_mut(&target.keyspace_id) else {
                return Err(crate::Error::unrecoverable());
            };
            let work = work_mut(progress, target.kind);
            work.waiters = work
                .waiters
                .checked_add(1)
                .ok_or(crate::Error::maintenance_generation_exhausted())?;
            self.changed.notify_all();
        }
        let _registration = WaiterRegistration {
            manager: self,
            target,
        };

        let mut state = self.state.lock().expect("lock is poisoned");
        loop {
            if let Some(error) = terminal() {
                return Err(error);
            }

            let progress = state
                .keyspaces
                .get(&target.keyspace_id)
                .ok_or(crate::Error::unrecoverable())?;
            if work(progress, target.kind).completed >= target.generation {
                return Ok(());
            }

            state = self.changed.wait(state).expect("lock is poisoned");
        }
    }

    pub(crate) fn pending_target(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
    ) -> Option<MaintenanceTarget> {
        let state = self.state.lock().expect("lock is poisoned");
        let progress = state.keyspaces.get(&keyspace.id)?;
        let work = work(progress, kind);
        (work.requested > work.completed).then_some(MaintenanceTarget {
            keyspace_id: keyspace.id,
            kind,
            generation: work.requested,
        })
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn queued_count(&self) -> usize {
        self.state.lock().expect("lock is poisoned").queue.len()
    }

    pub(crate) fn publish_event<T>(&self, publish: impl FnOnce() -> T) -> T {
        let _state = self.state.lock().expect("lock is poisoned");
        let result = publish();
        self.changed.notify_all();
        result
    }

    pub(crate) fn begin_shutdown<T>(&self, publish: impl FnOnce() -> T) -> T {
        let mut state = self.state.lock().expect("lock is poisoned");
        state.shutting_down = true;
        let result = publish();
        self.changed.notify_all();
        result
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.state.lock().expect("lock is poisoned").shutting_down
    }

    pub(crate) fn clear(&self) {
        let mut state = self.state.lock().expect("lock is poisoned");
        state.queue.clear();
        state.keyspaces.clear();
        state.metadata = WorkProgress::default();
        state.recovered_plan = None;
        self.changed.notify_all();
    }
}

fn take_failure_handler<F>(handler: &mut Option<F>, error: crate::Error) -> crate::Error
where
    F: FnOnce(crate::Error) -> crate::Error,
{
    handler
        .take()
        .expect("metadata failure handler is consumed once")(error)
}

fn work(progress: &KeyspaceProgress, kind: MaintenanceKind) -> &WorkProgress {
    match kind {
        MaintenanceKind::Rotate => &progress.rotation,
        MaintenanceKind::Flush => &progress.flush,
        MaintenanceKind::Compact => &progress.compaction,
    }
}

fn work_mut(progress: &mut KeyspaceProgress, kind: MaintenanceKind) -> &mut WorkProgress {
    match kind {
        MaintenanceKind::Rotate => &mut progress.rotation,
        MaintenanceKind::Flush => &mut progress.flush,
        MaintenanceKind::Compact => &mut progress.compaction,
    }
}
