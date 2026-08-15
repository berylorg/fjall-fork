// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use lsm_tree::SequenceNumberCounter;

use crate::{
    journal::{manager::JournalManager, Journal},
    keyspace::SharedKeyspaces,
    maintenance::{
        ClaimedMaintenance, MaintenanceKind, MaintenanceManager, MaintenancePayload,
        MaintenanceTarget, MetadataMaintenanceTarget,
    },
    meta_keyspace::MetaKeyspace,
    snapshot_tracker::SnapshotTracker,
    worker_pool::WorkerMessage,
    write_buffer_manager::WriteBufferManager,
    Keyspace,
};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};

#[derive(Clone, Copy, Debug)]
pub(crate) struct ResourceDenial {
    resource: crate::StorageResource,
    requested: u64,
    limit: u64,
}

pub(crate) enum MaintenanceTerminal {
    Denial(ResourceDenial),
    Failure(Arc<crate::Error>),
    Poisoned,
}

pub struct SupervisorInner {
    pub(crate) db_config: Arc<crate::Config>,

    /// Dictionary of all keyspaces
    #[doc(hidden)]
    pub(crate) keyspaces: SharedKeyspaces,

    pub(crate) write_buffer_size: WriteBufferManager,
    pub(crate) maintenance: MaintenanceManager,

    pub(crate) meta_keyspace: MetaKeyspace,

    pub(crate) catalog_publication_lock: Mutex<()>,

    pub(crate) keyspace_administration_lock: Mutex<()>,

    pub seqno: SequenceNumberCounter,

    pub snapshot_tracker: SnapshotTracker,

    pub(crate) journal: Arc<Journal>,

    /// Tracks journal size and garbage collects sealed journals when possible
    pub(crate) journal_manager: Arc<RwLock<JournalManager>>,

    pub(crate) backpressure_lock: Mutex<()>,

    pub(crate) journal_progress: Condvar,

    pub(crate) maintenance_terminal: OnceLock<MaintenanceTerminal>,
}

#[derive(Clone)]
pub struct Supervisor(Arc<SupervisorInner>);

impl std::ops::Deref for Supervisor {
    type Target = SupervisorInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Supervisor {
    pub fn new(inner: SupervisorInner) -> Self {
        Self(Arc::new(inner))
    }

    pub(crate) fn same_database(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Verifies that `handle` is the exact canonical keyspace in this database generation.
    pub(crate) fn ensure_live_keyspace(&self, handle: &Keyspace) -> crate::Result<()> {
        if !self.same_database(&handle.supervisor) {
            return Err(crate::Error::foreign_keyspace());
        }

        let keyspaces = self.keyspaces.read().expect("lock is poisoned");
        match keyspaces.get(&handle.name) {
            Some(canonical) if canonical.same_handle(handle) => Ok(()),
            _ => Err(crate::Error::foreign_keyspace()),
        }
    }

    pub(crate) fn record_resource_denial(
        &self,
        resource: crate::StorageResource,
        requested: u64,
        limit: u64,
    ) {
        self.maintenance.publish_event(|| {
            self.record_resource_denial_while_maintenance_locked(resource, requested, limit);
        });
        self.notify_journal_progress();
    }

    pub(crate) fn retain_maintenance_error(&self, error: crate::Error) -> crate::Error {
        let retained = self
            .maintenance
            .publish_event(|| self.retain_maintenance_error_while_locked(error));
        self.notify_journal_progress();
        retained
    }

    pub(crate) fn record_poison(&self) {
        self.maintenance.publish_event(|| {
            let _ = self.maintenance_terminal.set(MaintenanceTerminal::Poisoned);
        });
        self.notify_journal_progress();
    }

    pub(crate) fn current_maintenance_error(&self) -> Option<crate::Error> {
        if let Some(terminal) = self.maintenance_terminal.get() {
            return Some(match terminal {
                MaintenanceTerminal::Denial(denial) => {
                    crate::Error::policy_denied(denial.resource, denial.requested, denial.limit)
                        .with_default_commit_state(crate::CommitState::NotCommitted)
                }
                MaintenanceTerminal::Failure(failure) => {
                    crate::Error::background_maintenance(Arc::clone(failure))
                }
                MaintenanceTerminal::Poisoned => crate::Error::poisoned(),
            });
        }
        None
    }

    fn record_resource_denial_while_maintenance_locked(
        &self,
        resource: crate::StorageResource,
        requested: u64,
        limit: u64,
    ) {
        let _ = self
            .maintenance_terminal
            .set(MaintenanceTerminal::Denial(ResourceDenial {
                resource,
                requested,
                limit,
            }));
    }

    fn retain_maintenance_error_while_locked(&self, error: crate::Error) -> crate::Error {
        if let Some((resource, requested, limit)) = error.direct_resource_denial() {
            self.record_resource_denial_while_maintenance_locked(resource, requested, limit);
        } else {
            let _ = self
                .maintenance_terminal
                .set(MaintenanceTerminal::Failure(Arc::new(error)));
        }

        self.current_maintenance_error()
            .unwrap_or(crate::Error::poisoned())
    }

    fn retain_catalog_maintenance_error_while_locked(
        &self,
        publication: Option<crate::Error>,
        maintenance: crate::Error,
    ) -> crate::Error {
        let publication = publication.map(Arc::new);
        let maintenance = Arc::new(maintenance);
        let retained = crate::Error::catalog_maintenance_after_commit(
            publication.clone(),
            maintenance.clone(),
        );
        let immediate = crate::Error::catalog_maintenance_after_commit(publication, maintenance);
        let _ = self
            .maintenance_terminal
            .set(MaintenanceTerminal::Failure(Arc::new(retained)));
        immediate
    }

    pub(crate) fn request_maintenance(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
        payload: MaintenancePayload,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<MaintenanceTarget> {
        match self.request_maintenance_unretained(keyspace, kind, payload, sender) {
            Ok(target) => Ok(target),
            Err(error) => match self.current_maintenance_error() {
                Some(terminal) => Err(terminal),
                None => Err(self.retain_maintenance_error(error)),
            },
        }
    }

    pub(crate) fn request_maintenance_unretained(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
        payload: MaintenancePayload,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<MaintenanceTarget> {
        let request = self
            .maintenance
            .request(keyspace, kind, payload, || self.check_mutation_health())?;
        if request.enqueued {
            self.try_publish_maintenance_wake(sender)?;
        }
        Ok(request.target)
    }

    pub(crate) fn request_metadata_maintenance(
        &self,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<MetadataMaintenanceTarget> {
        let result = self.maintenance.request_metadata_atomic(
            || self.check_mutation_health(),
            || self.try_publish_maintenance_wake(sender),
            |error| self.retain_maintenance_error_while_locked(error),
        );
        if result.is_err() {
            self.notify_journal_progress();
        }
        result
    }

    pub(crate) fn request_catalog_maintenance(
        &self,
        publication: &mut Option<crate::Error>,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<MetadataMaintenanceTarget> {
        let result = self.maintenance.request_metadata_atomic(
            || self.check_mutation_health(),
            || self.try_publish_maintenance_wake(sender),
            |error| self.retain_catalog_maintenance_error_while_locked(publication.take(), error),
        );
        if result.is_err() {
            self.notify_journal_progress();
        }
        result
    }

    pub(crate) fn publish_initial_recovered_maintenance(
        &self,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<bool> {
        self.maintenance.publish_initial_recovered_plan_atomic(|| {
            self.try_publish_initial_recovered_wake(sender)
        })
    }

    fn try_publish_initial_recovered_wake(
        &self,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<()> {
        #[cfg(feature = "test-faults")]
        if crate::test_faults::maybe_fail_maintenance_wake() {
            return Err(crate::Error::maintenance_channel_closed());
        }

        match sender.try_send(WorkerMessage::Maintenance) {
            Ok(()) => Ok(()),
            Err(flume::TrySendError::Full(_)) => Err(crate::Error::unrecoverable()),
            Err(flume::TrySendError::Disconnected(_)) => {
                Err(crate::Error::maintenance_channel_closed())
            }
        }
    }

    fn try_publish_maintenance_wake(
        &self,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<()> {
        #[cfg(feature = "test-faults")]
        if crate::test_faults::maybe_fail_maintenance_wake() {
            return Err(crate::Error::maintenance_channel_closed());
        }

        match sender.try_send(WorkerMessage::Maintenance) {
            Ok(()) | Err(flume::TrySendError::Full(_)) => Ok(()),
            Err(flume::TrySendError::Disconnected(_)) => {
                Err(crate::Error::maintenance_channel_closed())
            }
        }
    }

    pub(crate) fn claim_maintenance(&self) -> Option<ClaimedMaintenance> {
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_maintenance_before_claim();
        let claimed = self
            .maintenance
            .claim_next(|| self.current_maintenance_error().is_none());
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_maintenance_after_claim();
        claimed
    }

    pub(crate) fn complete_maintenance(
        &self,
        task: &ClaimedMaintenance,
        metadata_debt_remains: bool,
        sender: &flume::Sender<WorkerMessage>,
    ) -> crate::Result<()> {
        let result = match task {
            ClaimedMaintenance::Metadata(_) => {
                let _catalog = self
                    .catalog_publication_lock
                    .lock()
                    .expect("lock is poisoned");
                self.maintenance.complete_atomic(
                    task,
                    metadata_debt_remains,
                    || self.try_publish_maintenance_wake(sender),
                    |error| self.retain_maintenance_error_while_locked(error),
                )
            }
            ClaimedMaintenance::Keyspace(_) => self.maintenance.complete_atomic(
                task,
                metadata_debt_remains,
                || self.try_publish_maintenance_wake(sender),
                |error| self.retain_maintenance_error_while_locked(error),
            ),
        };
        if result.is_err() {
            self.notify_journal_progress();
        }
        result
    }

    pub(crate) fn wait_for_maintenance(
        &self,
        keyspace: &Keyspace,
        target: MaintenanceTarget,
    ) -> crate::Result<()> {
        self.maintenance
            .wait(keyspace, target, || self.current_maintenance_error())
    }

    pub(crate) fn wait_for_metadata_maintenance(
        &self,
        target: MetadataMaintenanceTarget,
    ) -> crate::Result<()> {
        self.maintenance
            .wait_metadata(target, || self.current_maintenance_error())
    }

    pub(crate) fn begin_maintenance_shutdown(&self) {
        self.maintenance.begin_shutdown(|| {
            let _ = self
                .maintenance_terminal
                .set(MaintenanceTerminal::Failure(Arc::new(
                    crate::Error::maintenance_shutdown(),
                )));
        });
        self.notify_journal_progress();
    }

    pub(crate) fn notify_journal_progress(&self) {
        let wait_guard = self.backpressure_lock.lock().expect("lock is poisoned");
        self.notify_journal_progress_while_locked(&wait_guard);
    }

    fn notify_journal_progress_while_locked(&self, _wait_guard: &std::sync::MutexGuard<'_, ()>) {
        self.journal_progress.notify_all();
    }

    pub(crate) fn apply_journal_backpressure(&self) -> crate::Result<bool> {
        let mut wait_guard = self.backpressure_lock.lock().expect("lock is poisoned");
        let mut throttled = false;

        loop {
            self.check_mutation_health()?;

            let (journal_count, stragglers) = {
                let mut manager = self.journal_manager.write().expect("lock is poisoned");
                if manager.maintenance()? {
                    self.notify_journal_progress_while_locked(&wait_guard);
                }
                if manager.rotation_capacity_available() {
                    return Ok(throttled);
                }
                (
                    u64::try_from(manager.journal_count()).unwrap_or(u64::MAX),
                    manager.get_keyspaces_to_flush_for_oldest_journal_eviction(),
                )
            };

            let limit = self.db_config.storage_policy.max_journal_files();
            if !self.db_config.maintenance_workers_enabled() || stragglers.is_empty() {
                return Err(crate::Error::policy_denied(
                    crate::StorageResource::JournalFiles,
                    journal_count.saturating_add(1),
                    limit,
                )
                .with_default_commit_state(crate::CommitState::NotCommitted));
            }

            drop(wait_guard);
            let mut requested_progress = false;
            for keyspace in stragglers {
                keyspace.request_rotation()?;
                requested_progress = true;
            }
            throttled |= requested_progress;

            wait_guard = self.backpressure_lock.lock().expect("lock is poisoned");
            self.check_mutation_health()?;
            let capacity_available = {
                let mut manager = self.journal_manager.write().expect("lock is poisoned");
                if manager.maintenance()? {
                    self.notify_journal_progress_while_locked(&wait_guard);
                }
                manager.rotation_capacity_available()
            };
            if capacity_available {
                return Ok(throttled);
            }
            if !requested_progress {
                continue;
            }
            wait_guard = self
                .journal_progress
                .wait(wait_guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    pub(crate) fn check_mutation_health(&self) -> crate::Result<()> {
        match self.current_maintenance_error() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
