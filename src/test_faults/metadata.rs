// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};

#[derive(Default)]
struct PauseState {
    reached: bool,
    released: bool,
}

struct PauseGate {
    state: Mutex<PauseState>,
    changed: Condvar,
}

type PauseSlot = OnceLock<Mutex<Option<Weak<PauseGate>>>>;

static METADATA_START_PAUSE: PauseSlot = OnceLock::new();
static METADATA_AFTER_COMPACTION_PAUSE: PauseSlot = OnceLock::new();
static METADATA_SCHEDULING_PAUSE: PauseSlot = OnceLock::new();
static CATALOG_PUBLICATION_PERMIT_PAUSE: PauseSlot = OnceLock::new();
static METADATA_FAILURE_WITH_PERMIT_PAUSE: PauseSlot = OnceLock::new();
static METADATA_REQUEUE_WAKE_PAUSE: PauseSlot = OnceLock::new();
static MAINTENANCE_BEFORE_CLAIM_PAUSE: PauseSlot = OnceLock::new();
static MAINTENANCE_AFTER_CLAIM_PAUSE: PauseSlot = OnceLock::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn slot(value: &'static PauseSlot) -> &'static Mutex<Option<Weak<PauseGate>>> {
    value.get_or_init(|| Mutex::new(None))
}

/// Controls one test-only fixed-metadata maintenance boundary.
#[doc(hidden)]
pub struct MetadataMaintenancePause {
    gate: Arc<PauseGate>,
}

impl MetadataMaintenancePause {
    /// Waits up to ten seconds for the selected boundary.
    #[must_use]
    pub fn wait_until_reached(&self) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut state = lock(&self.gate.state);
        while !state.reached {
            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let waited = self.gate.changed.wait_timeout(state, deadline - now);
            state = match waited {
                Ok((state, _)) => state,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        true
    }

    /// Releases the selected boundary.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for MetadataMaintenancePause {
    fn drop(&mut self) {
        self.release();
    }
}

fn arm_pause(value: &'static PauseSlot) -> MetadataMaintenancePause {
    let gate = Arc::new(PauseGate {
        state: Mutex::new(PauseState::default()),
        changed: Condvar::new(),
    });
    let mut active = lock(slot(value));
    assert!(
        active.as_ref().and_then(Weak::upgrade).is_none(),
        "only one metadata boundary pause may be active"
    );
    *active = Some(Arc::downgrade(&gate));
    MetadataMaintenancePause { gate }
}

fn maybe_pause(value: &'static PauseSlot) {
    let gate = {
        let active = lock(slot(value));
        active.as_ref().and_then(Weak::upgrade)
    };
    let Some(gate) = gate else {
        return;
    };

    let mut state = lock(&gate.state);
    state.reached = true;
    gate.changed.notify_all();
    while !state.released {
        state = gate
            .changed
            .wait(state)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }
}

/// Pauses the next metadata task immediately after it is claimed.
#[doc(hidden)]
#[must_use]
pub fn arm_metadata_start_pause() -> MetadataMaintenancePause {
    arm_pause(&METADATA_START_PAUSE)
}

/// Pauses the next metadata task after dependency compaction and before debt classification.
#[doc(hidden)]
#[must_use]
pub fn arm_metadata_after_compaction_pause() -> MetadataMaintenancePause {
    arm_pause(&METADATA_AFTER_COMPACTION_PAUSE)
}

/// Pauses one metadata request while generation, wake, and terminal ownership is locked.
#[doc(hidden)]
#[must_use]
pub fn arm_metadata_scheduling_pause() -> MetadataMaintenancePause {
    arm_pause(&METADATA_SCHEDULING_PAUSE)
}

/// Pauses the next admitted catalog caller before filesystem or durable mutation.
#[doc(hidden)]
#[must_use]
pub fn arm_catalog_publication_permit_pause() -> MetadataMaintenancePause {
    arm_pause(&CATALOG_PUBLICATION_PERMIT_PAUSE)
}

/// Pauses metadata failure classification after it owns the catalog permit.
#[doc(hidden)]
#[must_use]
pub fn arm_metadata_failure_with_permit_pause() -> MetadataMaintenancePause {
    arm_pause(&METADATA_FAILURE_WITH_PERMIT_PAUSE)
}

/// Pauses metadata completion before its requeue wake while both owners remain locked.
#[doc(hidden)]
#[must_use]
pub fn arm_metadata_requeue_wake_pause() -> MetadataMaintenancePause {
    arm_pause(&METADATA_REQUEUE_WAKE_PAUSE)
}

/// Pauses the next maintenance claimant before its atomic terminal check.
#[doc(hidden)]
#[must_use]
pub fn arm_maintenance_before_claim_pause() -> MetadataMaintenancePause {
    arm_pause(&MAINTENANCE_BEFORE_CLAIM_PAUSE)
}

/// Pauses the next maintenance claimant after its atomic terminal check and claim attempt.
#[doc(hidden)]
#[must_use]
pub fn arm_maintenance_after_claim_pause() -> MetadataMaintenancePause {
    arm_pause(&MAINTENANCE_AFTER_CLAIM_PAUSE)
}

pub(crate) fn maybe_pause_metadata_start() {
    maybe_pause(&METADATA_START_PAUSE);
}

pub(crate) fn maybe_pause_metadata_after_compaction() {
    maybe_pause(&METADATA_AFTER_COMPACTION_PAUSE);
}

pub(crate) fn maybe_pause_metadata_scheduling() {
    maybe_pause(&METADATA_SCHEDULING_PAUSE);
}

pub(crate) fn maybe_pause_catalog_publication_permit() {
    maybe_pause(&CATALOG_PUBLICATION_PERMIT_PAUSE);
}

pub(crate) fn maybe_pause_metadata_failure_with_permit() {
    maybe_pause(&METADATA_FAILURE_WITH_PERMIT_PAUSE);
}

pub(crate) fn maybe_pause_metadata_requeue_wake() {
    maybe_pause(&METADATA_REQUEUE_WAKE_PAUSE);
}

pub(crate) fn maybe_pause_maintenance_before_claim() {
    maybe_pause(&MAINTENANCE_BEFORE_CLAIM_PAUSE);
}

pub(crate) fn maybe_pause_maintenance_after_claim() {
    maybe_pause(&MAINTENANCE_AFTER_CLAIM_PAUSE);
}

/// Content-free snapshot of the fixed metadata maintenance lifecycle.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetadataProgress {
    /// Newest requested generation.
    pub requested: u64,

    /// Newest fully completed generation.
    pub completed: u64,

    /// Whether the single metadata token is queued.
    pub queued: bool,

    /// Whether the single metadata token is active.
    pub active: bool,

    /// Number of exact-generation waiters.
    pub waiters: usize,
}

/// Content-free snapshot of the fixed metadata topology.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetadataTopology {
    /// Persisted runs across all levels.
    pub persisted_runs: u64,

    /// Persisted runs in L0.
    pub l0_runs: u64,

    /// Persisted tables across all levels.
    pub tables: u64,

    /// Merge sources required by one prospective catalog publication.
    pub publication_source_requirement: u64,

    /// L0 runs required by one prospective catalog publication.
    pub publication_l0_run_requirement: u64,

    /// Whether the topology has more than one persisted run.
    pub has_compaction_debt: bool,
}

/// Returns the fixed metadata maintenance lifecycle.
#[doc(hidden)]
#[must_use]
pub fn metadata_progress(database: &crate::Database) -> MetadataProgress {
    let (requested, completed, queued, active, waiters) =
        database.supervisor.maintenance.metadata_progress_snapshot();
    MetadataProgress {
        requested,
        completed,
        queued,
        active,
        waiters,
    }
}

/// Returns exact content-free metadata topology facts.
#[doc(hidden)]
pub fn metadata_topology(database: &crate::Database) -> crate::Result<MetadataTopology> {
    Ok(MetadataTopology {
        persisted_runs: database.meta_keyspace.persisted_run_count()?,
        l0_runs: database.meta_keyspace.l0_run_count()?,
        tables: database.meta_keyspace.table_count()?,
        publication_source_requirement: database.meta_keyspace.publication_source_requirement()?,
        publication_l0_run_requirement: database.meta_keyspace.publication_l0_run_requirement()?,
        has_compaction_debt: database.meta_keyspace.has_compaction_debt()?,
    })
}

/// Waits for one exact metadata generation or the retained maintenance terminal.
#[doc(hidden)]
pub fn wait_for_metadata_generation(
    database: &crate::Database,
    generation: u64,
) -> crate::Result<()> {
    database
        .supervisor
        .maintenance
        .wait_for_metadata_generation(generation, || {
            database.supervisor.current_maintenance_error()
        })
}

/// Waits up to ten seconds for at least `expected` metadata waiters.
#[doc(hidden)]
#[must_use]
pub fn wait_for_metadata_waiters(database: &crate::Database, expected: usize) -> bool {
    database
        .supervisor
        .maintenance
        .wait_for_metadata_waiters(expected, std::time::Duration::from_secs(10))
}

/// One exact-generation waiter that retains only the supervisor, not the database owner.
#[doc(hidden)]
pub struct MetadataWaiter {
    supervisor: crate::supervisor::Supervisor,
    result: std::sync::mpsc::Receiver<crate::Result<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MetadataWaiter {
    /// Waits until this waiter is registered with the metadata owner.
    #[must_use]
    pub fn wait_until_registered(&self) -> bool {
        self.supervisor
            .maintenance
            .wait_for_metadata_waiters(1, std::time::Duration::from_secs(10))
    }

    /// Joins the waiter and returns its exact completion or terminal result.
    pub fn join(mut self) -> crate::Result<()> {
        let result = self
            .result
            .recv_timeout(std::time::Duration::from_secs(10))
            .map_err(|_| crate::Error::unrecoverable())?;
        if self
            .thread
            .take()
            .expect("metadata waiter thread is owned until join")
            .join()
            .is_err()
        {
            return Err(crate::Error::unrecoverable());
        }
        result
    }
}

/// Spawns an exact-generation waiter without retaining the owning database.
#[doc(hidden)]
#[must_use]
pub fn spawn_metadata_waiter(database: &crate::Database, generation: u64) -> MetadataWaiter {
    let supervisor = database.supervisor.clone();
    let waiter_supervisor = supervisor.clone();
    let (sender, result) = std::sync::mpsc::sync_channel(1);
    let thread = std::thread::spawn(move || {
        let outcome = waiter_supervisor
            .maintenance
            .wait_for_metadata_generation(generation, || {
                waiter_supervisor.current_maintenance_error()
            });
        let _ = sender.send(outcome);
    });
    MetadataWaiter {
        supervisor,
        result,
        thread: Some(thread),
    }
}
