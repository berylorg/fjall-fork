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

static RECOVERED_MAINTENANCE_REARM_PAUSE: OnceLock<Mutex<Option<Weak<PauseGate>>>> =
    OnceLock::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn rearm_pause_slot() -> &'static Mutex<Option<Weak<PauseGate>>> {
    RECOVERED_MAINTENANCE_REARM_PAUSE.get_or_init(|| Mutex::new(None))
}

/// Controls one test-only pause immediately before a recovered-plan rearm wake.
#[doc(hidden)]
pub struct RecoveredMaintenanceRearmPause {
    gate: Arc<PauseGate>,
}

impl RecoveredMaintenanceRearmPause {
    /// Waits up to ten seconds for the recovered plan to reach its rearm boundary.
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

    /// Releases the paused recovered-plan rearm.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for RecoveredMaintenanceRearmPause {
    fn drop(&mut self) {
        self.release();
        let mut slot = lock(rearm_pause_slot());
        if slot
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|gate| Arc::ptr_eq(&gate, &self.gate))
        {
            *slot = None;
        }
    }
}

/// Pauses the next recovered-plan rearm before its worker wake is published.
#[doc(hidden)]
#[must_use]
pub fn arm_recovered_maintenance_rearm_pause() -> RecoveredMaintenanceRearmPause {
    let gate = Arc::new(PauseGate {
        state: Mutex::new(PauseState::default()),
        changed: Condvar::new(),
    });
    *lock(rearm_pause_slot()) = Some(Arc::downgrade(&gate));
    RecoveredMaintenanceRearmPause { gate }
}

pub(crate) fn maybe_pause_recovered_maintenance_rearm() {
    let gate = lock(rearm_pause_slot()).as_ref().and_then(Weak::upgrade);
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

/// Content-free recovered-maintenance plan state.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveredMaintenanceSnapshot {
    /// Total metadata and application items admitted into the plan.
    pub total_items: u64,

    /// Prefix of plan items whose exact progress generation completed.
    pub completed_prefix: u64,

    /// Remaining fixed metadata items, either zero or one.
    pub remaining_metadata_items: u64,

    /// Remaining application flush identities.
    pub remaining_application_items: u64,

    /// Whether the plan owns its sole queued token.
    pub owner_queued: bool,

    /// Whether the plan owns one active item.
    pub owner_active: bool,

    /// Whether the raw initial wake boundary has published its wake.
    pub initial_wake_published: bool,
}

/// Returns the installed recovered plan's content-free state.
#[doc(hidden)]
#[must_use]
pub fn recovered_maintenance_snapshot(
    database: &crate::Database,
) -> Option<RecoveredMaintenanceSnapshot> {
    database
        .supervisor
        .maintenance
        .recovered_plan_snapshot()
        .map(|snapshot| RecoveredMaintenanceSnapshot {
            total_items: snapshot.total_items,
            completed_prefix: snapshot.completed_prefix,
            remaining_metadata_items: snapshot.remaining_metadata_items,
            remaining_application_items: snapshot.remaining_application_items,
            owner_queued: snapshot.owner_queued,
            owner_active: snapshot.owner_active,
            initial_wake_published: snapshot.initial_wake_published,
        })
}

/// Returns the number of generic maintenance wakes currently buffered for the database.
#[doc(hidden)]
#[must_use]
pub fn maintenance_wake_queue_len(database: &crate::Database) -> usize {
    database.worker_pool.rx.len()
}

/// Consumes one generic maintenance wake without running a worker.
#[doc(hidden)]
pub fn consume_maintenance_wake(database: &crate::Database) -> crate::Result<bool> {
    match database.worker_pool.rx.try_recv() {
        Ok(crate::worker_pool::WorkerMessage::Maintenance) => Ok(true),
        Ok(crate::worker_pool::WorkerMessage::Close) => Err(crate::Error::unrecoverable()),
        Err(flume::TryRecvError::Empty) => Ok(false),
        Err(flume::TryRecvError::Disconnected) => Err(crate::Error::maintenance_channel_closed()),
    }
}

/// Occupies the database's bounded maintenance-wake slot without publishing task ownership.
#[doc(hidden)]
pub fn occupy_maintenance_wake_slot(database: &crate::Database) -> crate::Result<()> {
    match database
        .worker_pool
        .sender
        .try_send(crate::worker_pool::WorkerMessage::Maintenance)
    {
        Ok(()) => Ok(()),
        Err(flume::TrySendError::Full(_)) => Err(crate::Error::unrecoverable()),
        Err(flume::TrySendError::Disconnected(_)) => {
            Err(crate::Error::maintenance_channel_closed())
        }
    }
}

/// Publishes the installed recovered plan's raw initial wake without starting workers.
#[doc(hidden)]
pub fn publish_initial_recovered_maintenance(database: &crate::Database) -> crate::Result<bool> {
    database
        .supervisor
        .publish_initial_recovered_maintenance(&database.worker_pool.sender)
}

/// Waits for one exact flush generation or the retained maintenance terminal.
#[doc(hidden)]
pub fn wait_for_flush_generation(keyspace: &crate::Keyspace, generation: u64) -> crate::Result<()> {
    keyspace.supervisor.maintenance.wait_for_generation(
        keyspace,
        crate::maintenance::MaintenanceKind::Flush,
        generation,
        || keyspace.supervisor.current_maintenance_error(),
    )
}
