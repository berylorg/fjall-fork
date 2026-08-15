// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

static NEXT_GENERATION: AtomicU64 = AtomicU64::new(0);
static WORKER_SPAWN_FAILURE: AtomicU64 = AtomicU64::new(0);
static WORKER_SPAWN_INDEX: AtomicUsize = AtomicUsize::new(usize::MAX);
static ACTIVE_WORKERS: AtomicUsize = AtomicUsize::new(0);

/// Guard for one injected maintenance-worker spawn failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct WorkerSpawnFault {
    generation: u64,
}

impl Drop for WorkerSpawnFault {
    fn drop(&mut self) {
        let _ = WORKER_SPAWN_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the worker spawn at the selected zero-based index.
#[doc(hidden)]
#[must_use]
pub fn fail_worker_spawn_at(worker_index: usize) -> WorkerSpawnFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    WORKER_SPAWN_INDEX.store(worker_index, Ordering::Relaxed);
    WORKER_SPAWN_FAILURE.store(generation, Ordering::Release);
    WorkerSpawnFault { generation }
}

/// Returns the number of maintenance workers currently retained by this test process.
#[doc(hidden)]
#[must_use]
pub fn active_worker_count() -> usize {
    ACTIVE_WORKERS.load(Ordering::Acquire)
}

/// Returns the number of maintenance workers retained by one database.
#[doc(hidden)]
#[must_use]
pub fn database_worker_count(database: &crate::Database) -> usize {
    database.active_thread_counter.load(Ordering::Acquire)
}

/// Creates a database without starting maintenance workers.
#[doc(hidden)]
pub fn create_without_maintenance_workers(
    mut config: crate::Config,
) -> crate::Result<crate::Database> {
    config.suppress_maintenance_workers_for_test = true;
    crate::Database::create(config)
}

/// Recovers a database without starting maintenance workers.
#[doc(hidden)]
pub fn recover_without_maintenance_workers(
    mut config: crate::Config,
) -> crate::Result<crate::Database> {
    config.suppress_maintenance_workers_for_test = true;
    crate::Database::recover(config)
}

pub(crate) fn maybe_fail_worker_spawn(worker_index: usize) -> bool {
    let generation = WORKER_SPAWN_FAILURE.load(Ordering::Acquire);
    generation != 0
        && WORKER_SPAWN_INDEX.load(Ordering::Relaxed) == worker_index
        && WORKER_SPAWN_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
}

pub(crate) fn record_worker_started() {
    ACTIVE_WORKERS.fetch_add(1, Ordering::AcqRel);
}

pub(crate) fn record_worker_stopped() {
    let previous = ACTIVE_WORKERS.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(previous > 0, "active worker test counter underflow");
}
