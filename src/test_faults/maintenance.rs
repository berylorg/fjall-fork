// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};

static NEXT_GENERATION: AtomicU64 = AtomicU64::new(0);
static MAINTENANCE_WAKE_FAILURE: AtomicU64 = AtomicU64::new(0);
static MAINTENANCE_TASK_PANIC: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct BoundaryPauseState {
    reached: bool,
    released: bool,
}

struct BoundaryPauseGate {
    state: Mutex<BoundaryPauseState>,
    changed: Condvar,
}

struct FlushStartPauseState {
    expected: usize,
    reached: usize,
    released: bool,
}

struct FlushStartPauseGate {
    state: Mutex<FlushStartPauseState>,
    changed: Condvar,
}

type BoundaryPauseSlot = OnceLock<Mutex<Option<Weak<BoundaryPauseGate>>>>;

static FLUSH_PUBLICATION_PAUSE: BoundaryPauseSlot = OnceLock::new();
static FLUSH_AFTER_PUBLICATION_PAUSE: BoundaryPauseSlot = OnceLock::new();
static FLUSH_AFTER_JOURNAL_MAINTENANCE_PAUSE: BoundaryPauseSlot = OnceLock::new();
static ROTATION_BEFORE_FLUSH_REQUEST_PAUSE: BoundaryPauseSlot = OnceLock::new();
static FLUSH_START_PAUSE: OnceLock<Mutex<Option<Weak<FlushStartPauseGate>>>> = OnceLock::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn flush_publication_pause_slot() -> &'static Mutex<Option<Weak<BoundaryPauseGate>>> {
    FLUSH_PUBLICATION_PAUSE.get_or_init(|| Mutex::new(None))
}

fn flush_after_publication_pause_slot() -> &'static Mutex<Option<Weak<BoundaryPauseGate>>> {
    FLUSH_AFTER_PUBLICATION_PAUSE.get_or_init(|| Mutex::new(None))
}

fn flush_after_journal_maintenance_pause_slot() -> &'static Mutex<Option<Weak<BoundaryPauseGate>>> {
    FLUSH_AFTER_JOURNAL_MAINTENANCE_PAUSE.get_or_init(|| Mutex::new(None))
}

fn rotation_before_flush_request_pause_slot() -> &'static Mutex<Option<Weak<BoundaryPauseGate>>> {
    ROTATION_BEFORE_FLUSH_REQUEST_PAUSE.get_or_init(|| Mutex::new(None))
}

fn flush_start_pause_slot() -> &'static Mutex<Option<Weak<FlushStartPauseGate>>> {
    FLUSH_START_PAUSE.get_or_init(|| Mutex::new(None))
}

/// Guard for one injected maintenance-wake disconnection.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct MaintenanceWakeFault {
    generation: u64,
}

impl Drop for MaintenanceWakeFault {
    fn drop(&mut self) {
        let _ = MAINTENANCE_WAKE_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next worker wake after its maintenance request is durably owned in memory.
#[doc(hidden)]
#[must_use]
pub fn fail_next_maintenance_wake() -> MaintenanceWakeFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    MAINTENANCE_WAKE_FAILURE.store(generation, Ordering::Release);
    MaintenanceWakeFault { generation }
}

pub(crate) fn maybe_fail_maintenance_wake() -> bool {
    let generation = MAINTENANCE_WAKE_FAILURE.load(Ordering::Acquire);
    generation != 0
        && MAINTENANCE_WAKE_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
}

/// Guard for one injected maintenance-worker panic.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct MaintenanceTaskPanic {
    generation: u64,
}

impl Drop for MaintenanceTaskPanic {
    fn drop(&mut self) {
        let _ = MAINTENANCE_TASK_PANIC.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Panics the next worker after it claims accepted maintenance.
#[doc(hidden)]
#[must_use]
pub fn panic_next_maintenance_task() -> MaintenanceTaskPanic {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    MAINTENANCE_TASK_PANIC.store(generation, Ordering::Release);
    MaintenanceTaskPanic { generation }
}

pub(crate) fn maybe_panic_maintenance_task() {
    let generation = MAINTENANCE_TASK_PANIC.load(Ordering::Acquire);
    if generation != 0
        && MAINTENANCE_TASK_PANIC
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        panic!("injected maintenance worker panic");
    }
}

/// Controls one test-only pause after a flush worker owns its tree publication lock.
#[doc(hidden)]
pub struct FlushPublicationPause {
    gate: Arc<BoundaryPauseGate>,
}

impl FlushPublicationPause {
    /// Waits up to ten seconds for the selected flush to acquire its publication lock.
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

    /// Releases the paused flush.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for FlushPublicationPause {
    fn drop(&mut self) {
        self.release();
        let mut registered = lock(flush_publication_pause_slot());
        if registered
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|current| Arc::ptr_eq(&current, &self.gate))
        {
            *registered = None;
        }
    }
}

/// Pauses the next flush worker immediately after it acquires the real tree publication lock.
#[doc(hidden)]
#[must_use]
pub fn arm_flush_publication_pause() -> FlushPublicationPause {
    let gate = Arc::new(BoundaryPauseGate {
        state: Mutex::new(BoundaryPauseState::default()),
        changed: Condvar::new(),
    });
    *lock(flush_publication_pause_slot()) = Some(Arc::downgrade(&gate));
    FlushPublicationPause { gate }
}

pub(crate) fn maybe_pause_flush_publication() {
    let gate = lock(flush_publication_pause_slot())
        .as_ref()
        .and_then(Weak::upgrade);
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

/// Controls a test-only pause at one Fjall-side flush completion stage.
#[doc(hidden)]
pub struct FlushCompletionPause {
    gate: Arc<BoundaryPauseGate>,
    slot: &'static Mutex<Option<Weak<BoundaryPauseGate>>>,
}

impl FlushCompletionPause {
    /// Waits up to ten seconds for the selected flush stage.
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

    /// Releases the paused flush.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for FlushCompletionPause {
    fn drop(&mut self) {
        self.release();
        let mut registered = lock(self.slot);
        if registered
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|current| Arc::ptr_eq(&current, &self.gate))
        {
            *registered = None;
        }
    }
}

fn arm_flush_completion_pause(
    slot: &'static Mutex<Option<Weak<BoundaryPauseGate>>>,
) -> FlushCompletionPause {
    let gate = Arc::new(BoundaryPauseGate {
        state: Mutex::new(BoundaryPauseState::default()),
        changed: Condvar::new(),
    });
    *lock(slot) = Some(Arc::downgrade(&gate));
    FlushCompletionPause { gate, slot }
}

/// Pauses the next background flush after dependency publication and logical retirement.
#[doc(hidden)]
#[must_use]
pub fn arm_flush_after_publication_pause() -> FlushCompletionPause {
    arm_flush_completion_pause(flush_after_publication_pause_slot())
}

/// Pauses the next background flush after required journal maintenance.
#[doc(hidden)]
#[must_use]
pub fn arm_flush_after_journal_maintenance_pause() -> FlushCompletionPause {
    arm_flush_completion_pause(flush_after_journal_maintenance_pause_slot())
}

/// Pauses the next rotation after publication and before its flush request.
#[doc(hidden)]
#[must_use]
pub fn arm_rotation_before_flush_request_pause() -> FlushCompletionPause {
    arm_flush_completion_pause(rotation_before_flush_request_pause_slot())
}

fn maybe_pause_flush_completion(slot: &'static Mutex<Option<Weak<BoundaryPauseGate>>>) {
    let gate = lock(slot).as_ref().and_then(Weak::upgrade);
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

pub(crate) fn maybe_pause_flush_after_publication() {
    maybe_pause_flush_completion(flush_after_publication_pause_slot());
}

pub(crate) fn maybe_pause_flush_after_journal_maintenance() {
    maybe_pause_flush_completion(flush_after_journal_maintenance_pause_slot());
}

pub(crate) fn maybe_pause_rotation_before_flush_request() {
    maybe_pause_flush_completion(rotation_before_flush_request_pause_slot());
}

/// Controls a pause after workers claim a configured number of distinct flush tasks.
#[doc(hidden)]
pub struct FlushStartPause {
    gate: Arc<FlushStartPauseGate>,
}

impl FlushStartPause {
    /// Waits up to ten seconds for the configured number of flush tasks to become active.
    #[must_use]
    pub fn wait_until_reached(&self) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut state = lock(&self.gate.state);
        while state.reached < state.expected {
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

    /// Releases every claimed flush task.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for FlushStartPause {
    fn drop(&mut self) {
        self.release();
        let mut registered = lock(flush_start_pause_slot());
        if registered
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|current| Arc::ptr_eq(&current, &self.gate))
        {
            *registered = None;
        }
    }
}

/// Pauses the next `expected` claimed flush tasks before any dependency work begins.
#[doc(hidden)]
#[must_use]
pub fn arm_flush_start_pause(expected: usize) -> FlushStartPause {
    assert!(expected > 0, "expected active flush count must be positive");
    let gate = Arc::new(FlushStartPauseGate {
        state: Mutex::new(FlushStartPauseState {
            expected,
            reached: 0,
            released: false,
        }),
        changed: Condvar::new(),
    });
    *lock(flush_start_pause_slot()) = Some(Arc::downgrade(&gate));
    FlushStartPause { gate }
}

pub(crate) fn maybe_pause_flush_start() {
    let gate = lock(flush_start_pause_slot())
        .as_ref()
        .and_then(Weak::upgrade);
    let Some(gate) = gate else {
        return;
    };

    let mut state = lock(&gate.state);
    if state.reached < state.expected {
        state.reached += 1;
        gate.changed.notify_all();
    }
    while !state.released {
        state = gate
            .changed
            .wait(state)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }
}

/// Content-free snapshot of one keyspace's flush progress lifecycle.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlushProgress {
    /// Newest requested flush generation.
    pub requested: u64,

    /// Newest fully completed flush generation.
    pub completed: u64,

    /// Whether one flush task is queued.
    pub queued: bool,

    /// Whether one flush task is active.
    pub active: bool,

    /// Number of callers waiting for a flush generation.
    pub waiters: usize,
}

/// Returns one keyspace's content-free flush progress snapshot.
#[doc(hidden)]
#[must_use]
pub fn flush_progress(keyspace: &crate::Keyspace) -> Option<FlushProgress> {
    keyspace
        .supervisor
        .maintenance
        .progress_snapshot(keyspace, crate::maintenance::MaintenanceKind::Flush)
        .map(
            |(requested, completed, queued, active, waiters)| FlushProgress {
                requested,
                completed,
                queued,
                active,
                waiters,
            },
        )
}

/// Content-free snapshot of one keyspace's compaction progress lifecycle.
#[doc(hidden)]
pub type CompactionProgress = FlushProgress;

/// Returns one keyspace's content-free compaction progress snapshot.
#[doc(hidden)]
#[must_use]
pub fn compaction_progress(keyspace: &crate::Keyspace) -> Option<CompactionProgress> {
    keyspace
        .supervisor
        .maintenance
        .progress_snapshot(keyspace, crate::maintenance::MaintenanceKind::Compact)
        .map(
            |(requested, completed, queued, active, waiters)| CompactionProgress {
                requested,
                completed,
                queued,
                active,
                waiters,
            },
        )
}

/// Waits for an exact compaction generation or the retained maintenance terminal.
#[doc(hidden)]
pub fn wait_for_compaction_generation(
    keyspace: &crate::Keyspace,
    generation: u64,
) -> crate::Result<()> {
    keyspace.supervisor.maintenance.wait_for_generation(
        keyspace,
        crate::maintenance::MaintenanceKind::Compact,
        generation,
        || keyspace.supervisor.current_maintenance_error(),
    )
}

/// Waits up to ten seconds for at least `expected` flush-generation waiters.
#[doc(hidden)]
#[must_use]
pub fn wait_for_flush_waiters(keyspace: &crate::Keyspace, expected: usize) -> bool {
    keyspace.supervisor.maintenance.wait_for_waiters(
        keyspace,
        crate::maintenance::MaintenanceKind::Flush,
        expected,
        std::time::Duration::from_secs(10),
    )
}

/// Returns the number of coalesced application-maintenance tasks in the supervisor queue.
#[doc(hidden)]
#[must_use]
pub fn maintenance_queue_len(database: &crate::Database) -> usize {
    database.supervisor.maintenance.queued_count()
}

/// Runs the next task from the real database maintenance queue synchronously.
#[doc(hidden)]
pub fn run_next_maintenance(database: &crate::Database) -> crate::Result<bool> {
    crate::worker_pool::run_next_maintenance(database)
}
