// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};

const FRESH_CREATION_FAULT_COUNT: usize = 25;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub enum FreshCreationFault {
    RootDirectoryCreation,
    RootParentDirectorySync,
    LockCreation,
    LockIdentityBinding,
    LockFileSync,
    LockDirectorySync,
    KeyspacesCreation,
    KeyspacesDirectorySync,
    JournalCreation,
    JournalDirectorySync,
    MetadataTreeCreation,
    MarkerCreation,
    MarkerWrite,
    MarkerFileSync,
    MarkerPublication,
    DatabaseDirectorySync,
    Cleanup,
    MarkerRemoval,
    MarkerRetirementDirectorySync,
    KeyspacesRemoval,
    JournalRemoval,
    LockRemoval,
    CleanupDirectorySync,
    CreatedDirectoryRemoval,
    CreatedParentDirectorySync,
}

impl FreshCreationFault {
    const fn index(self) -> usize {
        match self {
            Self::RootDirectoryCreation => 0,
            Self::RootParentDirectorySync => 1,
            Self::LockCreation => 2,
            Self::LockIdentityBinding => 3,
            Self::LockFileSync => 4,
            Self::LockDirectorySync => 5,
            Self::KeyspacesCreation => 6,
            Self::KeyspacesDirectorySync => 7,
            Self::JournalCreation => 8,
            Self::JournalDirectorySync => 9,
            Self::MetadataTreeCreation => 10,
            Self::MarkerCreation => 11,
            Self::MarkerWrite => 12,
            Self::MarkerFileSync => 13,
            Self::MarkerPublication => 14,
            Self::DatabaseDirectorySync => 15,
            Self::Cleanup => 16,
            Self::MarkerRemoval => 17,
            Self::MarkerRetirementDirectorySync => 18,
            Self::KeyspacesRemoval => 19,
            Self::JournalRemoval => 20,
            Self::LockRemoval => 21,
            Self::CleanupDirectorySync => 22,
            Self::CreatedDirectoryRemoval => 23,
            Self::CreatedParentDirectorySync => 24,
        }
    }
}

#[derive(Clone, Copy)]
struct ArmedFault {
    generation: u64,
    remaining: u64,
}

struct FaultRegistry {
    next_generation: u64,
    armed: [Option<ArmedFault>; FRESH_CREATION_FAULT_COUNT],
}

impl Default for FaultRegistry {
    fn default() -> Self {
        Self {
            next_generation: 0,
            armed: [None; FRESH_CREATION_FAULT_COUNT],
        }
    }
}

static FRESH_CREATION_FAULTS: OnceLock<Mutex<FaultRegistry>> = OnceLock::new();

/// Guard for one occurrence-addressed fresh-database creation fault.
#[doc(hidden)]
#[must_use = "dropping the guard disarms an unconsumed fault"]
pub struct FreshCreationFaultGuard {
    fault: FreshCreationFault,
    generation: u64,
}

impl Drop for FreshCreationFaultGuard {
    fn drop(&mut self) {
        let mut registry =
            lock(FRESH_CREATION_FAULTS.get_or_init(|| Mutex::new(FaultRegistry::default())));
        let slot = &mut registry.armed[self.fault.index()];
        if slot
            .as_ref()
            .is_some_and(|armed| armed.generation == self.generation)
        {
            *slot = None;
        }
    }
}

/// Fails the selected one-based occurrence of a fresh-database creation operation.
///
/// # Panics
///
/// Panics when `occurrence` is zero or the process-local generation counter is exhausted.
#[doc(hidden)]
#[must_use]
pub fn fail_fresh_creation_at(
    fault: FreshCreationFault,
    occurrence: u64,
) -> FreshCreationFaultGuard {
    assert!(occurrence > 0, "fault occurrence must be greater than zero");
    let mut registry =
        lock(FRESH_CREATION_FAULTS.get_or_init(|| Mutex::new(FaultRegistry::default())));
    registry.next_generation = registry
        .next_generation
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    let generation = registry.next_generation;
    registry.armed[fault.index()] = Some(ArmedFault {
        generation,
        remaining: occurrence,
    });
    FreshCreationFaultGuard { fault, generation }
}

pub(crate) fn maybe_fail_fresh_creation(fault: FreshCreationFault) -> std::io::Result<()> {
    let mut registry =
        lock(FRESH_CREATION_FAULTS.get_or_init(|| Mutex::new(FaultRegistry::default())));
    let slot = &mut registry.armed[fault.index()];
    match slot {
        Some(armed) if armed.remaining > 1 => {
            armed.remaining -= 1;
            Ok(())
        }
        Some(_) => {
            *slot = None;
            Err(std::io::Error::other(
                "injected fresh-database creation failure",
            ))
        }
        None => Ok(()),
    }
}

#[derive(Default)]
struct PauseState {
    reached: bool,
    released: bool,
}

struct PauseGate {
    state: Mutex<PauseState>,
    changed: Condvar,
}

static FRESH_BEFORE_COMMIT_PAUSE: OnceLock<Mutex<Option<Weak<PauseGate>>>> = OnceLock::new();
static FRESH_BEFORE_CLEANUP_PAUSE: OnceLock<Mutex<Option<Weak<PauseGate>>>> = OnceLock::new();

fn commit_pause_slot() -> &'static Mutex<Option<Weak<PauseGate>>> {
    FRESH_BEFORE_COMMIT_PAUSE.get_or_init(|| Mutex::new(None))
}

fn cleanup_pause_slot() -> &'static Mutex<Option<Weak<PauseGate>>> {
    FRESH_BEFORE_CLEANUP_PAUSE.get_or_init(|| Mutex::new(None))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Controls one test-only fresh-creation pause.
#[doc(hidden)]
pub struct FreshCreationPause {
    gate: Arc<PauseGate>,
    slot: &'static Mutex<Option<Weak<PauseGate>>>,
}

impl FreshCreationPause {
    /// Waits up to ten seconds for fresh creation to reach the armed boundary.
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

    /// Releases the paused fresh-creation boundary.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for FreshCreationPause {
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

/// Pauses the next fresh database after runtime startup and before marker publication.
#[doc(hidden)]
#[must_use]
pub fn arm_fresh_before_commit_pause() -> FreshCreationPause {
    arm_pause(commit_pause_slot())
}

/// Pauses the next failed fresh database after runtime shutdown and before filesystem cleanup.
#[doc(hidden)]
#[must_use]
pub fn arm_fresh_before_cleanup_pause() -> FreshCreationPause {
    arm_pause(cleanup_pause_slot())
}

fn arm_pause(slot: &'static Mutex<Option<Weak<PauseGate>>>) -> FreshCreationPause {
    let gate = Arc::new(PauseGate {
        state: Mutex::new(PauseState::default()),
        changed: Condvar::new(),
    });
    *lock(slot) = Some(Arc::downgrade(&gate));
    FreshCreationPause { gate, slot }
}

pub(crate) fn maybe_pause_fresh_before_commit() {
    maybe_pause(commit_pause_slot());
}

pub(crate) fn maybe_pause_fresh_before_cleanup() {
    maybe_pause(cleanup_pause_slot());
}

fn maybe_pause(slot: &'static Mutex<Option<Weak<PauseGate>>>) {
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
