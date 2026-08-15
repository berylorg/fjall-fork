// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak,
};

#[derive(Default)]
struct PauseState {
    reached: bool,
    released: bool,
}

struct PauseGate {
    state: Mutex<PauseState>,
    changed: Condvar,
}

static RECOVERY_BEFORE_COMMIT_PAUSE: OnceLock<Mutex<Option<Weak<PauseGate>>>> = OnceLock::new();
static RECOVERY_AFTER_ADMISSION_PAUSE: OnceLock<Mutex<Option<Weak<PauseGate>>>> = OnceLock::new();
static FORCE_RECOVERY_KEY_FINGERPRINT_COLLISION: AtomicBool = AtomicBool::new(false);
static FAIL_NEXT_RECOVERY_REVALIDATION_CHECKSUM: AtomicBool = AtomicBool::new(false);
static RECOVERY_RAW_CHUNK_HIGH_WATER: AtomicUsize = AtomicUsize::new(0);
static RECOVERY_BATCH_INDEX_HIGH_WATER: AtomicUsize = AtomicUsize::new(0);
static RECOVERY_KEY_WORKSPACE_HIGH_WATER: AtomicUsize = AtomicUsize::new(0);
static RECOVERY_ENCODED_WORKSPACE_HIGH_WATER: AtomicUsize = AtomicUsize::new(0);
static RECOVERY_DECODED_WORKSPACE_HIGH_WATER: AtomicUsize = AtomicUsize::new(0);
static RECOVERY_COMMIT_FAULTS: OnceLock<Mutex<RecoveryCommitFaultRegistry>> = OnceLock::new();

const RECOVERY_COMMIT_FAULT_COUNT: usize = 9;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub enum RecoveryCommitFault {
    JournalFileSync,
    DatabaseDirectorySync,
    KeyspaceDirectorySync,
    JournalRepairBeforeApply,
    MetadataTreeFinish,
    ApplicationTreeFinish,
    OrphanRemoval,
    SealedJournalRemoval,
    RuntimeKeyspaceInstall,
}

impl RecoveryCommitFault {
    const fn index(self) -> usize {
        match self {
            Self::JournalFileSync => 0,
            Self::DatabaseDirectorySync => 1,
            Self::KeyspaceDirectorySync => 2,
            Self::JournalRepairBeforeApply => 3,
            Self::MetadataTreeFinish => 4,
            Self::ApplicationTreeFinish => 5,
            Self::OrphanRemoval => 6,
            Self::SealedJournalRemoval => 7,
            Self::RuntimeKeyspaceInstall => 8,
        }
    }
}

#[derive(Clone, Copy)]
struct ArmedRecoveryCommitFault {
    generation: u64,
    remaining: u64,
}

struct RecoveryCommitFaultRegistry {
    next_generation: u64,
    armed: [Option<ArmedRecoveryCommitFault>; RECOVERY_COMMIT_FAULT_COUNT],
}

impl Default for RecoveryCommitFaultRegistry {
    fn default() -> Self {
        Self {
            next_generation: 0,
            armed: [None; RECOVERY_COMMIT_FAULT_COUNT],
        }
    }
}

/// Content-free high-water capacities used by journal admission and replay.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[doc(hidden)]
pub struct RecoveryWorkspaceHighWater {
    pub raw_chunk_bytes: usize,
    pub batch_index_records: usize,
    pub key_bytes: usize,
    pub encoded_value_bytes: usize,
    pub decoded_value_bytes: usize,
}

/// Clears recovery workspace high-water diagnostics for one isolated fault test.
#[doc(hidden)]
pub fn reset_recovery_workspace_high_water() {
    for counter in [
        &RECOVERY_RAW_CHUNK_HIGH_WATER,
        &RECOVERY_BATCH_INDEX_HIGH_WATER,
        &RECOVERY_KEY_WORKSPACE_HIGH_WATER,
        &RECOVERY_ENCODED_WORKSPACE_HIGH_WATER,
        &RECOVERY_DECODED_WORKSPACE_HIGH_WATER,
    ] {
        counter.store(0, Ordering::Release);
    }
}

/// Returns content-free recovery workspace high-water capacities.
#[doc(hidden)]
#[must_use]
pub fn recovery_workspace_high_water() -> RecoveryWorkspaceHighWater {
    RecoveryWorkspaceHighWater {
        raw_chunk_bytes: RECOVERY_RAW_CHUNK_HIGH_WATER.load(Ordering::Acquire),
        batch_index_records: RECOVERY_BATCH_INDEX_HIGH_WATER.load(Ordering::Acquire),
        key_bytes: RECOVERY_KEY_WORKSPACE_HIGH_WATER.load(Ordering::Acquire),
        encoded_value_bytes: RECOVERY_ENCODED_WORKSPACE_HIGH_WATER.load(Ordering::Acquire),
        decoded_value_bytes: RECOVERY_DECODED_WORKSPACE_HIGH_WATER.load(Ordering::Acquire),
    }
}

pub(crate) fn observe_recovery_batch_workspace(raw_chunk_bytes: usize, records: usize) {
    RECOVERY_RAW_CHUNK_HIGH_WATER.fetch_max(raw_chunk_bytes, Ordering::AcqRel);
    RECOVERY_BATCH_INDEX_HIGH_WATER.fetch_max(records, Ordering::AcqRel);
}

pub(crate) fn observe_recovery_record_workspace(
    key_bytes: usize,
    encoded_value_bytes: usize,
    decoded_value_bytes: usize,
) {
    RECOVERY_KEY_WORKSPACE_HIGH_WATER.fetch_max(key_bytes, Ordering::AcqRel);
    RECOVERY_ENCODED_WORKSPACE_HIGH_WATER.fetch_max(encoded_value_bytes, Ordering::AcqRel);
    RECOVERY_DECODED_WORKSPACE_HIGH_WATER.fetch_max(decoded_value_bytes, Ordering::AcqRel);
}

/// Guard forcing every raw-recovery key fingerprint to collide.
#[doc(hidden)]
#[must_use = "dropping the guard restores ordinary fingerprints"]
pub struct RecoveryKeyFingerprintCollision;

impl Drop for RecoveryKeyFingerprintCollision {
    fn drop(&mut self) {
        FORCE_RECOVERY_KEY_FINGERPRINT_COLLISION.store(false, Ordering::Release);
    }
}

/// Guard for one replay checksum revalidation failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms an unconsumed fault"]
pub struct RecoveryRevalidationChecksumFault;

impl Drop for RecoveryRevalidationChecksumFault {
    fn drop(&mut self) {
        FAIL_NEXT_RECOVERY_REVALIDATION_CHECKSUM.store(false, Ordering::Release);
    }
}

/// Makes the next admitted-journal replay checksum comparison fail.
#[doc(hidden)]
#[must_use]
pub fn fail_next_recovery_revalidation_checksum() -> RecoveryRevalidationChecksumFault {
    FAIL_NEXT_RECOVERY_REVALIDATION_CHECKSUM.store(true, Ordering::Release);
    RecoveryRevalidationChecksumFault
}

pub(crate) fn maybe_fail_recovery_revalidation_checksum(checksum: u64) -> u64 {
    if FAIL_NEXT_RECOVERY_REVALIDATION_CHECKSUM.swap(false, Ordering::AcqRel) {
        checksum ^ 1
    } else {
        checksum
    }
}

/// Forces exact-key rereads for all raw-recovery identity candidates.
#[doc(hidden)]
#[must_use]
pub fn force_recovery_key_fingerprint_collisions() -> RecoveryKeyFingerprintCollision {
    FORCE_RECOVERY_KEY_FINGERPRINT_COLLISION.store(true, Ordering::Release);
    RecoveryKeyFingerprintCollision
}

pub(crate) fn recovery_key_fingerprint(fingerprint: u64) -> u64 {
    if FORCE_RECOVERY_KEY_FINGERPRINT_COLLISION.load(Ordering::Acquire) {
        0
    } else {
        fingerprint
    }
}

/// Guard for one occurrence-addressed recovery-commit fault.
#[doc(hidden)]
#[must_use = "dropping the guard disarms an unconsumed fault"]
pub struct RecoveryCommitFaultGuard {
    fault: RecoveryCommitFault,
    generation: u64,
}

impl Drop for RecoveryCommitFaultGuard {
    fn drop(&mut self) {
        let mut registry = lock(
            RECOVERY_COMMIT_FAULTS
                .get_or_init(|| Mutex::new(RecoveryCommitFaultRegistry::default())),
        );
        let slot = &mut registry.armed[self.fault.index()];
        if slot
            .as_ref()
            .is_some_and(|armed| armed.generation == self.generation)
        {
            *slot = None;
        }
    }
}

/// Fails the selected one-based occurrence of a recovery commit operation.
///
/// # Panics
///
/// Panics when `occurrence` is zero or the process-local generation counter is exhausted.
#[doc(hidden)]
#[must_use]
pub fn fail_recovery_commit_at(
    fault: RecoveryCommitFault,
    occurrence: u64,
) -> RecoveryCommitFaultGuard {
    assert!(occurrence > 0, "fault occurrence must be greater than zero");
    let mut registry = lock(
        RECOVERY_COMMIT_FAULTS.get_or_init(|| Mutex::new(RecoveryCommitFaultRegistry::default())),
    );
    registry.next_generation = registry
        .next_generation
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    let generation = registry.next_generation;
    registry.armed[fault.index()] = Some(ArmedRecoveryCommitFault {
        generation,
        remaining: occurrence,
    });
    RecoveryCommitFaultGuard { fault, generation }
}

pub(crate) fn maybe_fail_recovery_commit(fault: RecoveryCommitFault) -> std::io::Result<()> {
    let mut registry = lock(
        RECOVERY_COMMIT_FAULTS.get_or_init(|| Mutex::new(RecoveryCommitFaultRegistry::default())),
    );
    let slot = &mut registry.armed[fault.index()];
    match slot {
        Some(armed) if armed.remaining > 1 => {
            armed.remaining -= 1;
            Ok(())
        }
        Some(_) => {
            *slot = None;
            Err(std::io::Error::other("injected recovery commit failure"))
        }
        None => Ok(()),
    }
}

fn commit_slot() -> &'static Mutex<Option<Weak<PauseGate>>> {
    RECOVERY_BEFORE_COMMIT_PAUSE.get_or_init(|| Mutex::new(None))
}

fn admission_slot() -> &'static Mutex<Option<Weak<PauseGate>>> {
    RECOVERY_AFTER_ADMISSION_PAUSE.get_or_init(|| Mutex::new(None))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Controls one test-only pause after recovery discovery and before its first commit mutation.
#[doc(hidden)]
pub struct RecoveryCommitPause {
    gate: Arc<PauseGate>,
    registration: &'static Mutex<Option<Weak<PauseGate>>>,
}

impl RecoveryCommitPause {
    /// Waits up to ten seconds for recovery to complete mutation-free discovery.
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

    /// Releases the paused recovery.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for RecoveryCommitPause {
    fn drop(&mut self) {
        self.release();
        let mut registered = lock(self.registration);
        if registered
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|current| Arc::ptr_eq(&current, &self.gate))
        {
            *registered = None;
        }
    }
}

/// Pauses the next database recovery after discovery and before its first commit mutation.
#[doc(hidden)]
#[must_use]
pub fn arm_recovery_before_commit_pause() -> RecoveryCommitPause {
    arm_pause(commit_slot())
}

/// Pauses the next database recovery after complete admission and before prepared replay.
#[doc(hidden)]
#[must_use]
pub fn arm_recovery_after_admission_pause() -> RecoveryCommitPause {
    arm_pause(admission_slot())
}

fn arm_pause(registration: &'static Mutex<Option<Weak<PauseGate>>>) -> RecoveryCommitPause {
    let gate = Arc::new(PauseGate {
        state: Mutex::new(PauseState::default()),
        changed: Condvar::new(),
    });
    *lock(registration) = Some(Arc::downgrade(&gate));
    RecoveryCommitPause { gate, registration }
}

pub(crate) fn maybe_pause_recovery_before_commit() {
    maybe_pause(commit_slot());
}

pub(crate) fn maybe_pause_recovery_after_admission() {
    maybe_pause(admission_slot());
}

fn maybe_pause(registration: &'static Mutex<Option<Weak<PauseGate>>>) {
    let gate = lock(registration).as_ref().and_then(Weak::upgrade);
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
