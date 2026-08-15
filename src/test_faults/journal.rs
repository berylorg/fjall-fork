// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};

static NEXT_GENERATION: AtomicU64 = AtomicU64::new(0);
static JOURNAL_WRITE_FAILURE: AtomicU64 = AtomicU64::new(0);
static JOURNAL_PERSIST_FAILURE: AtomicU64 = AtomicU64::new(0);
static JOURNAL_FILE_INITIALIZATION_FAILURE: AtomicU64 = AtomicU64::new(0);
static JOURNAL_DIRECTORY_SYNC_FAILURE: AtomicU64 = AtomicU64::new(0);
static JOURNAL_FILE_REMOVAL_FAILURE: AtomicU64 = AtomicU64::new(0);
static FORCE_WORKER_JOURNAL_ROTATION: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct BoundaryPauseState {
    reached: bool,
    released: bool,
}

struct BoundaryPauseGate {
    state: Mutex<BoundaryPauseState>,
    changed: Condvar,
}

type BoundaryPauseSlot = OnceLock<Mutex<Option<Weak<BoundaryPauseGate>>>>;

static JOURNAL_MUTATION_PAUSE: BoundaryPauseSlot = OnceLock::new();
static JOURNAL_ROTATION_ADMISSION_PAUSE: BoundaryPauseSlot = OnceLock::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn journal_mutation_pause_slot() -> &'static Mutex<Option<Weak<BoundaryPauseGate>>> {
    JOURNAL_MUTATION_PAUSE.get_or_init(|| Mutex::new(None))
}

fn journal_rotation_admission_pause_slot() -> &'static Mutex<Option<Weak<BoundaryPauseGate>>> {
    JOURNAL_ROTATION_ADMISSION_PAUSE.get_or_init(|| Mutex::new(None))
}

/// Guard for one armed journal-write failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct JournalWriteFault {
    generation: u64,
}

impl Drop for JournalWriteFault {
    fn drop(&mut self) {
        let _ = JOURNAL_WRITE_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next live journal write after preflight and before its first byte is appended.
#[doc(hidden)]
#[must_use]
pub fn fail_next_journal_write() -> JournalWriteFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    JOURNAL_WRITE_FAILURE.store(generation, Ordering::Release);
    JournalWriteFault { generation }
}

pub(crate) fn maybe_fail_journal_write() -> std::io::Result<()> {
    let generation = JOURNAL_WRITE_FAILURE.load(Ordering::Acquire);
    if generation != 0
        && JOURNAL_WRITE_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::other("injected journal write failure"));
    }
    Ok(())
}

/// Guard for one armed journal-persistence failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct JournalPersistFault {
    generation: u64,
}

impl Drop for JournalPersistFault {
    fn drop(&mut self) {
        let _ = JOURNAL_PERSIST_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next journal persistence barrier with `PermissionDenied`.
#[doc(hidden)]
#[must_use]
pub fn fail_next_journal_persist() -> JournalPersistFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    JOURNAL_PERSIST_FAILURE.store(generation, Ordering::Release);
    JournalPersistFault { generation }
}

pub(crate) fn maybe_fail_journal_persist() -> std::io::Result<()> {
    let generation = JOURNAL_PERSIST_FAILURE.load(Ordering::Acquire);
    if generation != 0
        && JOURNAL_PERSIST_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
    }
    Ok(())
}

/// Guard for one forced worker journal-rotation decision.
#[doc(hidden)]
#[must_use = "dropping the guard disarms the forced decision"]
pub struct WorkerJournalRotation {
    generation: u64,
}

impl Drop for WorkerJournalRotation {
    fn drop(&mut self) {
        let _ = FORCE_WORKER_JOURNAL_ROTATION.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Forces the next flush worker to enter the real journal-rotation decision boundary.
#[doc(hidden)]
#[must_use]
pub fn force_next_worker_journal_rotation() -> WorkerJournalRotation {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    FORCE_WORKER_JOURNAL_ROTATION.store(generation, Ordering::Release);
    WorkerJournalRotation { generation }
}

pub(crate) fn maybe_force_worker_journal_rotation() -> bool {
    let generation = FORCE_WORKER_JOURNAL_ROTATION.load(Ordering::Acquire);
    generation != 0
        && FORCE_WORKER_JOURNAL_ROTATION
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
}

/// Guard for one armed failure after a new journal file is opened but before it is initialized.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct JournalFileInitializationFault {
    generation: u64,
}

impl Drop for JournalFileInitializationFault {
    fn drop(&mut self) {
        let _ = JOURNAL_FILE_INITIALIZATION_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next journal-file initialization after creation so rollback can be verified.
#[doc(hidden)]
#[must_use]
pub fn fail_next_journal_file_initialization() -> JournalFileInitializationFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    JOURNAL_FILE_INITIALIZATION_FAILURE.store(generation, Ordering::Release);
    JournalFileInitializationFault { generation }
}

pub(crate) fn maybe_fail_journal_file_initialization() -> std::io::Result<()> {
    let generation = JOURNAL_FILE_INITIALIZATION_FAILURE.load(Ordering::Acquire);
    if generation != 0
        && JOURNAL_FILE_INITIALIZATION_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::other(
            "injected journal-file initialization failure",
        ));
    }
    Ok(())
}

/// Guard for one armed journal-directory synchronization failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct JournalDirectorySyncFault {
    generation: u64,
}

impl Drop for JournalDirectorySyncFault {
    fn drop(&mut self) {
        let _ = JOURNAL_DIRECTORY_SYNC_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next rotation before its candidate journal is published.
#[doc(hidden)]
#[must_use]
pub fn fail_next_journal_directory_sync() -> JournalDirectorySyncFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    JOURNAL_DIRECTORY_SYNC_FAILURE.store(generation, Ordering::Release);
    JournalDirectorySyncFault { generation }
}

pub(crate) fn maybe_fail_journal_directory_sync() -> std::io::Result<()> {
    let generation = JOURNAL_DIRECTORY_SYNC_FAILURE.load(Ordering::Acquire);
    if generation != 0
        && JOURNAL_DIRECTORY_SYNC_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::other(
            "injected journal directory sync failure",
        ));
    }
    Ok(())
}

/// Guard for one armed Fjall-owned journal-file removal failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct JournalFileRemovalFault {
    generation: u64,
}

impl Drop for JournalFileRemovalFault {
    fn drop(&mut self) {
        let _ = JOURNAL_FILE_REMOVAL_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next candidate cleanup or sealed-journal removal before the file or slot changes.
#[doc(hidden)]
#[must_use]
pub fn fail_next_journal_file_removal() -> JournalFileRemovalFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    JOURNAL_FILE_REMOVAL_FAILURE.store(generation, Ordering::Release);
    JournalFileRemovalFault { generation }
}

pub(crate) fn maybe_fail_journal_file_removal() -> std::io::Result<()> {
    let generation = JOURNAL_FILE_REMOVAL_FAILURE.load(Ordering::Acquire);
    if generation != 0
        && JOURNAL_FILE_REMOVAL_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::other(
            "injected journal-file removal failure",
        ));
    }
    Ok(())
}

/// Controls one test-only pause while a mutation owns the journal serialization boundary.
#[doc(hidden)]
pub struct JournalMutationPause {
    gate: Arc<BoundaryPauseGate>,
}

impl JournalMutationPause {
    /// Waits up to ten seconds for the selected mutation to acquire the journal boundary.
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

    /// Releases the paused mutation.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for JournalMutationPause {
    fn drop(&mut self) {
        self.release();
        let mut registered = lock(journal_mutation_pause_slot());
        if registered
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|current| Arc::ptr_eq(&current, &self.gate))
        {
            *registered = None;
        }
    }
}

/// Pauses the next selected mutation after it owns its journal serialization boundary.
#[doc(hidden)]
#[must_use]
pub fn arm_journal_mutation_pause() -> JournalMutationPause {
    let gate = Arc::new(BoundaryPauseGate {
        state: Mutex::new(BoundaryPauseState::default()),
        changed: Condvar::new(),
    });
    *lock(journal_mutation_pause_slot()) = Some(Arc::downgrade(&gate));
    JournalMutationPause { gate }
}

pub(crate) fn maybe_pause_journal_mutation() {
    let gate = lock(journal_mutation_pause_slot())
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

/// Controls one test-only pause after journal-file admission but before candidate creation.
#[doc(hidden)]
pub struct JournalRotationAdmissionPause {
    gate: Arc<BoundaryPauseGate>,
}

impl JournalRotationAdmissionPause {
    /// Waits up to ten seconds for rotation admission.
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

    /// Releases the paused rotation.
    pub fn release(&self) {
        let mut state = lock(&self.gate.state);
        state.released = true;
        self.gate.changed.notify_all();
    }
}

impl Drop for JournalRotationAdmissionPause {
    fn drop(&mut self) {
        self.release();
        let mut registered = lock(journal_rotation_admission_pause_slot());
        if registered
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|current| Arc::ptr_eq(&current, &self.gate))
        {
            *registered = None;
        }
    }
}

/// Pauses the next rotation after prospective admission and before filesystem creation.
#[doc(hidden)]
#[must_use]
pub fn arm_journal_rotation_admission_pause() -> JournalRotationAdmissionPause {
    let gate = Arc::new(BoundaryPauseGate {
        state: Mutex::new(BoundaryPauseState::default()),
        changed: Condvar::new(),
    });
    *lock(journal_rotation_admission_pause_slot()) = Some(Arc::downgrade(&gate));
    JournalRotationAdmissionPause { gate }
}

pub(crate) fn maybe_pause_journal_rotation_after_admission() {
    let gate = lock(journal_rotation_admission_pause_slot())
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

/// Returns the active journal's logical append position without retaining journal content.
#[doc(hidden)]
pub fn active_journal_position(database: &crate::Database) -> crate::Result<u64> {
    database.supervisor.journal.get_writer().pos()
}

/// Runs one real journal-file rotation synchronously with current live keyspace watermarks.
#[doc(hidden)]
pub fn rotate_journal(database: &crate::Database) -> crate::Result<()> {
    use lsm_tree::AbstractTree;

    let mut writer = database.supervisor.journal.get_writer();
    database.supervisor.check_mutation_health()?;
    let result = {
        let mut manager = database
            .supervisor
            .journal_manager
            .write()
            .expect("lock is poisoned");
        let keyspaces = database
            .supervisor
            .keyspaces
            .write()
            .expect("lock is poisoned");
        let mut watermarks = Vec::with_capacity(keyspaces.len());
        for keyspace in keyspaces.values() {
            if let Some(lsn) = keyspace.tree.get_highest_memtable_seqno() {
                watermarks.push(crate::journal::manager::EvictionWatermark {
                    keyspace: keyspace.clone(),
                    lsn,
                });
            }
        }
        drop(keyspaces);
        manager.rotate_journal(&mut writer, watermarks)
    };
    drop(writer);
    if result.is_err() {
        database.supervisor.notify_journal_progress();
    }
    result
}

/// Runs real sealed-journal eviction synchronously.
#[doc(hidden)]
pub fn maintain_journals(database: &crate::Database) -> crate::Result<bool> {
    let evicted = database
        .supervisor
        .journal_manager
        .write()
        .expect("lock is poisoned")
        .maintenance()?;
    if evicted {
        database.supervisor.notify_journal_progress();
    }
    Ok(evicted)
}

/// Waits up to ten seconds for the exact live journal-file count.
#[doc(hidden)]
#[must_use]
pub fn wait_for_journal_count(database: &crate::Database, expected: usize) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut wait_guard = lock(&database.supervisor.backpressure_lock);
    loop {
        let current = database
            .supervisor
            .journal_manager
            .read()
            .expect("lock is poisoned")
            .journal_count();
        if current == expected {
            return true;
        }
        if database.supervisor.check_mutation_health().is_err() {
            return false;
        }

        let now = std::time::Instant::now();
        if now >= deadline {
            return false;
        }
        let waited = database
            .supervisor
            .journal_progress
            .wait_timeout(wait_guard, deadline - now);
        wait_guard = match waited {
            Ok((guard, _)) => guard,
            Err(poisoned) => poisoned.into_inner().0,
        };
    }
}

/// Returns the active journal's current record length and retained record-workspace capacity.
#[doc(hidden)]
#[must_use]
pub fn active_journal_record_workspace(database: &crate::Database) -> (usize, usize) {
    database
        .supervisor
        .journal
        .get_writer()
        .record_workspace_state()
}

/// Returns whether an exact LZ4 output extent fits the journal's encoded-length field.
#[cfg(feature = "lz4")]
#[doc(hidden)]
#[must_use]
pub fn lz4_encoded_extent_is_representable(encoded_len: u64) -> bool {
    usize::try_from(encoded_len).is_ok_and(crate::journal::lz4_encoded_len_is_representable)
}
