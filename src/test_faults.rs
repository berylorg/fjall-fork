// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod batch;
mod format;
mod fresh;
mod journal;
mod maintenance;
mod metadata;
mod read;
mod recovered_maintenance;
mod recovery;
mod worker;

pub use batch::{
    batch_backing, batch_item_storage, fail_batch_after_visible_publication,
    fail_batch_journal_write_at, fail_batch_publication_after, BatchBackingProbe,
    BatchJournalFault, BatchJournalFaultPoint, BatchPublicationFault, BatchVisiblePublicationFault,
};
pub(crate) use batch::{
    maybe_fail_batch_after_visible_publication, maybe_fail_batch_journal_write,
    maybe_fail_batch_publication,
};
pub use format::{
    persist_noncanonical_application_threshold, persist_withdrawn_inline_application_format,
};
pub use fresh::{
    arm_fresh_before_cleanup_pause, arm_fresh_before_commit_pause, fail_fresh_creation_at,
    FreshCreationFault, FreshCreationFaultGuard, FreshCreationPause,
};
pub(crate) use fresh::{
    maybe_fail_fresh_creation, maybe_pause_fresh_before_cleanup, maybe_pause_fresh_before_commit,
};
#[cfg(feature = "lz4")]
pub use journal::lz4_encoded_extent_is_representable;
pub use journal::{
    active_journal_position, active_journal_record_workspace, arm_journal_mutation_pause,
    arm_journal_rotation_admission_pause, fail_next_journal_directory_sync,
    fail_next_journal_file_initialization, fail_next_journal_file_removal,
    fail_next_journal_persist, fail_next_journal_write, force_next_worker_journal_rotation,
    maintain_journals, rotate_journal, wait_for_journal_count, JournalDirectorySyncFault,
    JournalFileInitializationFault, JournalFileRemovalFault, JournalMutationPause,
    JournalPersistFault, JournalRotationAdmissionPause, JournalWriteFault, WorkerJournalRotation,
};
pub(crate) use journal::{
    maybe_fail_journal_directory_sync, maybe_fail_journal_file_initialization,
    maybe_fail_journal_file_removal, maybe_fail_journal_persist, maybe_fail_journal_write,
    maybe_force_worker_journal_rotation, maybe_pause_journal_mutation,
    maybe_pause_journal_rotation_after_admission,
};

pub use maintenance::{
    arm_flush_after_journal_maintenance_pause, arm_flush_after_publication_pause,
    arm_flush_publication_pause, arm_flush_start_pause, arm_rotation_before_flush_request_pause,
    compaction_progress, fail_next_maintenance_wake, flush_progress, maintenance_queue_len,
    panic_next_maintenance_task, run_next_maintenance, wait_for_compaction_generation,
    wait_for_flush_waiters, CompactionProgress, FlushCompletionPause, FlushProgress,
    FlushPublicationPause, FlushStartPause, MaintenanceTaskPanic, MaintenanceWakeFault,
};
pub(crate) use maintenance::{
    maybe_fail_maintenance_wake, maybe_panic_maintenance_task,
    maybe_pause_flush_after_journal_maintenance, maybe_pause_flush_after_publication,
    maybe_pause_flush_publication, maybe_pause_flush_start,
    maybe_pause_rotation_before_flush_request,
};
pub use metadata::{
    arm_catalog_publication_permit_pause, arm_maintenance_after_claim_pause,
    arm_maintenance_before_claim_pause, arm_metadata_after_compaction_pause,
    arm_metadata_failure_with_permit_pause, arm_metadata_requeue_wake_pause,
    arm_metadata_scheduling_pause, arm_metadata_start_pause, metadata_progress, metadata_topology,
    spawn_metadata_waiter, wait_for_metadata_generation, wait_for_metadata_waiters,
    MetadataMaintenancePause, MetadataProgress, MetadataTopology, MetadataWaiter,
};
pub(crate) use metadata::{
    maybe_pause_catalog_publication_permit, maybe_pause_maintenance_after_claim,
    maybe_pause_maintenance_before_claim, maybe_pause_metadata_after_compaction,
    maybe_pause_metadata_failure_with_permit, maybe_pause_metadata_requeue_wake,
    maybe_pause_metadata_scheduling, maybe_pause_metadata_start,
};
pub(crate) use read::maybe_fail_read_acquisition;
pub use read::{
    detach_live_keyspace, fail_next_cursor_selection, fail_read_acquisition_at,
    CursorSelectionFaultGuard, ReadAcquisitionFaultGuard,
};
pub(crate) use recovered_maintenance::maybe_pause_recovered_maintenance_rearm;
pub use recovered_maintenance::{
    arm_recovered_maintenance_rearm_pause, consume_maintenance_wake, maintenance_wake_queue_len,
    occupy_maintenance_wake_slot, publish_initial_recovered_maintenance,
    recovered_maintenance_snapshot, wait_for_flush_generation, RecoveredMaintenanceRearmPause,
    RecoveredMaintenanceSnapshot,
};
pub use recovery::{
    arm_recovery_after_admission_pause, arm_recovery_before_commit_pause,
    fail_next_recovery_revalidation_checksum, fail_recovery_commit_at,
    force_recovery_key_fingerprint_collisions, recovery_workspace_high_water,
    reset_recovery_workspace_high_water, RecoveryCommitFault, RecoveryCommitFaultGuard,
    RecoveryCommitPause, RecoveryKeyFingerprintCollision, RecoveryRevalidationChecksumFault,
    RecoveryWorkspaceHighWater,
};
pub(crate) use recovery::{
    maybe_fail_recovery_commit, maybe_fail_recovery_revalidation_checksum,
    maybe_pause_recovery_after_admission, maybe_pause_recovery_before_commit,
    observe_recovery_batch_workspace, observe_recovery_record_workspace, recovery_key_fingerprint,
};
pub use worker::{
    active_worker_count, create_without_maintenance_workers, database_worker_count,
    fail_worker_spawn_at, recover_without_maintenance_workers, WorkerSpawnFault,
};
pub(crate) use worker::{maybe_fail_worker_spawn, record_worker_started, record_worker_stopped};

use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_GENERATION: AtomicU64 = AtomicU64::new(0);
static PENDING_KEYSPACE_CLEANUP: AtomicU64 = AtomicU64::new(0);

/// Retains one exact autonomous-maintenance terminal without exposing database internals.
#[doc(hidden)]
pub fn retain_maintenance_terminal(database: &crate::Database) {
    let _ = database
        .supervisor
        .retain_maintenance_error(crate::Error::maintenance_worker_panicked());
}

/// Opaque identity of one database generation's private shared block cache.
#[doc(hidden)]
#[derive(Clone)]
pub struct CacheIdentityProbe(std::sync::Weak<lsm_tree::Cache>);

impl PartialEq for CacheIdentityProbe {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

impl Eq for CacheIdentityProbe {}

/// Opaque identity of one live Fjall database generation.
#[doc(hidden)]
#[derive(Clone)]
pub struct DatabaseIdentityProbe(std::sync::Weak<crate::db::DatabaseInner>);

impl PartialEq for DatabaseIdentityProbe {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

impl Eq for DatabaseIdentityProbe {}

/// Captures the exact cache owner used by one live database generation.
#[doc(hidden)]
#[must_use]
pub fn cache_identity(database: &crate::Database) -> CacheIdentityProbe {
    CacheIdentityProbe(std::sync::Arc::downgrade(&database.config.cache))
}

/// Captures the exact private owner of one live database generation.
#[doc(hidden)]
#[must_use]
pub fn database_identity(database: &crate::Database) -> DatabaseIdentityProbe {
    DatabaseIdentityProbe(std::sync::Arc::downgrade(&database.0))
}

/// Runs exact existing-only recovery and returns the cache size observed before recovery starts.
#[doc(hidden)]
pub fn recover_with_initial_cache_size(
    config: crate::Config,
) -> crate::Result<(crate::Database, u64)> {
    let initial_cache_size = config.cache.size();
    crate::Database::recover(config).map(|database| (database, initial_cache_size))
}

/// Checks whether a locked opened file still names the current lock path object.
#[doc(hidden)]
pub fn locked_file_matches_current_path(
    file: std::fs::File,
    path: &std::path::Path,
) -> std::io::Result<bool> {
    Ok(crate::locked_file::bind_locked_file_to_path(file, path)?.is_some())
}

/// Guard for one armed pending-keyspace cleanup failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct PendingKeyspaceCleanupFault {
    generation: u64,
}

impl Drop for PendingKeyspaceCleanupFault {
    fn drop(&mut self) {
        let _ = PENDING_KEYSPACE_CLEANUP.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next Fjall-owned pending-keyspace directory cleanup.
#[doc(hidden)]
#[must_use]
pub fn fail_next_pending_keyspace_cleanup() -> PendingKeyspaceCleanupFault {
    let generation = NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted");
    PENDING_KEYSPACE_CLEANUP.store(generation, Ordering::Release);
    PendingKeyspaceCleanupFault { generation }
}

pub(crate) fn maybe_fail_pending_keyspace_cleanup() -> std::io::Result<()> {
    let generation = PENDING_KEYSPACE_CLEANUP.load(Ordering::Acquire);
    if generation != 0
        && PENDING_KEYSPACE_CLEANUP
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::other(
            "injected pending-keyspace cleanup failure",
        ));
    }
    Ok(())
}

/// Content-free memtable usage observed by fault tests.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemtableChargeProbe {
    payload_bytes: u64,
    record_slots: u64,
}

impl MemtableChargeProbe {
    /// Returns the retained key-and-value payload bytes.
    #[must_use]
    pub const fn payload_bytes(self) -> u64 {
        self.payload_bytes
    }

    /// Returns the retained record slots.
    #[must_use]
    pub const fn record_slots(self) -> u64 {
        self.record_slots
    }
}

fn probe_charge(value: lsm_tree::MemtableCharge) -> MemtableChargeProbe {
    MemtableChargeProbe {
        payload_bytes: value.payload_bytes(),
        record_slots: value.record_slots(),
    }
}

struct MemtableResidencyProbeInner {
    residency: lsm_tree::MemtableResidency,
}

/// Content-free observation handle for one private memtable residency owner.
#[doc(hidden)]
pub struct MemtableResidencyProbe {
    inner: MemtableResidencyProbeInner,
}

impl MemtableResidencyProbe {
    /// Returns the owner's current content-free usage.
    #[must_use]
    pub fn current_charge(&self) -> MemtableChargeProbe {
        probe_charge(self.inner.residency.current_charge())
    }
}

/// Returns exact latest-installed logical memtable usage for fault tests.
#[doc(hidden)]
#[must_use]
pub fn logical_memtable_charge(database: &crate::Database) -> MemtableChargeProbe {
    probe_charge(database.supervisor.write_buffer_size.charge())
}

/// Returns exact dependency-owned physical memtable usage for fault tests.
#[doc(hidden)]
#[must_use]
pub fn physical_memtable_charge(database: &crate::Database) -> MemtableChargeProbe {
    probe_charge(database.config.memtable_residency.current_charge())
}

/// Clones the content-free physical residency owner for lifetime assertions.
#[doc(hidden)]
#[must_use]
pub fn memtable_residency(database: &crate::Database) -> MemtableResidencyProbe {
    MemtableResidencyProbe {
        inner: MemtableResidencyProbeInner {
            residency: database.config.memtable_residency.clone(),
        },
    }
}

/// Returns the next unallocated application-keyspace identity.
#[doc(hidden)]
#[must_use]
pub fn next_keyspace_identity(database: &crate::Database) -> u64 {
    database.keyspace_id_counter.get()
}

/// Returns the latest-installed logical memtable payload bytes.
#[doc(hidden)]
#[must_use]
pub fn write_buffer_payload_bytes(database: &crate::Database) -> u64 {
    database.supervisor.write_buffer_size.payload_bytes()
}

/// Returns the admitted live journal-file count.
#[doc(hidden)]
#[must_use]
pub fn journal_count(database: &crate::Database) -> usize {
    database.journal_count()
}

/// Returns the fixed shared block-cache capacity.
#[doc(hidden)]
#[must_use]
pub fn cache_capacity(database: &crate::Database) -> u64 {
    database.cache_capacity()
}

/// Returns the currently retained shared block-cache bytes.
#[doc(hidden)]
#[must_use]
pub fn cache_size(database: &crate::Database) -> u64 {
    database.cache_size()
}

/// Returns the next database sequence number.
#[doc(hidden)]
#[must_use]
pub fn next_sequence_number(database: &crate::Database) -> u64 {
    database.seqno()
}

/// Returns the latest visible database sequence number.
#[doc(hidden)]
#[must_use]
pub fn visible_sequence_number(database: &crate::Database) -> u64 {
    database.visible_seqno()
}

/// Returns the sequence captured by a snapshot.
#[doc(hidden)]
#[must_use]
pub fn snapshot_sequence_number(snapshot: &crate::Snapshot) -> u64 {
    snapshot.seqno()
}

/// Returns the number of sealed memtables retained by a keyspace.
#[doc(hidden)]
#[must_use]
pub fn sealed_memtable_count(keyspace: &crate::Keyspace) -> usize {
    keyspace.sealed_memtable_count()
}

/// Returns the number of persisted tables retained by a keyspace.
#[doc(hidden)]
#[must_use]
pub fn keyspace_table_count(keyspace: &crate::Keyspace) -> usize {
    keyspace.table_count()
}

/// Runs the real flush worker synchronously for the selected keyspace.
#[doc(hidden)]
pub fn flush_keyspace(keyspace: &crate::Keyspace) -> crate::Result<()> {
    let task = crate::flush::Task {
        keyspace: keyspace.clone(),
    };
    crate::flush::worker::run(
        &task,
        &keyspace.supervisor.write_buffer_size,
        &keyspace.supervisor.snapshot_tracker,
        &keyspace.stats,
    )
    .result
}

/// Seals the active memtable and runs the real flush worker synchronously.
#[doc(hidden)]
pub fn seal_and_flush_keyspace(keyspace: &crate::Keyspace) -> crate::Result<()> {
    use lsm_tree::AbstractTree as _;

    keyspace
        .tree
        .rotate_memtable()
        .map_err(crate::Error::from_storage_mutation)?;
    flush_keyspace(keyspace)
}
