// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Internal exhaustive fixtures for the stable error-classification contract.

use crate::{CommitState, Error, RecoveryCommitProgress, RecoveryCommitStage, StorageResource};
use lsm_tree::{Checksum, MemtableCharge};
use std::sync::Arc;

fn io(kind: std::io::ErrorKind) -> std::io::Error {
    std::io::Error::from(kind)
}

fn storage_io() -> Box<lsm_tree::Error> {
    Box::new(lsm_tree::Error::Io(io(
        std::io::ErrorKind::PermissionDenied,
    )))
}

#[allow(invalid_from_utf8)]
fn utf8_error() -> std::str::Utf8Error {
    match std::str::from_utf8(&[0xFF]) {
        Ok(_) => unreachable!("the fixture must be invalid UTF-8"),
        Err(error) => error,
    }
}

/// Returns one converted fixture for every dependency error outcome known to this Fjall build.
#[must_use]
pub fn dependency_error_cases() -> Vec<(&'static str, Error)> {
    use lsm_tree::Error as StorageError;

    let zero = MemtableCharge::zero();
    let cases = vec![
        (
            "io",
            StorageError::Io(io(std::io::ErrorKind::PermissionDenied)),
        ),
        (
            "decompress",
            StorageError::Decompress(lsm_tree::CompressionType::None),
        ),
        (
            "read_limit",
            StorageError::ReadLimitExceeded {
                resource: lsm_tree::ReadResource::EncodedBlockBytes,
                requested: 5,
                limit: 4,
            },
        ),
        (
            "memtable_limit",
            StorageError::MemtableLimitExceeded {
                resource: lsm_tree::MemtableResource::PayloadBytes,
                requested: 7,
                limit: 6,
            },
        ),
        ("foreign_memtable", StorageError::ForeignMemtableResidency),
        (
            "invalid_key_length",
            StorageError::InvalidUserKeyLength { requested: 0 },
        ),
        (
            "invalid_value_length",
            StorageError::InvalidUserValueLength {
                requested: u64::MAX,
            },
        ),
        ("compaction_cancelled", StorageError::CompactionCancelled),
        (
            "cursor_terminated",
            StorageError::CursorTerminatedAfterError,
        ),
        (
            "ingestion_terminated",
            StorageError::IngestionTerminatedAfterError,
        ),
        (
            "cleanup",
            StorageError::CleanupFailed {
                primary: storage_io(),
                cleanup: io(std::io::ErrorKind::WriteZero),
                additional_failures: 1,
            },
        ),
        (
            "manifest_durability",
            StorageError::ManifestDurabilityAfterCommit(io(std::io::ErrorKind::WriteZero)),
        ),
        (
            "manifest_maintenance",
            StorageError::ManifestMaintenanceAfterCommit {
                error: storage_io(),
            },
        ),
        (
            "prepared_open_committed",
            StorageError::PreparedOpenCommitted {
                primary: storage_io(),
                discarded_charge: zero,
            },
        ),
        (
            "flush_durability",
            StorageError::FlushDurabilityAfterCommit {
                error: io(std::io::ErrorKind::WriteZero),
                flushed_charge: zero,
            },
        ),
        (
            "flush_maintenance",
            StorageError::FlushMaintenanceAfterCommit {
                error: storage_io(),
                flushed_charge: zero,
            },
        ),
        (
            "clear_durability",
            StorageError::ClearDurabilityAfterCommit {
                error: io(std::io::ErrorKind::WriteZero),
                discarded_charge: zero,
            },
        ),
        (
            "clear_maintenance",
            StorageError::ClearMaintenanceAfterCommit {
                error: storage_io(),
                discarded_charge: zero,
            },
        ),
        (
            "ingestion_aborted_after_flush_commit",
            StorageError::IngestionAbortedAfterPreparatoryFlushCommit {
                primary: storage_io(),
                flushed_charge: zero,
            },
        ),
        (
            "ingestion_aborted_after_flush",
            StorageError::IngestionAbortedAfterPreparatoryFlush {
                primary: storage_io(),
                flushed_charge: zero,
            },
        ),
        (
            "ingestion_durability",
            StorageError::IngestionDurabilityAfterCommit {
                primary: storage_io(),
                preparatory_flushed_charge: zero,
            },
        ),
        (
            "ingestion_memtables_not_empty",
            StorageError::IngestionMemtablesNotEmpty,
        ),
        ("invalid_version", StorageError::InvalidVersion(9)),
        ("unrecoverable", StorageError::Unrecoverable),
        (
            "checksum",
            StorageError::ChecksumMismatch {
                got: Checksum::from_raw(1),
                expected: Checksum::from_raw(2),
            },
        ),
        ("invalid_tag", StorageError::InvalidTag(("fixture", 9))),
        ("invalid_trailer", StorageError::InvalidTrailer),
        (
            "invalid_header",
            StorageError::InvalidHeader("fixture header"),
        ),
        (
            "invalid_block_length",
            StorageError::InvalidBlockLength("fixture length"),
        ),
        ("utf8", StorageError::Utf8(utf8_error())),
    ];

    cases
        .into_iter()
        .map(|(name, error)| (name, Error::from_storage_read(error)))
        .collect()
}

/// Returns simulated future dependency outcomes through read and mutation boundaries.
#[must_use]
pub fn unknown_dependency_outcomes() -> (Error, Error) {
    (
        Error::unknown_storage_mapping_fixture(false),
        Error::unknown_storage_mapping_fixture(true),
    )
}

/// Returns every dependency policy resource with its expected Fjall-owned resource.
#[must_use]
pub fn dependency_resource_cases() -> Vec<(&'static str, StorageResource, Error)> {
    use lsm_tree::{Error as StorageError, MemtableResource, ReadResource};

    let read_cases = [
        (
            "encoded_block_bytes",
            ReadResource::EncodedBlockBytes,
            StorageResource::EncodedBlockBytes,
        ),
        (
            "decoded_block_bytes",
            ReadResource::DecodedBlockBytes,
            StorageResource::DecodedBlockBytes,
        ),
        (
            "encoded_blob_value_bytes",
            ReadResource::EncodedBlobValueBytes,
            StorageResource::EncodedSeparatedValueBytes,
        ),
        (
            "decoded_blob_value_bytes",
            ReadResource::DecodedBlobValueBytes,
            StorageResource::DecodedSeparatedValueBytes,
        ),
        (
            "merge_sources",
            ReadResource::MergeSources,
            StorageResource::MergeSources,
        ),
        (
            "table_records",
            ReadResource::TableRecords,
            StorageResource::TableRecords,
        ),
        (
            "blob_file_records",
            ReadResource::BlobFileRecords,
            StorageResource::BlobFileRecords,
        ),
        (
            "fragmentation_records",
            ReadResource::FragmentationRecords,
            StorageResource::FragmentationRecords,
        ),
        (
            "version_history_slots",
            ReadResource::VersionHistorySlots,
            StorageResource::VersionHistorySlots,
        ),
    ];
    let mut cases = read_cases
        .into_iter()
        .map(|(name, dependency, expected)| {
            (
                name,
                expected,
                Error::from_storage_read(StorageError::ReadLimitExceeded {
                    resource: dependency,
                    requested: 9,
                    limit: 8,
                }),
            )
        })
        .collect::<Vec<_>>();

    cases.extend([
        (
            "memtable_payload_bytes",
            StorageResource::MemtablePayloadBytes,
            Error::from_storage_read(StorageError::MemtableLimitExceeded {
                resource: MemtableResource::PayloadBytes,
                requested: 9,
                limit: 8,
            }),
        ),
        (
            "memtable_record_slots",
            StorageResource::MemtableRecords,
            Error::from_storage_read(StorageError::MemtableLimitExceeded {
                resource: MemtableResource::RecordSlots,
                requested: 9,
                limit: 8,
            }),
        ),
    ]);
    cases
}

/// Returns fixtures covering every Fjall-owned outer diagnostic category and wrapper.
#[must_use]
pub fn outer_error_cases() -> Vec<(&'static str, Error)> {
    let policy = || Error::policy_denied(StorageResource::EncodedJournalRecordBytes, 5, 4);
    let direct_io = || Error::io(io(std::io::ErrorKind::PermissionDenied));
    let progress = RecoveryCommitProgress::default();

    vec![
        (
            "invalid_storage_policy",
            Error::invalid_storage_policy("fixture"),
        ),
        (
            "database_path_not_absolute",
            Error::database_path_not_absolute(),
        ),
        ("database_already_exists", Error::database_already_exists()),
        ("database_missing", Error::database_missing()),
        ("policy_denied", policy()),
        ("io", direct_io()),
        (
            "recovery_commit",
            Error::recovery_commit_failed(
                RecoveryCommitStage::DatabaseDirectoryReconciliation,
                progress,
                policy(),
            ),
        ),
        (
            "recovery_followup",
            Error::recovery_commit_followup_failed(policy(), direct_io()),
        ),
        (
            "cleanup",
            Error::cleanup_failed(policy(), io(std::io::ErrorKind::WriteZero)),
        ),
        (
            "background_maintenance",
            Error::background_maintenance(Arc::new(policy())),
        ),
        (
            "maintenance_followup",
            Error::maintenance_followup_failed(policy(), direct_io()),
        ),
        (
            "catalog_maintenance",
            Error::catalog_maintenance_after_commit(None, Arc::new(direct_io())),
        ),
        (
            "maintenance_channel_closed",
            Error::maintenance_channel_closed(),
        ),
        ("maintenance_shutdown", Error::maintenance_shutdown()),
        (
            "maintenance_worker_panicked",
            Error::maintenance_worker_panicked(),
        ),
        (
            "maintenance_generation_exhausted",
            Error::maintenance_generation_exhausted(),
        ),
        (
            "journal_corruption",
            Error::journal_recovery(crate::JournalRecoveryError::InsufficientLength),
        ),
        (
            "journal_checksum",
            Error::journal_recovery(crate::JournalRecoveryError::ChecksumMismatch),
        ),
        (
            "invalid_version",
            Error::invalid_version(Some(crate::version::FormatVersion::V2)),
        ),
        (
            "decompress",
            Error::decompress(crate::CompressionType::None),
        ),
        ("invalid_trailer", Error::invalid_trailer()),
        ("invalid_tag", Error::invalid_tag("fixture", 9)),
        ("poisoned", Error::poisoned()),
        ("foreign_keyspace", Error::foreign_keyspace()),
        ("invalid_keyspace_name", Error::invalid_keyspace_name()),
        ("keyspace_already_exists", Error::keyspace_already_exists()),
        ("keyspace_missing", Error::keyspace_missing()),
        ("locked", Error::locked()),
        ("unrecoverable", Error::unrecoverable()),
    ]
}

/// Applies an explicit commit state to a direct fixture for boundary-context tests.
#[must_use]
pub fn with_commit_state(error: Error, state: CommitState) -> Error {
    error.with_commit_state(state)
}
