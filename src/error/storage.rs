// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{CommitState, ErrorClass, StorageResource};

pub(super) struct StorageMapping {
    pub(super) diagnostic: StorageDiagnostic,
    pub(super) class: ErrorClass,
    pub(super) commit_state: Option<CommitState>,
    pub(super) outcome_known: bool,
}

#[derive(Debug)]
pub(super) struct StorageDiagnostic {
    summary: Box<str>,
    source: StorageSource,
    resource_denial_cause: Option<(StorageResource, u64, u64)>,
    cleanup_failed: bool,
}

#[derive(Debug)]
enum StorageSource {
    None,
    Io(std::io::Error),
    Nested(Box<StorageDiagnostic>),
}

impl StorageDiagnostic {
    fn new(
        summary: Box<str>,
        source: StorageSource,
        resource_denial_cause: Option<(StorageResource, u64, u64)>,
        cleanup_failed: bool,
    ) -> Self {
        Self {
            summary,
            source,
            resource_denial_cause,
            cleanup_failed,
        }
    }

    pub(super) fn io_error(&self) -> Option<&std::io::Error> {
        match &self.source {
            StorageSource::Io(error) => Some(error),
            StorageSource::None | StorageSource::Nested(_) => None,
        }
    }

    pub(super) fn into_io_error(self) -> std::result::Result<std::io::Error, Self> {
        let Self {
            summary,
            source,
            resource_denial_cause,
            cleanup_failed,
        } = self;

        match source {
            StorageSource::Io(error) => Ok(error),
            source => Err(Self {
                summary,
                source,
                resource_denial_cause,
                cleanup_failed,
            }),
        }
    }

    pub(super) const fn resource_denial_cause(&self) -> Option<(StorageResource, u64, u64)> {
        self.resource_denial_cause
    }

    pub(super) const fn is_cleanup_failed(&self) -> bool {
        self.cleanup_failed
    }
}

impl std::fmt::Display for StorageDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LsmTreeDiagnostic({})", self.summary)
    }
}

impl std::error::Error for StorageDiagnostic {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.source {
            StorageSource::None => None,
            StorageSource::Io(error) => Some(error),
            StorageSource::Nested(error) => Some(error.as_ref()),
        }
    }
}

fn mapping(
    summary: Box<str>,
    source: StorageSource,
    resource_denial_cause: Option<(StorageResource, u64, u64)>,
    cleanup_failed: bool,
    class: ErrorClass,
    commit_state: Option<CommitState>,
) -> StorageMapping {
    StorageMapping {
        diagnostic: StorageDiagnostic::new(summary, source, resource_denial_cause, cleanup_failed),
        class,
        commit_state,
        outcome_known: true,
    }
}

fn nested_mapping(
    summary: Box<str>,
    primary: Box<lsm_tree::Error>,
    cleanup_failed: bool,
    class: ErrorClass,
    commit_state: CommitState,
) -> StorageMapping {
    let primary = consume(*primary).diagnostic;
    let resource_denial_cause = primary.resource_denial_cause();
    mapping(
        summary,
        StorageSource::Nested(Box::new(primary)),
        resource_denial_cause,
        cleanup_failed,
        class,
        Some(commit_state),
    )
}

pub(super) fn consume(error: lsm_tree::Error) -> StorageMapping {
    use lsm_tree::Error as StorageError;

    let summary = format!("{error:?}").into_boxed_str();

    match error {
        StorageError::Io(error) => {
            let kind = error.kind();
            mapping(
                summary,
                StorageSource::Io(error),
                None,
                false,
                ErrorClass::Io(kind),
                None,
            )
        }
        StorageError::Decompress(_) => no_source(summary, ErrorClass::Corruption, None),
        StorageError::ReadLimitExceeded {
            resource,
            requested,
            limit,
        } => policy_denial(summary, map_read_resource(resource), requested, limit),
        StorageError::MemtableLimitExceeded {
            resource,
            requested,
            limit,
        } => policy_denial(summary, map_memtable_resource(resource), requested, limit),
        StorageError::ForeignMemtableResidency => {
            no_source(summary, ErrorClass::KeyspaceIdentity, None)
        }
        StorageError::InvalidOutputConfiguration(_) => {
            no_source(summary, ErrorClass::Configuration, None)
        }
        StorageError::InvalidUserKeyLength { .. }
        | StorageError::InvalidUserValueLength { .. }
        | StorageError::CompactionCancelled
        | StorageError::CursorTerminatedAfterError
        | StorageError::IngestionTerminatedAfterError
        | StorageError::IngestionMemtablesNotEmpty
        | StorageError::Unrecoverable => no_source(summary, ErrorClass::Other, None),
        StorageError::CleanupFailed { primary, .. } => nested_mapping(
            summary,
            primary,
            true,
            ErrorClass::Integrity,
            CommitState::NotCommitted,
        ),
        StorageError::ManifestDurabilityAfterCommit(error) => mapping(
            summary,
            StorageSource::Io(error),
            None,
            false,
            ErrorClass::Durability,
            Some(CommitState::Committed),
        ),
        StorageError::ManifestMaintenanceAfterCommit { error } => nested_mapping(
            summary,
            error,
            false,
            ErrorClass::Durability,
            CommitState::Committed,
        ),
        StorageError::PreparedOpenCommitted { primary, .. } => nested_mapping(
            summary,
            primary,
            false,
            ErrorClass::Durability,
            CommitState::Committed,
        ),
        StorageError::FlushDurabilityAfterCommit { error, .. }
        | StorageError::ClearDurabilityAfterCommit { error, .. } => mapping(
            summary,
            StorageSource::Io(error),
            None,
            false,
            ErrorClass::Durability,
            Some(CommitState::Committed),
        ),
        StorageError::FlushMaintenanceAfterCommit { error, .. }
        | StorageError::ClearMaintenanceAfterCommit { error, .. } => nested_mapping(
            summary,
            error,
            false,
            ErrorClass::Durability,
            CommitState::Committed,
        ),
        StorageError::IngestionAbortedAfterPreparatoryFlushCommit { primary, .. }
        | StorageError::IngestionAbortedAfterPreparatoryFlush { primary, .. } => nested_mapping(
            summary,
            primary,
            false,
            ErrorClass::Durability,
            CommitState::NotCommitted,
        ),
        StorageError::IngestionDurabilityAfterCommit { primary, .. } => nested_mapping(
            summary,
            primary,
            false,
            ErrorClass::Durability,
            CommitState::Committed,
        ),
        StorageError::InvalidVersion(_)
        | StorageError::InvalidTag(_)
        | StorageError::InvalidTrailer
        | StorageError::InvalidHeader(_)
        | StorageError::InvalidBlockLength(_)
        | StorageError::Utf8(_) => no_source(summary, ErrorClass::Corruption, None),
        StorageError::ChecksumMismatch { .. } => no_source(summary, ErrorClass::Integrity, None),
        _ => unknown_mapping(summary),
    }
}

fn unknown_mapping(summary: Box<str>) -> StorageMapping {
    let mut mapping = no_source(summary, ErrorClass::Other, None);
    mapping.outcome_known = false;
    mapping
}

#[cfg(feature = "test-faults")]
pub(super) fn unknown_mapping_fixture() -> StorageMapping {
    unknown_mapping("UnknownDependencyOutcome".into())
}

fn no_source(
    summary: Box<str>,
    class: ErrorClass,
    commit_state: Option<CommitState>,
) -> StorageMapping {
    mapping(
        summary,
        StorageSource::None,
        None,
        false,
        class,
        commit_state,
    )
}

fn policy_denial(
    summary: Box<str>,
    resource: StorageResource,
    requested: u64,
    limit: u64,
) -> StorageMapping {
    mapping(
        summary,
        StorageSource::None,
        Some((resource, requested, limit)),
        false,
        ErrorClass::PolicyDenied {
            resource,
            requested,
            limit,
        },
        None,
    )
}

fn map_read_resource(resource: lsm_tree::ReadResource) -> StorageResource {
    match resource {
        lsm_tree::ReadResource::EncodedBlockBytes => StorageResource::EncodedBlockBytes,
        lsm_tree::ReadResource::DecodedBlockBytes => StorageResource::DecodedBlockBytes,
        lsm_tree::ReadResource::EncodedBlobValueBytes => {
            StorageResource::EncodedSeparatedValueBytes
        }
        lsm_tree::ReadResource::DecodedBlobValueBytes => {
            StorageResource::DecodedSeparatedValueBytes
        }
        lsm_tree::ReadResource::MergeSources => StorageResource::MergeSources,
        lsm_tree::ReadResource::TableRecords => StorageResource::TableRecords,
        lsm_tree::ReadResource::BlobFileRecords => StorageResource::BlobFileRecords,
        lsm_tree::ReadResource::FragmentationRecords => StorageResource::FragmentationRecords,
        lsm_tree::ReadResource::VersionHistorySlots => StorageResource::VersionHistorySlots,
        _ => StorageResource::Other,
    }
}

fn map_memtable_resource(resource: lsm_tree::MemtableResource) -> StorageResource {
    match resource {
        lsm_tree::MemtableResource::PayloadBytes => StorageResource::MemtablePayloadBytes,
        lsm_tree::MemtableResource::RecordSlots => StorageResource::MemtableRecords,
        _ => StorageResource::Other,
    }
}
