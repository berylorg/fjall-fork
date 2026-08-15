// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    journal::error::RecoveryError as JournalRecoveryError, version::FormatVersion, CompressionType,
};
use std::sync::Arc;

mod diagnostic;
mod recovery;
mod storage;

use diagnostic::Diagnostic;

/// Identifies a caller-selected bounded-storage resource.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StorageResource {
    /// Encoded bytes retained by one finite range endpoint.
    EncodedRangeEndpointBytes,

    /// Live application keyspaces, excluding the fixed metadata keyspace.
    ApplicationKeyspaces,

    /// Encoded bytes in one application-keyspace name.
    KeyspaceNameBytes,

    /// Active and sealed journal files.
    JournalFiles,

    /// Records retained or written by one atomic journal batch.
    AtomicBatchRecords,

    /// Aggregate encoded key bytes retained by one atomic journal batch.
    AtomicBatchEncodedKeyBytes,

    /// Aggregate encoded value bytes retained by one atomic journal batch.
    AtomicBatchEncodedValueBytes,

    /// Bytes in one encoded journal item record.
    EncodedJournalRecordBytes,

    /// Decoded user-key and value bytes in one journal item record.
    DecodedJournalRecordBytes,

    /// Encoded block payload bytes read from storage.
    EncodedBlockBytes,

    /// Decoded block payload bytes materialized for readers or the block cache.
    DecodedBlockBytes,

    /// Encoded separated-value payload bytes read from storage.
    EncodedSeparatedValueBytes,

    /// Decoded separated-value payload bytes materialized for a reader.
    DecodedSeparatedValueBytes,

    /// Stored topology or admitted LSM range and maintenance merge sources.
    MergeSources,

    /// Table records retained by one tree version.
    TableRecords,

    /// Blob-file records retained by one tree version.
    BlobFileRecords,

    /// Fragmentation records retained by one tree version.
    FragmentationRecords,

    /// Simultaneously retained tree versions.
    VersionHistorySlots,

    /// Bytes available to the database-wide shared block cache.
    SharedBlockCacheBytes,

    /// Complete normalized payload bytes physically retained by memtable records.
    MemtablePayloadBytes,

    /// Physical memtable records, including deferred nodes.
    MemtableRecords,

    /// A dependency resource introduced after this Fjall boundary was compiled.
    Other,
}

/// Stable consumer classification for an [`Error`].
///
/// The classification describes the outer Fjall operation outcome. It deliberately does not
/// flatten a nested policy denial, I/O error, or corruption cause out of a compound failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ErrorClass {
    /// A checked configuration value or relationship is invalid.
    Configuration,

    /// The operation directly exceeded one configured storage-policy ceiling.
    PolicyDenied {
        /// Resource whose ceiling was exceeded.
        resource: StorageResource,

        /// Amount requested by the operation or admitted persisted state.
        requested: u64,

        /// Configured maximum amount.
        limit: u64,
    },

    /// Persisted structure or encoding is malformed.
    Corruption,

    /// A direct filesystem or device operation failed with this exact kind.
    Io(std::io::ErrorKind),

    /// Checksums, cleanup, or compound recovery integrity failed.
    Integrity,

    /// An earlier mutation failure made further writes unsafe.
    Poisoned,

    /// Autonomous maintenance reached a terminal failure.
    MaintenanceTerminal,

    /// A keyspace or memtable belongs to the wrong identity or is no longer live.
    KeyspaceIdentity,

    /// Publication committed, partially published, or otherwise returned a durability outcome.
    Durability,

    /// A conservative lifecycle, input, lock, or terminal outcome has no narrower stable class.
    Other,
}

/// Describes whether the mutation represented by an [`Error`] committed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CommitState {
    /// The requested mutation did not commit.
    NotCommitted,

    /// The requested mutation committed, even though a later durability or follow-up step failed.
    Committed,

    /// Fjall cannot safely determine whether the mutation committed.
    Indeterminate,
}

pub use recovery::{RecoveryCommitProgress, RecoveryCommitStage};

/// Opaque error returned by Fjall operations.
///
/// Consumers should branch on [`Self::class`] and, for mutation-bearing operations,
/// [`Self::commit_state`]. The private diagnostic retains the original causal detail for logging
/// and standard error-source traversal without making Fjall's dependency error types public.
#[derive(Debug)]
pub struct Error {
    class: ErrorClass,
    commit_state: Option<CommitState>,
    diagnostic: Diagnostic,
}

impl Error {
    fn new(diagnostic: Diagnostic, class: ErrorClass, commit_state: Option<CommitState>) -> Self {
        Self {
            class,
            commit_state,
            diagnostic,
        }
    }

    /// Returns the stable class of this outer Fjall outcome.
    #[must_use]
    pub const fn class(&self) -> ErrorClass {
        self.class
    }

    /// Returns the commit state of the mutation represented by this error.
    ///
    /// Public mutation-bearing operations return `Some`. Read-only and configuration failures,
    /// which do not represent an attempted mutation, return `None`.
    #[must_use]
    pub const fn commit_state(&self) -> Option<CommitState> {
        self.commit_state
    }

    /// Returns the exact recovery-commit stage for a direct recovery commit failure.
    #[must_use]
    pub fn recovery_stage(&self) -> Option<RecoveryCommitStage> {
        match &self.diagnostic {
            Diagnostic::RecoveryCommitFailed { stage, .. } => Some(*stage),
            _ => None,
        }
    }

    /// Returns progress completed before a direct recovery commit failure.
    #[must_use]
    pub fn recovery_progress(&self) -> Option<RecoveryCommitProgress> {
        match &self.diagnostic {
            Diagnostic::RecoveryCommitFailed { progress, .. } => Some(*progress),
            _ => None,
        }
    }

    pub(crate) fn invalid_storage_policy(reason: &'static str) -> Self {
        Self::new(
            Diagnostic::InvalidStoragePolicy { reason },
            ErrorClass::Configuration,
            None,
        )
    }

    pub(crate) fn invalid_journal_append_footprint(reason: &'static str) -> Self {
        Self::new(
            Diagnostic::InvalidJournalAppendFootprint { reason },
            ErrorClass::Configuration,
            None,
        )
    }

    pub(crate) fn invalid_range(reason: &'static str) -> Self {
        Self::new(Diagnostic::InvalidRange { reason }, ErrorClass::Other, None)
    }

    pub(crate) fn cursor_terminated() -> Self {
        Self::new(Diagnostic::CursorTerminated, ErrorClass::Other, None)
    }

    pub(crate) fn database_path_not_absolute() -> Self {
        Self::new(
            Diagnostic::DatabasePathNotAbsolute,
            ErrorClass::Configuration,
            None,
        )
    }

    pub(crate) fn database_already_exists() -> Self {
        Self::new(Diagnostic::DatabaseAlreadyExists, ErrorClass::Other, None)
    }

    pub(crate) fn database_missing() -> Self {
        Self::new(Diagnostic::DatabaseMissing, ErrorClass::Other, None)
    }

    pub(crate) fn policy_denied(resource: StorageResource, requested: u64, limit: u64) -> Self {
        Self::new(
            Diagnostic::PolicyDenied {
                resource,
                requested,
                limit,
            },
            ErrorClass::PolicyDenied {
                resource,
                requested,
                limit,
            },
            None,
        )
    }

    pub(crate) fn batch_allocation(error: std::collections::TryReserveError) -> Self {
        Self::new(Diagnostic::BatchAllocation(error), ErrorClass::Other, None)
    }

    pub(crate) fn from_storage_read(error: lsm_tree::Error) -> Self {
        Self::from_storage_mapping(storage::consume(error))
    }

    fn from_storage_mapping(mapping: storage::StorageMapping) -> Self {
        let storage::StorageMapping {
            diagnostic,
            class,
            commit_state,
            ..
        } = mapping;
        Self::new(Diagnostic::Storage(diagnostic), class, commit_state)
    }

    pub(crate) fn from_storage_mutation(error: lsm_tree::Error) -> Self {
        Self::from_storage_mutation_mapping(storage::consume(error))
    }

    fn from_storage_mutation_mapping(mapping: storage::StorageMapping) -> Self {
        let default = if mapping.outcome_known {
            CommitState::NotCommitted
        } else {
            CommitState::Indeterminate
        };
        Self::from_storage_mapping(mapping).with_default_commit_state(default)
    }

    pub(crate) fn from_storage_with_commit_state(
        error: lsm_tree::Error,
        commit_state: CommitState,
    ) -> Self {
        Self::from_storage_read(error).with_commit_state(commit_state)
    }

    pub(crate) fn io(error: std::io::Error) -> Self {
        let kind = error.kind();
        Self::new(Diagnostic::Io(error), ErrorClass::Io(kind), None)
    }

    pub(crate) fn with_default_commit_state(mut self, commit_state: CommitState) -> Self {
        if self.commit_state.is_none() {
            self.commit_state = Some(commit_state);
        }
        self
    }

    pub(crate) fn with_commit_state(mut self, commit_state: CommitState) -> Self {
        if self.commit_state != Some(CommitState::Committed) {
            self.commit_state = Some(commit_state);
        }
        self
    }

    pub(crate) fn with_operation_commit_state(mut self, commit_state: CommitState) -> Self {
        self.commit_state = Some(commit_state);
        self
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn unknown_storage_mapping_fixture(mutation: bool) -> Self {
        let mapping = storage::unknown_mapping_fixture();
        if mutation {
            Self::from_storage_mutation_mapping(mapping)
        } else {
            Self::from_storage_mapping(mapping)
        }
    }
}

impl Error {
    pub(crate) fn recovery_commit_failed(
        stage: RecoveryCommitStage,
        progress: RecoveryCommitProgress,
        primary: Self,
    ) -> Self {
        Self::new(
            Diagnostic::RecoveryCommitFailed {
                stage,
                progress,
                primary: Box::new(primary),
            },
            ErrorClass::Integrity,
            Some(CommitState::Indeterminate),
        )
    }

    pub(crate) fn recovery_commit_followup_failed(primary: Self, followup: Self) -> Self {
        Self::new(
            Diagnostic::RecoveryCommitFollowupFailed {
                primary: Box::new(primary),
                followup: Box::new(followup),
            },
            ErrorClass::Integrity,
            Some(CommitState::Indeterminate),
        )
    }

    pub(crate) fn cleanup_failed(primary: Self, cleanup: std::io::Error) -> Self {
        Self::new(
            Diagnostic::CleanupFailed {
                primary: Box::new(primary),
                cleanup,
            },
            ErrorClass::Integrity,
            Some(CommitState::NotCommitted),
        )
    }

    pub(crate) fn batch_publication_failed(primary: Self) -> Self {
        Self::new(
            Diagnostic::BatchPublicationFailed(Box::new(primary)),
            ErrorClass::Durability,
            Some(CommitState::Committed),
        )
    }

    pub(crate) fn background_maintenance(primary: Arc<Self>) -> Self {
        let commit_state = Some(primary.commit_state().unwrap_or(CommitState::Indeterminate));
        Self::new(
            Diagnostic::BackgroundMaintenance(primary),
            ErrorClass::MaintenanceTerminal,
            commit_state,
        )
    }

    pub(crate) fn maintenance_followup_failed(primary: Self, followup: Self) -> Self {
        let commit_state = Some(primary.commit_state().unwrap_or(CommitState::Indeterminate));
        Self::new(
            Diagnostic::MaintenanceFollowupFailed {
                primary: Box::new(primary),
                followup: Box::new(followup),
            },
            ErrorClass::MaintenanceTerminal,
            commit_state,
        )
    }

    pub(crate) fn catalog_maintenance_after_commit(
        publication: Option<Arc<Self>>,
        maintenance: Arc<Self>,
    ) -> Self {
        Self::new(
            Diagnostic::CatalogMaintenanceAfterCommit {
                publication,
                maintenance,
            },
            ErrorClass::MaintenanceTerminal,
            Some(CommitState::Committed),
        )
    }

    pub(crate) fn maintenance_channel_closed() -> Self {
        Self::maintenance_terminal(Diagnostic::MaintenanceChannelClosed)
    }

    pub(crate) fn maintenance_shutdown() -> Self {
        Self::maintenance_terminal(Diagnostic::MaintenanceShutdown)
    }

    pub(crate) fn maintenance_worker_panicked() -> Self {
        Self::maintenance_terminal(Diagnostic::MaintenanceWorkerPanicked)
    }

    pub(crate) fn maintenance_generation_exhausted() -> Self {
        Self::maintenance_terminal(Diagnostic::MaintenanceGenerationExhausted)
    }

    fn maintenance_terminal(diagnostic: Diagnostic) -> Self {
        Self::new(
            diagnostic,
            ErrorClass::MaintenanceTerminal,
            Some(CommitState::Indeterminate),
        )
    }
}

impl Error {
    pub(crate) fn journal_recovery(error: JournalRecoveryError) -> Self {
        let class = match error {
            JournalRecoveryError::ChecksumMismatch => ErrorClass::Integrity,
            JournalRecoveryError::InsufficientLength
            | JournalRecoveryError::TooManyItems
            | JournalRecoveryError::InvalidFileName => ErrorClass::Corruption,
        };
        Self::new(Diagnostic::JournalRecovery(error), class, None)
    }

    pub(crate) fn invalid_version(version: Option<FormatVersion>) -> Self {
        Self::new(
            Diagnostic::InvalidVersion(version),
            ErrorClass::Corruption,
            None,
        )
    }

    pub(crate) fn decompress(compression: CompressionType) -> Self {
        Self::new(
            Diagnostic::Decompress(compression),
            ErrorClass::Corruption,
            None,
        )
    }

    pub(crate) fn invalid_trailer() -> Self {
        Self::new(Diagnostic::InvalidTrailer, ErrorClass::Corruption, None)
    }

    pub(crate) fn invalid_tag(name: &'static str, tag: u8) -> Self {
        Self::new(
            Diagnostic::InvalidTag((name, tag)),
            ErrorClass::Corruption,
            None,
        )
    }

    pub(crate) fn poisoned() -> Self {
        Self::new(
            Diagnostic::Poisoned,
            ErrorClass::Poisoned,
            Some(CommitState::Indeterminate),
        )
    }

    pub(crate) fn foreign_keyspace() -> Self {
        Self::new(
            Diagnostic::ForeignKeyspace,
            ErrorClass::KeyspaceIdentity,
            None,
        )
    }

    pub(crate) fn invalid_keyspace_name() -> Self {
        Self::new(Diagnostic::InvalidKeyspaceName, ErrorClass::Other, None)
    }

    pub(crate) fn keyspace_already_exists() -> Self {
        Self::new(Diagnostic::KeyspaceAlreadyExists, ErrorClass::Other, None)
    }

    pub(crate) fn keyspace_missing() -> Self {
        Self::new(Diagnostic::KeyspaceMissing, ErrorClass::Other, None)
    }

    pub(crate) fn locked() -> Self {
        Self::new(Diagnostic::Locked, ErrorClass::Other, None)
    }

    pub(crate) fn unrecoverable() -> Self {
        Self::new(Diagnostic::Unrecoverable, ErrorClass::Other, None)
    }
}

impl Error {
    pub(crate) fn direct_resource_denial(&self) -> Option<(StorageResource, u64, u64)> {
        match self.class {
            ErrorClass::PolicyDenied {
                resource,
                requested,
                limit,
            } => Some((resource, requested, limit)),
            _ => None,
        }
    }

    pub(crate) fn resource_denial_cause(&self) -> Option<(StorageResource, u64, u64)> {
        self.direct_resource_denial()
            .or_else(|| match &self.diagnostic {
                Diagnostic::Storage(error) => error.resource_denial_cause(),
                Diagnostic::RecoveryCommitFailed { primary, .. }
                | Diagnostic::CleanupFailed { primary, .. }
                | Diagnostic::BatchPublicationFailed(primary) => primary.resource_denial_cause(),
                Diagnostic::RecoveryCommitFollowupFailed { primary, followup }
                | Diagnostic::MaintenanceFollowupFailed { primary, followup } => primary
                    .resource_denial_cause()
                    .or_else(|| followup.resource_denial_cause()),
                Diagnostic::BackgroundMaintenance(primary) => primary.resource_denial_cause(),
                Diagnostic::CatalogMaintenanceAfterCommit {
                    publication,
                    maintenance,
                } => publication
                    .as_deref()
                    .and_then(Self::resource_denial_cause)
                    .or_else(|| maintenance.resource_denial_cause()),
                _ => None,
            })
    }

    pub(crate) fn io_error(&self) -> Option<&std::io::Error> {
        if !matches!(self.class, ErrorClass::Io(_)) {
            return None;
        }

        match &self.diagnostic {
            Diagnostic::Io(error) => Some(error),
            Diagnostic::Storage(error) => error.io_error(),
            _ => None,
        }
    }

    pub(crate) fn into_io_error(self) -> std::result::Result<std::io::Error, Self> {
        if !matches!(self.class, ErrorClass::Io(_)) {
            return Err(self);
        }

        let Self {
            class,
            commit_state,
            diagnostic,
        } = self;

        match diagnostic {
            Diagnostic::Io(error) => Ok(error),
            Diagnostic::Storage(error) => match error.into_io_error() {
                Ok(error) => Ok(error),
                Err(error) => Err(Self {
                    class,
                    commit_state,
                    diagnostic: Diagnostic::Storage(error),
                }),
            },
            diagnostic => Err(Self {
                class,
                commit_state,
                diagnostic,
            }),
        }
    }

    pub(crate) fn is_io_kind(&self, kind: std::io::ErrorKind) -> bool {
        matches!(self.class, ErrorClass::Io(error_kind) if error_kind == kind)
    }

    pub(crate) fn is_cleanup_failed(&self) -> bool {
        match &self.diagnostic {
            Diagnostic::CleanupFailed { .. } => true,
            Diagnostic::Storage(error) => error.is_cleanup_failed(),
            _ => false,
        }
    }

    pub(crate) fn is_foreign_keyspace(&self) -> bool {
        matches!(&self.diagnostic, Diagnostic::ForeignKeyspace)
    }

    pub(crate) fn is_keyspace_identity(&self) -> bool {
        self.class == ErrorClass::KeyspaceIdentity
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.class == ErrorClass::Poisoned
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FjallError: {self:?}")
    }
}

impl From<std::io::Error> for Error {
    fn from(inner: std::io::Error) -> Self {
        Self::io(inner)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.diagnostic.source()
    }
}

/// Result helper type
pub type Result<T> = std::result::Result<T, Error>;
