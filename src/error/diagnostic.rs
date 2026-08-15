// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    storage::StorageDiagnostic, Error, RecoveryCommitProgress, RecoveryCommitStage, StorageResource,
};
use crate::{
    journal::error::RecoveryError as JournalRecoveryError, version::FormatVersion, CompressionType,
};
use std::sync::Arc;

#[derive(Debug)]
pub(super) enum Diagnostic {
    InvalidStoragePolicy {
        reason: &'static str,
    },
    InvalidJournalAppendFootprint {
        reason: &'static str,
    },
    InvalidRange {
        reason: &'static str,
    },
    CursorTerminated,
    DatabasePathNotAbsolute,
    DatabaseAlreadyExists,
    DatabaseMissing,
    PolicyDenied {
        resource: StorageResource,
        requested: u64,
        limit: u64,
    },
    BatchAllocation(std::collections::TryReserveError),
    Storage(StorageDiagnostic),
    Io(std::io::Error),
    RecoveryCommitFailed {
        stage: RecoveryCommitStage,
        progress: RecoveryCommitProgress,
        primary: Box<Error>,
    },
    RecoveryCommitFollowupFailed {
        primary: Box<Error>,
        followup: Box<Error>,
    },
    CleanupFailed {
        primary: Box<Error>,
        cleanup: std::io::Error,
    },
    BatchPublicationFailed(Box<Error>),
    BackgroundMaintenance(Arc<Error>),
    MaintenanceFollowupFailed {
        primary: Box<Error>,
        followup: Box<Error>,
    },
    CatalogMaintenanceAfterCommit {
        publication: Option<Arc<Error>>,
        maintenance: Arc<Error>,
    },
    MaintenanceChannelClosed,
    MaintenanceShutdown,
    MaintenanceWorkerPanicked,
    MaintenanceGenerationExhausted,
    JournalRecovery(JournalRecoveryError),
    InvalidVersion(Option<FormatVersion>),
    Decompress(CompressionType),
    InvalidTrailer,
    InvalidTag((&'static str, u8)),
    Poisoned,
    ForeignKeyspace,
    InvalidKeyspaceName,
    KeyspaceAlreadyExists,
    KeyspaceMissing,
    Locked,
    Unrecoverable,
}

impl Diagnostic {
    pub(super) fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::BatchAllocation(inner) => Some(inner),
            Self::Storage(inner) => Some(inner),
            Self::Io(inner) => Some(inner),
            Self::RecoveryCommitFailed { primary, .. }
            | Self::RecoveryCommitFollowupFailed { primary, .. }
            | Self::CleanupFailed { primary, .. }
            | Self::MaintenanceFollowupFailed { primary, .. } => Some(primary.as_ref()),
            Self::BatchPublicationFailed(primary) => Some(primary.as_ref()),
            Self::BackgroundMaintenance(primary) => Some(primary.as_ref()),
            Self::CatalogMaintenanceAfterCommit {
                publication,
                maintenance,
            } => match publication {
                Some(primary) => Some(primary.as_ref()),
                None => Some(maintenance.as_ref()),
            },
            Self::JournalRecovery(inner) => Some(inner),
            _ => None,
        }
    }
}
