// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    read::{Cursor, OwnedRange, PointRead},
    snapshot_nonce::SnapshotNonce,
    Database, Keyspace,
};
use lsm_tree::{AbstractTree, SeqNo};

/// A cross-keyspace snapshot
///
/// Snapshots keep a consistent view of the database at the time,
/// meaning old data will not be dropped until it is not referenced by any active snapshot.
/// For that reason, you should try to keep snapshots short-lived, and make sure they
/// are not held somewhere *forever*.
#[clippy::has_significant_drop]
pub struct Snapshot {
    pub(crate) nonce: SnapshotNonce,
    database: Database,
}

impl Snapshot {
    pub(crate) fn new(nonce: SnapshotNonce, database: Database) -> Self {
        Self { nonce, database }
    }

    #[doc(hidden)]
    #[must_use]
    pub(crate) fn seqno(&self) -> SeqNo {
        self.nonce.instant
    }

    /// Selects one snapshot-visible record without acquiring its stored value.
    ///
    /// The selected metadata and later consuming acquisition remain bound to this snapshot and the
    /// exact live keyspace handle.
    ///
    /// # Errors
    ///
    /// Returns a keyspace-identity error for a foreign or stale handle, or the direct mapped
    /// storage failure surfaced during selection.
    pub fn point<'origin>(
        &'origin self,
        keyspace: &'origin Keyspace,
        key: &[u8],
    ) -> crate::Result<Option<PointRead<'origin>>> {
        self.database.supervisor.ensure_live_keyspace(keyspace)?;
        keyspace
            .tree
            .point(key, self.seqno(), None)
            .map(|selected| selected.map(PointRead::from_storage))
            .map_err(crate::Error::from_storage_read)
    }

    /// Constructs a metadata-first cursor over one finite owned range.
    ///
    /// Exact keyspace identity and the configured endpoint ceilings are validated before the
    /// dependency cursor is constructed.
    ///
    /// # Errors
    ///
    /// Returns a keyspace-identity error for a foreign or stale handle, a typed policy denial for
    /// an oversized endpoint, or the direct mapped storage failure surfaced during construction.
    pub fn cursor<'origin>(
        &'origin self,
        keyspace: &'origin Keyspace,
        range: OwnedRange,
    ) -> crate::Result<Cursor<'origin>> {
        self.database.supervisor.ensure_live_keyspace(keyspace)?;
        self.database
            .supervisor
            .db_config
            .storage_policy
            .validate_range_bounds(range.bounds())?;
        keyspace
            .tree
            .range(range.into_bounds(), self.seqno(), None)
            .map(Cursor::from_storage)
            .map_err(crate::Error::from_storage_read)
    }

    /// Constructs a metadata-first cursor over every visible record in one keyspace.
    ///
    /// This is the only endpoint-free public traversal route. It includes every snapshot-current
    /// non-tombstone storage record without applying an application key filter.
    ///
    /// # Errors
    ///
    /// Returns a keyspace-identity error for a foreign or stale handle, or the direct mapped
    /// storage failure surfaced during construction.
    pub fn exhaustive<'origin>(
        &'origin self,
        keyspace: &'origin Keyspace,
    ) -> crate::Result<Cursor<'origin>> {
        self.database.supervisor.ensure_live_keyspace(keyspace)?;
        keyspace
            .tree
            .cursor(self.seqno(), None)
            .map(Cursor::from_storage)
            .map_err(crate::Error::from_storage_read)
    }
}
