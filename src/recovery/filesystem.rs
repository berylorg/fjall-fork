// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{catalog::PreparedCatalogEntry, PreparedKeyspace};
use crate::{
    file::{
        fsync_directory, KEYSPACES_FOLDER, LOCK_FILE, LSM_CURRENT_VERSION_MARKER, VERSION_MARKER,
    },
    keyspace::InternalKeyspaceId,
};
use std::{
    ffi::OsStr,
    fs::DirEntry,
    path::{Path, PathBuf},
};

pub(super) struct KeyspaceInventory {
    pub(super) highest_keyspace_id: InternalKeyspaceId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DatabaseRootState {
    Missing,
    Fresh,
    Existing,
}

trait ExpectedKeyspace {
    fn id(&self) -> InternalKeyspaceId;
    fn directory_seen(&self) -> bool;
    fn set_directory_seen(&mut self, seen: bool);
}

impl ExpectedKeyspace for PreparedCatalogEntry {
    fn id(&self) -> InternalKeyspaceId {
        self.id
    }

    fn directory_seen(&self) -> bool {
        self.directory_seen
    }

    fn set_directory_seen(&mut self, seen: bool) {
        self.directory_seen = seen;
    }
}

impl ExpectedKeyspace for PreparedKeyspace {
    fn id(&self) -> InternalKeyspaceId {
        self.id
    }

    fn directory_seen(&self) -> bool {
        self.directory_seen
    }

    fn set_directory_seen(&mut self, seen: bool) {
        self.directory_seen = seen;
    }
}

pub(crate) fn classify_database_root(root: &Path) -> crate::Result<DatabaseRootState> {
    match std::fs::symlink_metadata(root) {
        Ok(metadata) if metadata.file_type().is_dir() => {}
        Ok(_) => return Err(crate::Error::unrecoverable()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DatabaseRootState::Missing);
        }
        Err(error) => return Err(error.into()),
    }

    let mut foreign_entry_seen = false;
    for entry in std::fs::read_dir(root)? {
        let name = entry?.file_name();
        if name == OsStr::new(VERSION_MARKER) {
            return Ok(DatabaseRootState::Existing);
        }
        foreign_entry_seen |= !is_ignorable_metadata(&name);
    }

    if foreign_entry_seen {
        Err(crate::Error::unrecoverable())
    } else {
        Ok(DatabaseRootState::Fresh)
    }
}

pub(crate) fn require_fresh_database_root(root: &Path) -> crate::Result<()> {
    match classify_database_root(root)? {
        DatabaseRootState::Fresh => Ok(()),
        DatabaseRootState::Missing | DatabaseRootState::Existing => {
            Err(crate::Error::unrecoverable())
        }
    }
}

pub(crate) fn require_fresh_candidate_root(root: &Path) -> crate::Result<()> {
    require_ordinary_directory(root)?;

    let mut lock_seen = false;
    let mut journal_seen = false;
    let mut keyspaces_seen = false;
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        if is_ignorable_metadata(&name) {
            continue;
        }

        let path = entry.path();
        if name == OsStr::new(LOCK_FILE) && !lock_seen {
            require_ordinary_file(&path)?;
            lock_seen = true;
        } else if name == OsStr::new("0.jnl") && !journal_seen {
            require_ordinary_file(&path)?;
            journal_seen = true;
        } else if name == OsStr::new(KEYSPACES_FOLDER) && !keyspaces_seen {
            require_ordinary_directory(&path)?;
            keyspaces_seen = true;
        } else {
            return Err(crate::Error::unrecoverable());
        }
    }

    if !lock_seen || !journal_seen || !keyspaces_seen {
        return Err(crate::Error::unrecoverable());
    }

    let keyspaces_root = root.join(KEYSPACES_FOLDER);
    let mut metadata_seen = false;
    for entry in std::fs::read_dir(&keyspaces_root)? {
        let entry = entry?;
        let name = entry.file_name();
        if is_ignorable_metadata(&name) {
            continue;
        }
        if name != OsStr::new("0") || metadata_seen {
            return Err(crate::Error::unrecoverable());
        }
        require_recoverable_tree(&entry.path())?;
        metadata_seen = true;
    }
    if !metadata_seen {
        return Err(crate::Error::unrecoverable());
    }

    Ok(())
}

pub(super) fn prepare_roots(database_root: &Path) -> crate::Result<PathBuf> {
    require_ordinary_directory(database_root)?;
    require_ordinary_file(&database_root.join(VERSION_MARKER))?;
    require_ordinary_file(&database_root.join(LOCK_FILE))?;
    let keyspaces_root = database_root.join(KEYSPACES_FOLDER);
    require_ordinary_directory(&keyspaces_root)?;
    Ok(keyspaces_root)
}

pub(crate) fn require_ordinary_directory(path: &Path) -> crate::Result<()> {
    require_ordinary_type(path, |file_type| file_type.is_dir())
}

pub(crate) fn require_ordinary_file(path: &Path) -> crate::Result<()> {
    require_ordinary_type(path, |file_type| file_type.is_file())
}

fn require_ordinary_type(
    path: &Path,
    expected: impl FnOnce(std::fs::FileType) -> bool,
) -> crate::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if expected(metadata.file_type()) => Ok(()),
        Ok(_) => Err(crate::Error::unrecoverable()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Err(crate::Error::unrecoverable())
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn require_recoverable_tree(path: &Path) -> crate::Result<()> {
    require_ordinary_directory(path)?;
    require_ordinary_file(&path.join(LSM_CURRENT_VERSION_MARKER))
}

pub(super) fn revalidate_tree(
    database_root: &Path,
    keyspace_id: InternalKeyspaceId,
) -> crate::Result<()> {
    let keyspaces_root = prepare_roots(database_root)?;
    require_recoverable_tree(&keyspaces_root.join(keyspace_id.to_string()))
}

pub(super) fn discover_keyspaces(
    keyspaces_root: &Path,
    catalog: &mut [PreparedCatalogEntry],
) -> crate::Result<KeyspaceInventory> {
    validate_keyspace_inventory(keyspaces_root, catalog)
}

pub(super) fn revalidate_keyspaces(
    database_root: &Path,
    keyspaces: &mut [PreparedKeyspace],
    expected_highest_id: InternalKeyspaceId,
) -> crate::Result<()> {
    let keyspaces_root = prepare_roots(database_root)?;
    let inventory = validate_keyspace_inventory(&keyspaces_root, keyspaces)?;
    if inventory.highest_keyspace_id != expected_highest_id {
        return Err(crate::Error::unrecoverable());
    }
    require_recoverable_tree(&keyspaces_root.join("0"))?;
    for keyspace in keyspaces {
        require_recoverable_tree(&keyspaces_root.join(keyspace.id.to_string()))?;
    }
    Ok(())
}

pub(super) fn reconcile_database_directory(database_root: &Path) -> crate::Result<()> {
    require_ordinary_directory(database_root)?;
    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_fail_recovery_commit(
        crate::test_faults::RecoveryCommitFault::DatabaseDirectorySync,
    )?;
    fsync_directory(database_root)?;
    Ok(())
}

pub(super) fn reconcile_keyspace_directory(database_root: &Path) -> crate::Result<()> {
    let keyspaces_root = prepare_roots(database_root)?;
    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_fail_recovery_commit(
        crate::test_faults::RecoveryCommitFault::KeyspaceDirectorySync,
    )?;
    fsync_directory(keyspaces_root)?;
    Ok(())
}

fn validate_keyspace_inventory<T: ExpectedKeyspace>(
    keyspaces_root: &Path,
    expected: &mut [T],
) -> crate::Result<KeyspaceInventory> {
    require_ordinary_directory(keyspaces_root)?;
    for keyspace in &mut *expected {
        keyspace.set_directory_seen(false);
    }

    let mut metadata_seen = false;
    let mut highest_keyspace_id = 0;
    for entry in std::fs::read_dir(keyspaces_root)? {
        let Some(id) = keyspace_directory_id(entry?)? else {
            continue;
        };
        highest_keyspace_id = highest_keyspace_id.max(id);
        if id == 0 {
            if metadata_seen {
                return Err(crate::Error::unrecoverable());
            }
            metadata_seen = true;
            continue;
        }

        if let Ok(position) = expected.binary_search_by_key(&id, ExpectedKeyspace::id) {
            let keyspace = expected
                .get_mut(position)
                .ok_or(crate::Error::unrecoverable())?;
            if keyspace.directory_seen() {
                return Err(crate::Error::unrecoverable());
            }
            keyspace.set_directory_seen(true);
        }
    }

    if !metadata_seen || expected.iter().any(|entry| !entry.directory_seen()) {
        return Err(crate::Error::unrecoverable());
    }
    Ok(KeyspaceInventory {
        highest_keyspace_id,
    })
}

fn keyspace_directory_id(entry: DirEntry) -> crate::Result<Option<InternalKeyspaceId>> {
    let name = entry.file_name();
    if is_ignorable_metadata(&name) {
        return Ok(None);
    }
    if !entry.file_type()?.is_dir() {
        return Err(crate::Error::unrecoverable());
    }
    let name = name
        .into_string()
        .map_err(|_| crate::Error::unrecoverable())?;
    let id = name
        .parse::<InternalKeyspaceId>()
        .map_err(|_| crate::Error::unrecoverable())?;
    if id.to_string() != name {
        return Err(crate::Error::unrecoverable());
    }
    Ok(Some(id))
}

pub(crate) fn is_ignorable_metadata(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|name| name == ".DS_Store" || name.starts_with("._"))
}

pub(super) enum OrphanCleanupStage {
    Inventory,
    Removal(InternalKeyspaceId),
    DirectorySync(InternalKeyspaceId),
}

pub(super) struct OrphanCleanupFailure {
    pub(super) stage: OrphanCleanupStage,
    pub(super) retired: u64,
    pub(super) primary: crate::Error,
}

pub(super) fn remove_orphan_keyspaces(
    database_root: &Path,
    mut contains_keyspace: impl FnMut(InternalKeyspaceId) -> bool,
) -> Result<u64, OrphanCleanupFailure> {
    let mut retired = 0_u64;
    let keyspaces_root = prepare_roots(database_root).map_err(|primary| OrphanCleanupFailure {
        stage: OrphanCleanupStage::Inventory,
        retired,
        primary,
    })?;

    let entries = std::fs::read_dir(&keyspaces_root).map_err(|primary| OrphanCleanupFailure {
        stage: OrphanCleanupStage::Inventory,
        retired,
        primary: primary.into(),
    })?;
    for entry in entries {
        let entry = entry.map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Inventory,
            retired,
            primary: primary.into(),
        })?;
        let Some(id) = keyspace_directory_id(entry).map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Inventory,
            retired,
            primary,
        })?
        else {
            continue;
        };
        if id == 0 || contains_keyspace(id) {
            continue;
        }

        require_ordinary_directory(&keyspaces_root).map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Removal(id),
            retired,
            primary,
        })?;
        let target = keyspaces_root.join(id.to_string());
        require_ordinary_directory(&target).map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Removal(id),
            retired,
            primary,
        })?;
        let retired_after = retired.checked_add(1).ok_or_else(|| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Removal(id),
            retired,
            primary: crate::Error::unrecoverable(),
        })?;
        log::debug!("Deleting unreferenced keyspace at {}", target.display());
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_recovery_commit(
            crate::test_faults::RecoveryCommitFault::OrphanRemoval,
        )
        .map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Removal(id),
            retired,
            primary: primary.into(),
        })?;
        std::fs::remove_dir_all(target).map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::Removal(id),
            retired,
            primary: primary.into(),
        })?;
        require_ordinary_directory(&keyspaces_root).map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::DirectorySync(id),
            retired,
            primary,
        })?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_recovery_commit(
            crate::test_faults::RecoveryCommitFault::KeyspaceDirectorySync,
        )
        .map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::DirectorySync(id),
            retired,
            primary: primary.into(),
        })?;
        fsync_directory(&keyspaces_root).map_err(|primary| OrphanCleanupFailure {
            stage: OrphanCleanupStage::DirectorySync(id),
            retired,
            primary: primary.into(),
        })?;
        retired = retired_after;
    }
    Ok(retired)
}
