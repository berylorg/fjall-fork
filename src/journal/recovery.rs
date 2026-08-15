// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::Journal;
use crate::{
    file::{KEYSPACES_FOLDER, LOCK_FILE, VERSION_MARKER},
    journal::reader::JournalRepair,
    recovery::filesystem::{
        is_ignorable_metadata, require_ordinary_directory, require_ordinary_file,
    },
    StoragePolicy,
};
use lsm_tree::CompressionType;
use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
};

pub type JournalId = u64;

#[derive(Debug)]
pub struct RecoveryResult {
    pub(crate) active: Journal,
    #[cfg(test)]
    pub(crate) sealed: Vec<(JournalId, PathBuf)>,
    #[cfg(test)]
    pub(crate) was_active_created: bool,
}

pub(crate) enum JournalCommitStage {
    Repair(JournalId),
    ActivePublication(JournalId),
}

pub(crate) struct JournalCommitProgress {
    pub(crate) repairs_completed: u64,
}

pub(crate) struct JournalReconciliationFailure {
    pub(crate) journal_id: JournalId,
    pub(crate) primary: crate::Error,
}

pub(crate) struct JournalCommitFailure {
    pub(crate) stage: JournalCommitStage,
    pub(crate) progress: JournalCommitProgress,
    pub(crate) primary: crate::Error,
}

pub(crate) struct JournalCommitOutcome {
    pub(crate) recovery: RecoveryResult,
    pub(crate) progress: JournalCommitProgress,
}

pub(crate) struct PreparedRecovery {
    root: PathBuf,
    active_id: Option<JournalId>,
    sealed: Vec<JournalId>,
    compression: CompressionType,
    compression_threshold: usize,
    storage_policy: StoragePolicy,
}

impl PreparedRecovery {
    pub(crate) fn active_path(&self) -> PathBuf {
        self.path_for(self.active_id.unwrap_or(0))
    }

    #[cfg(test)]
    pub(crate) fn active_exists(&self) -> bool {
        self.active_id.is_some()
    }

    pub(crate) fn active_id(&self) -> Option<JournalId> {
        self.active_id
    }

    pub(crate) fn sealed(&self) -> &[JournalId] {
        &self.sealed
    }

    pub(crate) fn journal_count(&self) -> usize {
        self.sealed.len() + usize::from(self.active_id.is_some())
    }

    pub(crate) fn path_for(&self, id: JournalId) -> PathBuf {
        self.root.join(format!("{id}.jnl"))
    }

    pub(crate) fn revalidate_file(&self, id: JournalId) -> crate::Result<PathBuf> {
        if self.active_id != Some(id) && self.sealed.binary_search(&id).is_err() {
            return Err(crate::Error::unrecoverable());
        }
        revalidate_journal_file(&self.root, id)
    }

    pub(crate) fn revalidate(&self, repairs: &[JournalRepair]) -> crate::Result<()> {
        require_ordinary_directory(&self.root)?;
        let mut count = 0_u64;
        for entry in std::fs::read_dir(&self.root)? {
            let Some(id) = journal_entry_id(entry?)? else {
                continue;
            };
            count = count.checked_add(1).ok_or(crate::Error::unrecoverable())?;
            self.storage_policy.validate_journal_file_count(count)?;
            if self.active_id != Some(id) && self.sealed.binary_search(&id).is_err() {
                return Err(crate::Error::unrecoverable());
            }
        }
        if usize::try_from(count).ok() != Some(self.journal_count()) {
            return Err(crate::Error::unrecoverable());
        }

        for (position, repair) in repairs.iter().enumerate() {
            if repairs[..position]
                .iter()
                .any(|prior| prior.journal_id() == repair.journal_id())
                || (self.active_id != Some(repair.journal_id())
                    && self.sealed.binary_search(&repair.journal_id()).is_err())
            {
                return Err(crate::Error::unrecoverable());
            }
        }
        Ok(())
    }

    pub(crate) fn reconcile_files(&self) -> Result<(), JournalReconciliationFailure> {
        for journal_id in self
            .sealed
            .iter()
            .copied()
            .chain(self.active_id.into_iter())
        {
            let path = self.revalidate_file(journal_id).map_err(|primary| {
                JournalReconciliationFailure {
                    journal_id,
                    primary,
                }
            })?;
            let file = OpenOptions::new()
                .write(true)
                .open(path)
                .map_err(|primary| JournalReconciliationFailure {
                    journal_id,
                    primary: primary.into(),
                })?;
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_recovery_commit(
                crate::test_faults::RecoveryCommitFault::JournalFileSync,
            )
            .map_err(|primary| JournalReconciliationFailure {
                journal_id,
                primary: primary.into(),
            })?;
            file.sync_all()
                .map_err(|primary| JournalReconciliationFailure {
                    journal_id,
                    primary: primary.into(),
                })?;
        }
        Ok(())
    }

    pub(crate) fn commit(
        self,
        repairs: Vec<JournalRepair>,
    ) -> Result<JournalCommitOutcome, JournalCommitFailure> {
        let mut progress = JournalCommitProgress {
            repairs_completed: 0,
        };
        for repair in repairs {
            let journal_id = repair.journal_id();
            require_ordinary_directory(&self.root).map_err(|primary| JournalCommitFailure {
                stage: JournalCommitStage::Repair(journal_id),
                progress: JournalCommitProgress {
                    repairs_completed: progress.repairs_completed,
                },
                primary,
            })?;
            let path = self.path_for(repair.journal_id());
            require_ordinary_file(&path).map_err(|primary| JournalCommitFailure {
                stage: JournalCommitStage::Repair(journal_id),
                progress: JournalCommitProgress {
                    repairs_completed: progress.repairs_completed,
                },
                primary,
            })?;
            let completed_after =
                progress
                    .repairs_completed
                    .checked_add(1)
                    .ok_or_else(|| JournalCommitFailure {
                        stage: JournalCommitStage::Repair(journal_id),
                        progress: JournalCommitProgress {
                            repairs_completed: progress.repairs_completed,
                        },
                        primary: crate::Error::unrecoverable(),
                    })?;
            if let Err(failure) = repair.apply_for_recovery(&path) {
                return Err(JournalCommitFailure {
                    stage: JournalCommitStage::Repair(journal_id),
                    progress,
                    primary: failure.primary,
                });
            }
            progress.repairs_completed = completed_after;
        }

        let active_id = self.active_id.unwrap_or(0);
        require_ordinary_directory(&self.root).map_err(|primary| JournalCommitFailure {
            stage: JournalCommitStage::ActivePublication(active_id),
            progress: JournalCommitProgress {
                repairs_completed: progress.repairs_completed,
            },
            primary,
        })?;
        let active_path = self.active_path();
        #[cfg(test)]
        let sealed = self
            .sealed
            .iter()
            .map(|&id| (id, self.path_for(id)))
            .collect();
        let active = if self.active_id.is_some() {
            require_ordinary_file(&active_path).map_err(|primary| JournalCommitFailure {
                stage: JournalCommitStage::ActivePublication(active_id),
                progress: JournalCommitProgress {
                    repairs_completed: progress.repairs_completed,
                },
                primary,
            })?;
            Journal::from_file(&active_path, self.storage_policy).map_err(|primary| {
                JournalCommitFailure {
                    stage: JournalCommitStage::ActivePublication(active_id),
                    progress: JournalCommitProgress {
                        repairs_completed: progress.repairs_completed,
                    },
                    primary,
                }
            })?
        } else {
            require_absent(&active_path).map_err(|primary| JournalCommitFailure {
                stage: JournalCommitStage::ActivePublication(active_id),
                progress: JournalCommitProgress {
                    repairs_completed: progress.repairs_completed,
                },
                primary,
            })?;
            match Journal::create_new_for_recovery(&active_path, self.storage_policy) {
                Ok(active) => active,
                Err(failure) => {
                    return Err(JournalCommitFailure {
                        stage: JournalCommitStage::ActivePublication(active_id),
                        progress,
                        primary: failure.primary,
                    });
                }
            }
        }
        .with_compression(self.compression, self.compression_threshold);

        Ok(JournalCommitOutcome {
            recovery: RecoveryResult {
                active,
                #[cfg(test)]
                sealed,
                #[cfg(test)]
                was_active_created: self.active_id.is_none(),
            },
            progress,
        })
    }

    #[cfg(test)]
    pub(crate) fn finish(self, repairs: Vec<JournalRepair>) -> crate::Result<RecoveryResult> {
        self.revalidate(&repairs)?;
        self.commit(repairs)
            .map(|outcome| outcome.recovery)
            .map_err(|failure| failure.primary)
    }
}

#[cfg(test)]
pub fn recover_journals<P: AsRef<Path>>(
    path: P,
    compression: CompressionType,
    compression_threshold: usize,
    storage_policy: StoragePolicy,
) -> crate::Result<RecoveryResult> {
    let prepared = prepare_journals(&path, compression, compression_threshold, storage_policy)?;
    prepared.finish(Vec::new())
}

pub(crate) fn prepare_journals<P: AsRef<Path>>(
    path: P,
    compression: CompressionType,
    compression_threshold: usize,
    storage_policy: StoragePolicy,
) -> crate::Result<PreparedRecovery> {
    let root = path.as_ref();
    require_ordinary_directory(root)?;

    let mut count = 0_u64;
    for entry in std::fs::read_dir(root)? {
        if journal_entry_id(entry?)?.is_some() {
            count = count.checked_add(1).ok_or(crate::Error::unrecoverable())?;
            storage_policy.validate_journal_file_count(count)?;
        }
    }

    let capacity = usize::try_from(count).map_err(|_| crate::Error::unrecoverable())?;
    let mut journal_ids = Vec::with_capacity(capacity);
    for entry in std::fs::read_dir(root)? {
        let Some(id) = journal_entry_id(entry?)? else {
            continue;
        };
        let requested = u64::try_from(journal_ids.len())
            .ok()
            .and_then(|current| current.checked_add(1))
            .ok_or(crate::Error::unrecoverable())?;
        storage_policy.validate_journal_file_count(requested)?;
        if journal_ids.len() == capacity {
            return Err(crate::Error::unrecoverable());
        }
        journal_ids.push(id);
    }
    if journal_ids.len() != capacity {
        return Err(crate::Error::unrecoverable());
    }

    journal_ids.sort_unstable();
    if journal_ids.windows(2).any(|ids| ids[0] == ids[1])
        || journal_ids
            .last()
            .is_some_and(|id| id.checked_add(1).is_none())
    {
        return Err(crate::Error::journal_recovery(
            crate::JournalRecoveryError::InvalidFileName,
        ));
    }

    log::trace!("Recovered journal identities: {journal_ids:#?}");
    let active_id = journal_ids.pop();
    Ok(PreparedRecovery {
        root: root.to_path_buf(),
        active_id,
        sealed: journal_ids,
        compression,
        compression_threshold,
        storage_policy,
    })
}

fn journal_entry_id(entry: std::fs::DirEntry) -> crate::Result<Option<JournalId>> {
    let filename = entry.file_name();
    if is_ignorable_metadata(&filename) {
        return Ok(None);
    }
    let Some(filename) = filename.to_str() else {
        return Err(invalid_journal_filename());
    };
    if is_owned_non_journal_entry(filename) {
        return Ok(None);
    }
    if !entry.file_type()?.is_file() {
        return Err(invalid_journal_filename());
    }

    parse_journal_filename(filename).map(Some)
}

fn is_owned_non_journal_entry(filename: &str) -> bool {
    filename == KEYSPACES_FOLDER || filename == LOCK_FILE || filename == VERSION_MARKER
}

fn invalid_journal_filename() -> crate::Error {
    crate::Error::journal_recovery(crate::JournalRecoveryError::InvalidFileName)
}

fn parse_journal_filename(filename: &str) -> crate::Result<JournalId> {
    let basename = filename
        .strip_suffix(".jnl")
        .ok_or_else(invalid_journal_filename)?;
    let id = basename
        .parse::<JournalId>()
        .map_err(|_| invalid_journal_filename())?;
    if id.to_string() != basename {
        return Err(invalid_journal_filename());
    }
    Ok(id)
}

pub(crate) fn journal_identity(path: &Path) -> crate::Result<(PathBuf, JournalId)> {
    let root = path
        .parent()
        .ok_or_else(invalid_journal_filename)?
        .to_path_buf();
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(invalid_journal_filename)?;
    let id = parse_journal_filename(filename)?;
    if root.join(format!("{id}.jnl")) != path {
        return Err(invalid_journal_filename());
    }
    Ok((root, id))
}

pub(crate) fn revalidate_journal_file(
    root: &Path,
    journal_id: JournalId,
) -> crate::Result<PathBuf> {
    require_ordinary_directory(root)?;
    let target = root.join(format!("{journal_id}.jnl"));
    require_ordinary_file(&target)?;
    Ok(target)
}

fn require_absent(path: &Path) -> crate::Result<()> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(crate::Error::unrecoverable()),
        Err(error) => Err(error.into()),
    }
}
