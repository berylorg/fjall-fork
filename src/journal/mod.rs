// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#[cfg(test)]
pub mod batch_reader;
pub mod entry;
pub mod error;
mod footprint;
pub mod manager;
pub mod reader;
mod recovery;
pub mod writer;

use self::writer::PersistMode;
use crate::{
    file::fsync_directory, recovery::filesystem::require_ordinary_directory, StoragePolicy,
};
#[cfg(test)]
use batch_reader::JournalBatchReader;
use lsm_tree::CompressionType;
#[cfg(test)]
use reader::JournalReader;
use recovery::prepare_journals;
#[cfg(test)]
use recovery::{recover_journals, RecoveryResult};
pub(crate) use recovery::{
    JournalCommitFailure, JournalCommitStage, JournalId, JournalReconciliationFailure,
    PreparedRecovery,
};
use std::{
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
};
#[cfg(all(feature = "test-faults", feature = "lz4"))]
pub(crate) use writer::lz4_encoded_len_is_representable;
use writer::Writer;

pub use footprint::JournalAppendFootprint;

pub struct Journal {
    writer: Mutex<Writer>,
    persist_on_drop: bool,
}

pub(crate) struct JournalCreationFailure {
    pub(crate) primary: crate::Error,
}

impl std::fmt::Debug for Journal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.path().display())
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        if self.persist_on_drop {
            log::trace!("Dropping journal, trying to flush");

            match self.persist(PersistMode::SyncAll) {
                Ok(()) => {
                    log::trace!("Flushed journal successfully");
                }
                Err(e) => {
                    log::error!("Flush error on drop: {e:?}");
                }
            }
        }

        #[cfg(feature = "test-faults")]
        crate::drop::decrement_drop_counter();
    }
}

impl Journal {
    pub fn with_compression(self, comp: CompressionType, threshold: usize) -> Self {
        {
            let mut writer = self.writer.lock().expect("lock is poisoned");
            writer.set_compression(comp, threshold);
        }
        self
    }

    fn from_file<P: AsRef<Path>>(path: P, storage_policy: StoragePolicy) -> crate::Result<Self> {
        Ok(Self {
            writer: Mutex::new(Writer::from_file(path, storage_policy)?),
            persist_on_drop: true,
        })
    }

    pub fn create_new<P: AsRef<Path>>(
        path: P,
        storage_policy: StoragePolicy,
    ) -> crate::Result<Self> {
        Self::create_new_inner(path.as_ref(), storage_policy, false)
            .map_err(|failure| failure.primary)
    }

    pub(crate) fn create_new_for_recovery(
        path: &Path,
        storage_policy: StoragePolicy,
    ) -> Result<Self, JournalCreationFailure> {
        Self::create_new_inner(path, storage_policy, true)
    }

    fn create_new_inner(
        path: &Path,
        storage_policy: StoragePolicy,
        recovery_commit: bool,
    ) -> Result<Self, JournalCreationFailure> {
        log::trace!("Creating new journal at {}", path.display());

        let folder = path.parent().ok_or_else(|| JournalCreationFailure {
            primary: crate::Error::unrecoverable(),
        })?;
        require_ordinary_directory(folder).map_err(|primary| JournalCreationFailure { primary })?;
        let (_, journal_id) = recovery::journal_identity(path)
            .map_err(|primary| JournalCreationFailure { primary })?;

        let writer = Writer::create_new(path, storage_policy)
            .map_err(|primary| JournalCreationFailure { primary })?;

        // IMPORTANT: fsync folder on Unix
        let directory_sync = (|| -> crate::Result<()> {
            #[cfg(feature = "test-faults")]
            if recovery_commit {
                crate::test_faults::maybe_fail_recovery_commit(
                    crate::test_faults::RecoveryCommitFault::DatabaseDirectorySync,
                )?;
            }
            #[cfg(not(feature = "test-faults"))]
            let _ = recovery_commit;
            #[cfg(feature = "test-faults")]
            if !recovery_commit {
                crate::test_faults::maybe_fail_fresh_creation(
                    crate::test_faults::FreshCreationFault::JournalDirectorySync,
                )?;
            }
            fsync_directory(folder)?;
            Ok(())
        })();
        if let Err(primary) = directory_sync {
            drop(writer);
            if recovery_commit {
                return Err(JournalCreationFailure {
                    primary: primary.into(),
                });
            }
            return Err(JournalCreationFailure {
                primary: writer::abort_created_file(folder, journal_id, primary.into()),
            });
        }

        #[cfg(feature = "test-faults")]
        crate::drop::increment_drop_counter();

        Ok(Self {
            writer: Mutex::new(writer),
            persist_on_drop: true,
        })
    }

    pub(crate) fn disable_persist_on_drop(&mut self) {
        self.persist_on_drop = false;
    }

    /// Hands out write access for the journal.
    pub(crate) fn get_writer(&self) -> MutexGuard<'_, Writer> {
        #[expect(clippy::expect_used)]
        self.writer.lock().expect("lock is poisoned")
    }

    pub fn path(&self) -> PathBuf {
        self.get_writer().path.clone()
    }

    #[cfg(test)]
    pub fn get_reader(&self) -> crate::Result<JournalBatchReader> {
        let raw_reader = JournalReader::new(self.path())?;
        Ok(JournalBatchReader::new(raw_reader))
    }

    /// Persists the journal.
    pub fn persist(&self, mode: PersistMode) -> crate::Result<()> {
        let mut journal_writer = self.get_writer();
        journal_writer.persist(mode).map_err(Into::into)
    }

    #[cfg(test)]
    pub fn recover<P: AsRef<Path>>(
        path: P,
        compression: CompressionType,
        compression_threshold: usize,
        storage_policy: StoragePolicy,
    ) -> crate::Result<RecoveryResult> {
        recover_journals(path, compression, compression_threshold, storage_policy)
    }

    pub(crate) fn prepare_recovery<P: AsRef<Path>>(
        path: P,
        compression: CompressionType,
        compression_threshold: usize,
        storage_policy: StoragePolicy,
    ) -> crate::Result<PreparedRecovery> {
        prepare_journals(path, compression, compression_threshold, storage_policy)
    }
}
