// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    recovery::{revalidate_journal_file, JournalId},
    writer::Writer,
};
use crate::{file::fsync_directory, Keyspace};
use lsm_tree::{AbstractTree, SeqNo};
use std::{
    path::{Path, PathBuf},
    sync::MutexGuard,
};

/// Stores the highest seqno of a keyspace found in a journal.
#[derive(Clone)]
pub struct EvictionWatermark {
    pub(crate) keyspace: Keyspace,
    pub(crate) lsn: SeqNo,
}

impl std::fmt::Debug for EvictionWatermark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.keyspace.name, self.lsn)
    }
}

pub struct Item {
    pub(crate) journal_id: JournalId,
    pub(crate) size_in_bytes: u64,
    pub(crate) watermarks: Vec<EvictionWatermark>,
}

impl std::fmt::Debug for Item {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "JournalManagerItem {} => {:#?}",
            self.journal_id, self.watermarks
        )
    }
}

/// The [`JournalManager`] keeps track of sealed journals that are being flushed.
///
/// Each journal may contain items of different keyspaces.
#[expect(clippy::module_name_repetitions)]
#[derive(Debug)]
pub struct JournalManager {
    root: PathBuf,
    items: Vec<Item>,
    disk_space_in_bytes: u64,
    max_journal_files: u64,
    prospective_file: bool,
}

pub(crate) enum JournalMaintenanceStage {
    Removal(JournalId),
    DirectorySync(JournalId),
}

pub(crate) struct JournalMaintenanceFailure {
    pub(crate) stage: JournalMaintenanceStage,
    pub(crate) retired: u64,
    pub(crate) primary: crate::Error,
}

pub(crate) struct JournalMaintenanceOutcome {
    pub(crate) retired: u64,
}

struct ProspectiveJournalFile<'a> {
    manager: &'a mut JournalManager,
    committed: bool,
}

impl ProspectiveJournalFile<'_> {
    fn commit(mut self, item: Item) {
        self.manager.disk_space_in_bytes = self
            .manager
            .disk_space_in_bytes
            .saturating_add(item.size_in_bytes);
        self.manager.items.push(item);
        self.manager.prospective_file = false;
        self.committed = true;
    }

    fn retain_unresolved(mut self) {
        self.committed = true;
    }
}

impl Drop for ProspectiveJournalFile<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.manager.prospective_file = false;
        }
    }
}

impl Drop for JournalManager {
    fn drop(&mut self) {
        log::trace!("Dropping journal manager");

        #[cfg(feature = "test-faults")]
        crate::drop::decrement_drop_counter();
    }
}

impl JournalManager {
    pub(crate) fn new(root: impl AsRef<Path>, max_journal_files: u64) -> Self {
        #[cfg(feature = "test-faults")]
        crate::drop::increment_drop_counter();

        let sealed_capacity =
            usize::try_from(max_journal_files.saturating_sub(1).min(10)).unwrap_or(10);

        Self {
            root: root.as_ref().to_path_buf(),
            items: Vec::with_capacity(sealed_capacity),
            disk_space_in_bytes: 0,
            max_journal_files,
            prospective_file: false,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.items.clear();
        self.disk_space_in_bytes = 0;
        self.prospective_file = false;
    }

    pub(crate) fn install_recovered(&mut self, item: Item) {
        self.disk_space_in_bytes = self.disk_space_in_bytes.saturating_add(item.size_in_bytes);
        self.items.push(item);
    }

    /// Returns the number of journals
    pub(crate) fn journal_count(&self) -> usize {
        // NOTE: + 1 = active journal. A candidate whose cleanup was not confirmed conservatively
        // retains its admitted file slot until process teardown and recovery.
        self.sealed_journal_count()
            .saturating_add(1)
            .saturating_add(usize::from(self.prospective_file))
    }

    /// Returns the number of sealed journals
    pub(crate) fn sealed_journal_count(&self) -> usize {
        self.items.len()
    }

    pub(crate) fn rotation_capacity_available(&self) -> bool {
        self.journal_count_u64() < self.max_journal_files
    }

    fn journal_count_u64(&self) -> u64 {
        u64::try_from(self.items.len())
            .unwrap_or(u64::MAX)
            .saturating_add(1)
            .saturating_add(u64::from(self.prospective_file))
    }

    fn admit_rotation(&mut self) -> crate::Result<ProspectiveJournalFile<'_>> {
        let requested = self.journal_count_u64().saturating_add(1);
        if self.prospective_file || requested > self.max_journal_files {
            return Err(crate::Error::policy_denied(
                crate::StorageResource::JournalFiles,
                requested,
                self.max_journal_files,
            ));
        }

        self.items
            .try_reserve_exact(1)
            .map_err(|_| crate::Error::unrecoverable())?;
        self.prospective_file = true;
        Ok(ProspectiveJournalFile {
            manager: self,
            committed: false,
        })
    }

    pub(crate) fn disk_space_used(&self) -> u64 {
        self.disk_space_in_bytes
    }

    /// Gets keyspaces to be flushed so that the oldest journal can be safely evicted
    pub(crate) fn get_keyspaces_to_flush_for_oldest_journal_eviction(&self) -> Vec<Keyspace> {
        let mut items = vec![];

        if let Some(item) = self.items.first() {
            for item in &item.watermarks {
                let Some(partition_seqno) = item.keyspace.tree.get_highest_persisted_seqno() else {
                    items.push(item.keyspace.clone());
                    continue;
                };

                if partition_seqno < item.lsn {
                    items.push(item.keyspace.clone());
                }
            }
        }

        items
    }

    /// Retires every older sealed-journal watermark superseded by a committed live clear.
    ///
    /// The caller holds the journal writer while publishing the clear and invoking this method, so
    /// a concurrent rotation cannot capture an obsolete watermark between those two operations.
    pub(crate) fn invalidate_keyspace_watermarks(
        &mut self,
        keyspace_id: crate::keyspace::InternalKeyspaceId,
    ) -> bool {
        let mut invalidated = false;
        for item in &mut self.items {
            let previous_len = item.watermarks.len();
            item.watermarks
                .retain(|watermark| watermark.keyspace.id != keyspace_id);
            invalidated |= item.watermarks.len() != previous_len;
        }
        invalidated
    }

    /// Performs maintenance, maybe deleting some old journals
    pub(crate) fn maintenance(&mut self) -> crate::Result<bool> {
        self.maintenance_inner(false)
            .map(|outcome| outcome.retired > 0)
            .map_err(|failure| failure.primary)
    }

    pub(crate) fn maintenance_for_recovery(
        &mut self,
    ) -> Result<JournalMaintenanceOutcome, JournalMaintenanceFailure> {
        self.maintenance_inner(true)
    }

    fn maintenance_inner(
        &mut self,
        recovery_commit: bool,
    ) -> Result<JournalMaintenanceOutcome, JournalMaintenanceFailure> {
        log::debug!("Running journal maintenance");
        let mut retired = 0_u64;

        loop {
            let Some(item) = self.items.first() else {
                return Ok(JournalMaintenanceOutcome { retired });
            };

            for item in &item.watermarks {
                let Some(keyspace_seqno) = item.keyspace.tree.get_highest_persisted_seqno() else {
                    return Ok(JournalMaintenanceOutcome { retired });
                };

                if keyspace_seqno < item.lsn {
                    log::trace!(
                        "Keyspace {:?} not flushed enough to evict journal",
                        item.keyspace.name,
                    );
                    return Ok(JournalMaintenanceOutcome { retired });
                }
            }

            // NOTE: Once the LSN of *every* keyspace's tables [1] is higher than the journal's stored keyspace seqno,
            // it can be deleted from disk, as we know the entire journal has been flushed to tables [2].
            //
            // [1] We cannot use the keyspace's max seqno, because the memtable will get writes, which increase the seqno.
            // We *need* to check the tables specifically, they are the source of truth for flushed data.
            //
            // [2] Checking the seqno is safe because the queues inside the flush manager are FIFO.
            //
            // IMPORTANT: On recovery, the journals need to be flushed from oldest to newest.
            let journal_id = item.journal_id;
            let target = revalidate_journal_file(&self.root, journal_id).map_err(|primary| {
                JournalMaintenanceFailure {
                    stage: JournalMaintenanceStage::Removal(journal_id),
                    retired,
                    primary,
                }
            })?;
            let retired_after =
                retired
                    .checked_add(1)
                    .ok_or_else(|| JournalMaintenanceFailure {
                        stage: JournalMaintenanceStage::Removal(journal_id),
                        retired,
                        primary: crate::Error::unrecoverable(),
                    })?;
            log::trace!("Removing fully flushed journal at {}", target.display());

            #[cfg(feature = "test-faults")]
            {
                crate::test_faults::maybe_fail_journal_file_removal().map_err(|primary| {
                    JournalMaintenanceFailure {
                        stage: JournalMaintenanceStage::Removal(journal_id),
                        retired,
                        primary: primary.into(),
                    }
                })?;
                if recovery_commit {
                    crate::test_faults::maybe_fail_recovery_commit(
                        crate::test_faults::RecoveryCommitFault::SealedJournalRemoval,
                    )
                    .map_err(|primary| JournalMaintenanceFailure {
                        stage: JournalMaintenanceStage::Removal(journal_id),
                        retired,
                        primary: primary.into(),
                    })?;
                }
            }
            #[cfg(not(feature = "test-faults"))]
            let _ = recovery_commit;

            std::fs::remove_file(&target)
                .inspect_err(|e| {
                    log::error!(
                        "Failed to clean up stale journal file at {}: {e:?}",
                        target.display(),
                    );
                })
                .map_err(|primary| JournalMaintenanceFailure {
                    stage: JournalMaintenanceStage::Removal(journal_id),
                    retired,
                    primary: primary.into(),
                })?;

            self.disk_space_in_bytes = self.disk_space_in_bytes.saturating_sub(item.size_in_bytes);
            self.items.remove(0);

            #[cfg(feature = "test-faults")]
            if recovery_commit {
                crate::test_faults::maybe_fail_recovery_commit(
                    crate::test_faults::RecoveryCommitFault::DatabaseDirectorySync,
                )
                .map_err(|primary| JournalMaintenanceFailure {
                    stage: JournalMaintenanceStage::DirectorySync(journal_id),
                    retired,
                    primary: primary.into(),
                })?;
            }
            fsync_directory(&self.root).map_err(|primary| JournalMaintenanceFailure {
                stage: JournalMaintenanceStage::DirectorySync(journal_id),
                retired,
                primary: primary.into(),
            })?;
            retired = retired_after;
        }
    }

    pub(crate) fn rotate_journal(
        &mut self,
        journal_writer: &mut MutexGuard<Writer>,
        watermarks: Vec<EvictionWatermark>,
    ) -> crate::Result<()> {
        let journal_size = journal_writer.len()?;
        let admission = self.admit_rotation()?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_journal_rotation_after_admission();

        let sealed_id = match journal_writer.rotate() {
            Ok(rotation) => rotation,
            Err(error) => {
                if error.is_cleanup_failed() {
                    admission.retain_unresolved();
                }
                return Err(error);
            }
        };

        admission.commit(Item {
            journal_id: sealed_id,
            watermarks,
            size_in_bytes: journal_size,
        });

        Ok(())
    }
}
