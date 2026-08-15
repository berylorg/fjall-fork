// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#[cfg(test)]
use super::entry::Entry;
use super::recovery::JournalId;
use crate::recovery::filesystem::require_ordinary_file;
#[cfg(test)]
use std::{fs::File, io::BufReader, io::Seek};
use std::{fs::OpenOptions, path::Path};

#[cfg(test)]
enum RepairMode {
    Immediate,
    Deferred(JournalId),
}

/// One journal-tail repair admitted during read-only recovery preparation.
pub(crate) struct JournalRepair {
    journal_id: JournalId,
    len: u64,
}

pub(crate) struct JournalRepairFailure {
    pub(crate) primary: crate::Error,
}

impl JournalRepair {
    pub(crate) fn new(journal_id: JournalId, len: u64) -> Self {
        Self { journal_id, len }
    }

    pub(crate) fn journal_id(&self) -> JournalId {
        self.journal_id
    }

    pub(crate) fn resulting_len(&self) -> u64 {
        self.len
    }

    pub(crate) fn apply_for_recovery(self, path: &Path) -> Result<(), JournalRepairFailure> {
        let before_apply = (|| -> crate::Result<std::fs::File> {
            require_ordinary_file(path)?;
            let file = OpenOptions::new().write(true).open(path)?;
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_recovery_commit(
                crate::test_faults::RecoveryCommitFault::JournalRepairBeforeApply,
            )?;
            file.set_len(self.len)?;
            Ok(file)
        })();
        let file = before_apply.map_err(|primary| JournalRepairFailure { primary })?;

        let persisted = (|| -> crate::Result<()> {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_recovery_commit(
                crate::test_faults::RecoveryCommitFault::JournalFileSync,
            )?;
            file.sync_all()?;
            Ok(())
        })();
        persisted.map_err(|primary| JournalRepairFailure { primary })
    }

    #[cfg(test)]
    pub(crate) fn apply(self, path: &Path) -> crate::Result<()> {
        self.apply_for_recovery(path)
            .map_err(|failure| failure.primary)
    }
}

/// Reads and emits through the entries in a journal file, but doesn't
/// check the validity of batches
///
/// Will truncate the file to the last valid position to prevent corrupt
/// bytes at the end of the file, which would jeopardize future writes into the file.
#[expect(clippy::module_name_repetitions)]
#[cfg(test)]
pub struct JournalReader {
    pub(crate) reader: BufReader<File>,
    pub(crate) last_valid_pos: u64,
    repair_mode: RepairMode,
    pending_repair: Option<u64>,
}

#[cfg(test)]
impl JournalReader {
    pub fn new<P: AsRef<Path>>(path: P) -> crate::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(&path)?;

        Ok(Self {
            reader: BufReader::new(file),
            last_valid_pos: 0,
            repair_mode: RepairMode::Immediate,
            pending_repair: None,
        })
    }

    /// Opens a journal for mutation-free recovery preparation.
    pub(crate) fn prepare<P: AsRef<Path>>(journal_id: JournalId, path: P) -> crate::Result<Self> {
        require_ordinary_file(path.as_ref())?;
        let file = OpenOptions::new().read(true).open(&path)?;

        Ok(Self {
            reader: BufReader::new(file),
            last_valid_pos: 0,
            repair_mode: RepairMode::Deferred(journal_id),
            pending_repair: None,
        })
    }

    pub(crate) fn into_repair(self) -> Option<JournalRepair> {
        match (self.pending_repair, self.repair_mode) {
            (Some(len), RepairMode::Deferred(journal_id)) => {
                Some(JournalRepair { journal_id, len })
            }
            _ => None,
        }
    }

    pub(crate) fn len(&self) -> crate::Result<u64> {
        self.reader
            .get_ref()
            .metadata()
            .map(|metadata| metadata.len())
            .map_err(Into::into)
    }

    pub(crate) fn repair_to(&mut self, pos: u64) -> crate::Result<()> {
        match self.repair_mode {
            #[cfg(test)]
            RepairMode::Immediate => {
                log::debug!("truncating journal to {pos}");
                self.reader.get_mut().set_len(pos)?;
                self.reader.get_mut().sync_all()?;
            }
            RepairMode::Deferred(_) => {
                self.pending_repair =
                    Some(self.pending_repair.map_or(pos, |current| current.min(pos)));
            }
        }
        Ok(())
    }

    fn maybe_truncate_file_to_last_valid_pos(&mut self) -> crate::Result<()> {
        let stream_pos = self.reader.stream_position()?;

        if stream_pos > self.last_valid_pos {
            self.repair_to(self.last_valid_pos)?;
        }

        Ok(())
    }
}

#[cfg(test)]
impl Iterator for JournalReader {
    type Item = crate::Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        match Entry::decode_from(&mut self.reader) {
            Ok(item) => {
                self.last_valid_pos = fail_iter!(self.reader.stream_position());
                Some(Ok(item))
            }
            Err(error) => match error.class() {
                crate::ErrorClass::Io(
                    std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::Other,
                ) => {
                    fail_iter!(self.maybe_truncate_file_to_last_valid_pos());
                    None
                }
                crate::ErrorClass::Io(_) => Some(Err(error)),
                _ => {
                    fail_iter!(self.maybe_truncate_file_to_last_valid_pos());
                    None
                }
            },
        }
    }
}
