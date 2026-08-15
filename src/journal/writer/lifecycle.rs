// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{abort_created_file, PersistMode, Writer, JOURNAL_BUFFER_BYTES, PRE_ALLOCATED_BYTES};
use crate::{
    file::fsync_directory, journal::recovery::journal_identity,
    recovery::filesystem::require_ordinary_directory, StoragePolicy,
};
use lsm_tree::CompressionType;
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Seek, Write},
    path::PathBuf,
};

impl Writer {
    pub fn set_compression(&mut self, comp: CompressionType, threshold: usize) {
        self.compression = comp;
        self.compression_threshold = threshold;
    }

    pub fn pos(&mut self) -> crate::Result<u64> {
        self.file.stream_position().map_err(Into::into)
    }

    pub fn len(&self) -> crate::Result<u64> {
        Ok(self.file.get_ref().metadata()?.len())
    }

    pub(crate) fn rotate(&mut self) -> crate::Result<crate::journal::recovery::JournalId> {
        self.persist(PersistMode::SyncAll)?;

        log::debug!(
            "Sealing active journal at {}, len={}B",
            self.path.display(),
            self.file
                .get_ref()
                .metadata()
                .inspect_err(|e| {
                    log::error!(
                        "Failed to get file metadata of journal file at {}: {e:?}",
                        self.path.display()
                    );
                })?
                .len(),
        );

        let (folder, journal_id) = journal_identity(&self.path)?;

        let next_journal_id = journal_id.checked_add(1).ok_or_else(|| {
            log::error!("Journal file identity exhausted at {}", self.path.display());
            crate::Error::unrecoverable()
        })?;
        let new_path = folder.join(format!("{next_journal_id}.jnl"));
        log::debug!("Rotating active journal to {}", new_path.display());

        let comp = self.compression;
        let compt = self.compression_threshold;
        let storage_policy = self.storage_policy;
        let mut next = Self::create_new(new_path.clone(), storage_policy)?;
        next.set_compression(comp, compt);

        let directory_sync = (|| -> std::io::Result<()> {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_journal_directory_sync()?;

            fsync_directory(&folder)
        })();
        if let Err(primary) = directory_sync {
            drop(next);
            return Err(abort_created_file(&folder, next_journal_id, primary.into()));
        }

        *self = next;

        Ok(journal_id)
    }

    pub fn create_new<P: Into<PathBuf>>(
        path: P,
        storage_policy: StoragePolicy,
    ) -> crate::Result<Self> {
        let path = path.into();
        let (parent, journal_id) = journal_identity(&path)?;
        require_ordinary_directory(&parent)?;

        let file = File::create_new(&path).inspect_err(|e| {
            log::error!("Failed to create journal file at {}: {e:?}", path.display());
        })?;

        let initialized = (|| -> std::io::Result<()> {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_journal_file_initialization()?;

            file.set_len(PRE_ALLOCATED_BYTES).inspect_err(|e| {
                log::error!(
                    "Failed to set journal file size to {PRE_ALLOCATED_BYTES}B at {}: {e:?}",
                    path.display(),
                );
            })?;

            file.sync_all().inspect_err(|e| {
                log::error!("Failed to fsync journal file at {}: {e:?}", path.display());
            })
        })();
        if let Err(primary) = initialized {
            drop(file);
            return Err(abort_created_file(&parent, journal_id, primary.into()));
        }

        Ok(Self {
            path,
            file: BufWriter::new(file),
            buf: Vec::new(),
            is_buffer_dirty: false,
            compression: CompressionType::None,
            compression_threshold: 0,
            storage_policy,
        })
    }

    pub fn from_file<P: AsRef<std::path::Path>>(
        path: P,
        storage_policy: StoragePolicy,
    ) -> crate::Result<Self> {
        let path = path.as_ref();
        let (root, journal_id) = journal_identity(path)?;
        let path = crate::journal::recovery::revalidate_journal_file(&root, journal_id)?;

        let file = OpenOptions::new()
            .append(true)
            .open(&path)
            .inspect_err(|e| {
                log::error!("Failed to open journal file at {}: {e:?}", path.display());
            })?;

        Ok(Self {
            path,
            file: BufWriter::with_capacity(JOURNAL_BUFFER_BYTES, file),
            buf: Vec::new(),
            is_buffer_dirty: false,
            compression: CompressionType::None,
            compression_threshold: 0,
            storage_policy,
        })
    }

    /// Persists the journal file.
    pub(crate) fn persist(&mut self, mode: PersistMode) -> std::io::Result<()> {
        log::trace!(
            "Persisting journal at {} with mode={mode:?}",
            self.path.display(),
        );

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_journal_persist()?;

        if self.is_buffer_dirty {
            self.file.flush().inspect_err(|e| {
                log::error!(
                    "Failed to flush journal IO buffers at {}: {e:?}",
                    self.path.display(),
                );
            })?;
            self.is_buffer_dirty = false;
        }

        match mode {
            PersistMode::SyncAll => self.file.get_mut().sync_all().inspect_err(|e| {
                log::error!(
                    "Failed to fsync journal file at {}: {e:?}",
                    self.path.display(),
                );
            }),
            PersistMode::SyncData => self.file.get_mut().sync_data().inspect_err(|e| {
                log::error!(
                    "Failed to fsyncdata journal file at {}: {e:?}",
                    self.path.display(),
                );
            }),
            PersistMode::Buffer => Ok(()),
        }
    }
}
