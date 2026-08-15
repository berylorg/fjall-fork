// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::StoragePolicy;
use lsm_tree::{Cache, CompressionType, DescriptorTable, MemtableResidency};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

pub(crate) const MAINTENANCE_WORKER_COUNT: usize = 2;

/// Global database configuration
pub struct Config {
    /// Base path of database
    pub(crate) path: PathBuf,

    /// Immutable bounded-storage policy shared by every tree in the database.
    pub(crate) storage_policy: StoragePolicy,

    /// Shared physical owner for metadata and application memtable records.
    pub(crate) memtable_residency: MemtableResidency,

    pub(crate) cache: Arc<Cache>,

    /// Descriptor table that will be shared between keyspaces
    pub(crate) descriptor_table: Option<Arc<DescriptorTable>>,

    /// Fixed rotation threshold for accumulated journal bytes.
    pub(crate) max_journaling_size_in_bytes: u64,

    #[cfg(any(test, feature = "test-faults"))]
    pub(crate) suppress_maintenance_workers_for_test: bool,

    pub(crate) journal_compression_type: CompressionType,

    pub(crate) journal_compression_threshold: usize,
}

fn get_open_file_limit() -> usize {
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    return 900;

    #[cfg(target_os = "windows")]
    return 400;

    #[cfg(target_os = "macos")]
    return 150;
}

impl Config {
    /// Creates a checked, single-use database configuration.
    ///
    /// The storage policy is validated before the path is examined. `path` must already be
    /// absolute; this constructor never resolves a relative path through process-global state.
    ///
    /// # Errors
    ///
    /// Returns a configuration-class error when the path is relative or the supplied storage
    /// policy is invalid. Inspect [`crate::Error::class`] for the stable public classification;
    /// configuration failures do not carry a commit state.
    pub fn new(storage_policy: StoragePolicy, path: &Path) -> crate::Result<Self> {
        storage_policy.validate()?;
        if !path.is_absolute() {
            return Err(crate::Error::database_path_not_absolute());
        }

        let config = Self {
            path: path.to_path_buf(),
            storage_policy,
            memtable_residency: MemtableResidency::new(
                storage_policy.retained_memtable_payload_bytes(),
                storage_policy.retained_memtable_record_count(),
            ),
            descriptor_table: Some(Arc::new(DescriptorTable::new(get_open_file_limit()))),
            max_journaling_size_in_bytes: /* 512 MiB */ 512 * 1_024 * 1_024,
            #[cfg(any(test, feature = "test-faults"))]
            suppress_maintenance_workers_for_test: false,

            #[cfg(not(feature = "lz4"))]
            journal_compression_type: CompressionType::None,

            #[cfg(feature = "lz4")]
            journal_compression_type: CompressionType::Lz4,

            journal_compression_threshold: 4_096,

            cache: Arc::new(Cache::with_capacity_bytes(
                storage_policy
                    .database_limits()
                    .shared_block_cache_bytes(),
            )),
        };
        config.validate()?;
        Ok(config)
    }

    pub(crate) fn validate(&self) -> crate::Result<()> {
        self.storage_policy.validate()?;
        crate::meta_keyspace::validate_output_configuration(self)?;
        Ok(())
    }

    pub(crate) const fn maintenance_worker_count(&self) -> usize {
        MAINTENANCE_WORKER_COUNT
    }

    pub(crate) fn maintenance_workers_enabled(&self) -> bool {
        #[cfg(any(test, feature = "test-faults"))]
        if self.suppress_maintenance_workers_for_test {
            return false;
        }

        true
    }
}
