// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

pub(crate) mod recovery;

use crate::{
    config::{
        BlockSizePolicy, BloomConstructionPolicy, CompressionPolicy, FilterPolicy,
        FilterPolicyEntry, HashRatioPolicy, PartitioningPolicy, PinningPolicy,
        RestartIntervalPolicy,
    },
    keyspace::InternalKeyspaceId,
    meta_keyspace::encode_config_key,
};
use lsm_tree::{CompressionType, KvPair, KvSeparationOptions};
use std::sync::Arc;

const FIXED_BLOB_FILE_TARGET_SIZE: u64 = 64 * 1_024 * 1_024;
const FIXED_BLOB_SEPARATION_THRESHOLD: u32 = 1_024;
const FIXED_BLOB_STALENESS_THRESHOLD: f32 = 0.25;
const FIXED_BLOB_AGE_CUTOFF: f32 = 0.25;

#[cfg(feature = "lz4")]
const FIXED_BLOB_COMPRESSION: CompressionType = CompressionType::Lz4;
#[cfg(not(feature = "lz4"))]
const FIXED_BLOB_COMPRESSION: CompressionType = CompressionType::None;

fn fixed_kv_separation_options() -> KvSeparationOptions {
    KvSeparationOptions {
        compression: FIXED_BLOB_COMPRESSION,
        file_target_size: FIXED_BLOB_FILE_TARGET_SIZE,
        separation_threshold: FIXED_BLOB_SEPARATION_THRESHOLD,
        staleness_threshold: FIXED_BLOB_STALENESS_THRESHOLD,
        age_cutoff: FIXED_BLOB_AGE_CUTOFF,
    }
}

/// Persisted fixed application-tree configuration.
#[expect(clippy::module_name_repetitions)]
#[derive(Clone)]
pub(crate) struct CreateOptions {
    /// Number of levels of the LSM tree (depth of tree).
    pub(crate) level_count: u8,

    /// Maximum size of this keyspace's memtable - can be changed during runtime
    pub(crate) max_memtable_size: u64,

    /// Data block hash ratio
    #[doc(hidden)]
    pub(crate) data_block_hash_ratio_policy: HashRatioPolicy,

    /// Block size of data blocks.
    #[doc(hidden)]
    pub(crate) data_block_size_policy: BlockSizePolicy,

    #[doc(hidden)]
    pub(crate) data_block_restart_interval_policy: RestartIntervalPolicy,

    #[doc(hidden)]
    pub(crate) index_block_restart_interval_policy: RestartIntervalPolicy,

    #[doc(hidden)]
    pub(crate) index_block_pinning_policy: PinningPolicy,

    #[doc(hidden)]
    pub(crate) filter_block_pinning_policy: PinningPolicy,

    #[doc(hidden)]
    pub(crate) filter_block_partitioning_policy: PartitioningPolicy,

    #[doc(hidden)]
    pub(crate) index_block_partitioning_policy: PartitioningPolicy,

    /// If `true`, the last level will not build filters, reducing the filter size of a database
    /// by ~90% typically.
    #[doc(hidden)]
    pub(crate) expect_point_read_hits: bool,

    /// Filter construction policy.
    #[doc(hidden)]
    pub(crate) filter_policy: FilterPolicy,

    /// Compression to use for data blocks.
    #[doc(hidden)]
    pub(crate) data_block_compression_policy: CompressionPolicy,

    /// Compression to use for index blocks.
    #[doc(hidden)]
    pub(crate) index_block_compression_policy: CompressionPolicy,

    #[doc(hidden)]
    pub(crate) compaction_strategy: Arc<dyn lsm_tree::compaction::CompactionStrategy + Send + Sync>,

    #[doc(hidden)]
    pub(crate) kv_separation_opts: Option<KvSeparationOptions>,
}

impl Default for CreateOptions {
    fn default() -> Self {
        Self {
            max_memtable_size: /* 64 MiB */ 64 * 1_024 * 1_024,

            data_block_hash_ratio_policy: HashRatioPolicy::all(0.0),

            data_block_size_policy: BlockSizePolicy::all(/* 4 KiB */ 4 * 1_024),

            data_block_restart_interval_policy:  RestartIntervalPolicy::new([10, 16]),
            index_block_restart_interval_policy:  RestartIntervalPolicy::all(1),

            index_block_pinning_policy: PinningPolicy::new([true, true, false]),
            filter_block_pinning_policy: PinningPolicy::new([true, false]),

            index_block_partitioning_policy: PartitioningPolicy::new([false, false, false, true]),
            filter_block_partitioning_policy: PartitioningPolicy::new([false, false, false, true]),

            expect_point_read_hits: false,

            filter_policy: FilterPolicy::new([
                FilterPolicyEntry::Bloom(BloomConstructionPolicy::FalsePositiveRate(0.0001)),
                FilterPolicyEntry::Bloom(BloomConstructionPolicy::BitsPerKey(10.0)),
            ]),

            level_count: lsm_tree::DEFAULT_LEVEL_COUNT,

            #[cfg(feature = "lz4")]
            data_block_compression_policy: CompressionPolicy::new([CompressionType::None, CompressionType::None, CompressionType::Lz4]),

            #[cfg(not(feature = "lz4"))]
            data_block_compression_policy: CompressionPolicy::new(&[CompressionType::None]),

            index_block_compression_policy: CompressionPolicy::all(CompressionType::None),

            compaction_strategy: Arc::new(
                crate::compaction::Leveled::default()
            ),

            kv_separation_opts: Some(fixed_kv_separation_options()),
        }
    }
}

macro_rules! policy {
    ($keyspace_id:expr, $name:expr, $field:expr) => {{
        let key = encode_config_key($keyspace_id, $name);
        (key.into(), $field.encode())
    }};
}

impl CreateOptions {
    pub(crate) fn validate_storage_policy(
        &self,
        storage_policy: crate::StoragePolicy,
    ) -> crate::Result<()> {
        let Some(blob) = &self.kv_separation_opts else {
            return Ok(());
        };

        let tree = storage_policy.tree_limits();
        let values = tree.separated_value_limits();
        if values.max_decoded_bytes() < blob.separation_threshold {
            return Err(crate::Error::invalid_storage_policy(
                "separated-value threshold exceeds the decoded output limit",
            ));
        }
        if blob.compression == CompressionType::None
            && values.max_encoded_bytes() < blob.separation_threshold
        {
            return Err(crate::Error::invalid_storage_policy(
                "uncompressed separated-value threshold exceeds the encoded output limit",
            ));
        }

        let topology = tree.retained_topology_limits();
        if topology.max_blob_file_records() == 0 {
            return Err(crate::Error::invalid_storage_policy(
                "key-value separation requires one retained blob-file record",
            ));
        }
        if topology.max_fragmentation_records() == 0 {
            return Err(crate::Error::invalid_storage_policy(
                "key-value separation requires one retained fragmentation record",
            ));
        }
        Ok(())
    }

    #[expect(clippy::too_many_lines)]
    pub(crate) fn encode_kvs(&self, keyspace_id: InternalKeyspaceId) -> Vec<KvPair> {
        use crate::keyspace::config::EncodeConfig;

        let mut kvs = vec![
            {
                let key = encode_config_key(keyspace_id, "compaction_strategy");
                (key, self.compaction_strategy.get_name().into())
            },
            policy!(
                keyspace_id,
                "data_block_compression_policy",
                self.data_block_compression_policy
            ),
            policy!(
                keyspace_id,
                "data_block_hash_ratio_policy",
                self.data_block_hash_ratio_policy
            ),
            policy!(
                keyspace_id,
                "data_block_restart_interval_policy",
                self.data_block_restart_interval_policy
            ),
            policy!(
                keyspace_id,
                "data_block_size_policy",
                self.data_block_size_policy
            ),
            {
                let key = encode_config_key(keyspace_id, "expect_point_read_hits");

                let value = (if self.expect_point_read_hits {
                    [1u8]
                } else {
                    [0u8]
                })
                .into();

                (key, value)
            },
            policy!(
                keyspace_id,
                "filter_block_partitioning_policy",
                self.filter_block_partitioning_policy
            ),
            policy!(
                keyspace_id,
                "filter_block_pinning_policy",
                self.filter_block_pinning_policy
            ),
            policy!(keyspace_id, "filter_policy", self.filter_policy),
            policy!(
                keyspace_id,
                "index_block_compression_policy",
                self.index_block_compression_policy
            ),
            policy!(
                keyspace_id,
                "index_block_partitioning_policy",
                self.index_block_partitioning_policy
            ),
            policy!(
                keyspace_id,
                "index_block_pinning_policy",
                self.index_block_pinning_policy
            ),
            policy!(
                keyspace_id,
                "index_block_restart_interval_policy",
                self.index_block_restart_interval_policy
            ),
            {
                let key = encode_config_key(keyspace_id, "level_count");
                (key, [self.level_count].into())
            },
            {
                let key = encode_config_key(keyspace_id, "manual_journal_persist");
                (key, [0_u8].into())
            },
            {
                let key = encode_config_key(keyspace_id, "max_memtable_size");
                (key, self.max_memtable_size.to_le_bytes().into())
            },
            {
                let key = encode_config_key(keyspace_id, "version");
                (key, [3u8].into())
            },
        ];

        match self.compaction_strategy.get_name() {
            "LeveledCompaction" | "FifoCompaction" => {
                kvs.extend(
                    self.compaction_strategy
                        .get_config()
                        .into_iter()
                        .map(|(k, v)| (encode_config_key(keyspace_id, k), v)),
                );
            }
            name => {
                panic!("Invalid/unsupported compaction strategy: {name:?}");
            }
        }

        if let Some(blob_opts) = &self.kv_separation_opts {
            kvs.extend([
                {
                    let key = encode_config_key(keyspace_id, "blob");
                    (key, [1u8].into())
                },
                {
                    let key = encode_config_key(keyspace_id, "blob_age_cutoff");
                    (key, blob_opts.age_cutoff.to_le_bytes().into())
                },
                {
                    use lsm_tree::coding::Encode;

                    let key = encode_config_key(keyspace_id, "blob_compression");
                    (key, blob_opts.compression.encode_into_vec().into())
                },
                {
                    let key = encode_config_key(keyspace_id, "blob_file_target_size");
                    (key, blob_opts.file_target_size.to_le_bytes().into())
                },
                {
                    let key = encode_config_key(keyspace_id, "blob_separation_threshold");
                    (key, blob_opts.separation_threshold.to_le_bytes().into())
                },
                {
                    let key = encode_config_key(keyspace_id, "blob_staleness_threshold");
                    (key, blob_opts.staleness_threshold.to_le_bytes().into())
                },
            ]);
        }

        kvs
    }

    pub(crate) fn validate_fixed_format(&self) -> crate::Result<()> {
        if self.encode_kvs(0) == Self::default().encode_kvs(0) {
            Ok(())
        } else {
            Err(crate::Error::unrecoverable())
        }
    }
}
