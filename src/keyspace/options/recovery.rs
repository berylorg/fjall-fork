// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::CreateOptions;
use crate::{
    config::{
        BlockSizePolicy, CompressionPolicy, FilterPolicy, HashRatioPolicy, PinningPolicy,
        RestartIntervalPolicy,
    },
    keyspace::config::DecodeConfig,
};
use lsm_tree::{CompressionType, KvSeparationOptions};
use std::{mem::size_of, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u64)]
pub(crate) enum StoredConfigField {
    CompactionStrategy = 1_u64 << 0,
    DataBlockCompressionPolicy = 1_u64 << 1,
    DataBlockHashRatioPolicy = 1_u64 << 2,
    DataBlockRestartIntervalPolicy = 1_u64 << 3,
    DataBlockSizePolicy = 1_u64 << 4,
    ExpectPointReadHits = 1_u64 << 5,
    FilterBlockPartitioningPolicy = 1_u64 << 6,
    FilterBlockPinningPolicy = 1_u64 << 7,
    FilterPolicy = 1_u64 << 8,
    IndexBlockCompressionPolicy = 1_u64 << 9,
    IndexBlockPartitioningPolicy = 1_u64 << 10,
    IndexBlockPinningPolicy = 1_u64 << 11,
    IndexBlockRestartIntervalPolicy = 1_u64 << 12,
    LevelCount = 1_u64 << 13,
    ManualJournalPersist = 1_u64 << 14,
    MaxMemtableSize = 1_u64 << 15,
    Version = 1_u64 << 16,
    LeveledL0Threshold = 1_u64 << 17,
    LeveledLevelRatioPolicy = 1_u64 << 18,
    LeveledTargetSize = 1_u64 << 19,
    FifoLimit = 1_u64 << 20,
    FifoTtl = 1_u64 << 21,
    FifoTtlSeconds = 1_u64 << 22,
    Blob = 1_u64 << 23,
    BlobAgeCutoff = 1_u64 << 24,
    BlobCompression = 1_u64 << 25,
    BlobFileTargetSize = 1_u64 << 26,
    BlobSeparationThreshold = 1_u64 << 27,
    BlobStalenessThreshold = 1_u64 << 28,
}

impl StoredConfigField {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "blob" => Some(Self::Blob),
            "blob_age_cutoff" => Some(Self::BlobAgeCutoff),
            "blob_compression" => Some(Self::BlobCompression),
            "blob_file_target_size" => Some(Self::BlobFileTargetSize),
            "blob_separation_threshold" => Some(Self::BlobSeparationThreshold),
            "blob_staleness_threshold" => Some(Self::BlobStalenessThreshold),
            "compaction_strategy" => Some(Self::CompactionStrategy),
            "data_block_compression_policy" => Some(Self::DataBlockCompressionPolicy),
            "data_block_hash_ratio_policy" => Some(Self::DataBlockHashRatioPolicy),
            "data_block_restart_interval_policy" => Some(Self::DataBlockRestartIntervalPolicy),
            "data_block_size_policy" => Some(Self::DataBlockSizePolicy),
            "expect_point_read_hits" => Some(Self::ExpectPointReadHits),
            "fifo_limit" => Some(Self::FifoLimit),
            "fifo_ttl" => Some(Self::FifoTtl),
            "fifo_ttl_seconds" => Some(Self::FifoTtlSeconds),
            "filter_block_partitioning_policy" => Some(Self::FilterBlockPartitioningPolicy),
            "filter_block_pinning_policy" => Some(Self::FilterBlockPinningPolicy),
            "filter_policy" => Some(Self::FilterPolicy),
            "index_block_compression_policy" => Some(Self::IndexBlockCompressionPolicy),
            "index_block_partitioning_policy" => Some(Self::IndexBlockPartitioningPolicy),
            "index_block_pinning_policy" => Some(Self::IndexBlockPinningPolicy),
            "index_block_restart_interval_policy" => Some(Self::IndexBlockRestartIntervalPolicy),
            "level_count" => Some(Self::LevelCount),
            "leveled_l0_threshold" => Some(Self::LeveledL0Threshold),
            "leveled_level_ratio_policy" => Some(Self::LeveledLevelRatioPolicy),
            "leveled_target_size" => Some(Self::LeveledTargetSize),
            "manual_journal_persist" => Some(Self::ManualJournalPersist),
            "max_memtable_size" => Some(Self::MaxMemtableSize),
            "version" => Some(Self::Version),
            _ => None,
        }
    }
}

const STORED_CONFIG_FIELD_COUNT: u32 = 29;
const _: () = assert!(STORED_CONFIG_FIELD_COUNT <= u64::BITS);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StoredConfigFields(u64);

impl StoredConfigFields {
    pub(crate) const fn empty() -> Self {
        Self(0)
    }

    pub(crate) fn insert(&mut self, field: StoredConfigField) -> bool {
        let bit = field as u64;
        let first_insertion = self.0 & bit == 0;
        self.0 |= bit;
        first_insertion
    }

    fn base() -> Self {
        let mut fields = Self::empty();
        for field in [
            StoredConfigField::CompactionStrategy,
            StoredConfigField::DataBlockCompressionPolicy,
            StoredConfigField::DataBlockHashRatioPolicy,
            StoredConfigField::DataBlockRestartIntervalPolicy,
            StoredConfigField::DataBlockSizePolicy,
            StoredConfigField::ExpectPointReadHits,
            StoredConfigField::FilterBlockPartitioningPolicy,
            StoredConfigField::FilterBlockPinningPolicy,
            StoredConfigField::FilterPolicy,
            StoredConfigField::IndexBlockCompressionPolicy,
            StoredConfigField::IndexBlockPartitioningPolicy,
            StoredConfigField::IndexBlockPinningPolicy,
            StoredConfigField::IndexBlockRestartIntervalPolicy,
            StoredConfigField::LevelCount,
            StoredConfigField::ManualJournalPersist,
            StoredConfigField::MaxMemtableSize,
            StoredConfigField::Version,
        ] {
            fields.insert(field);
        }
        fields
    }

    fn insert_leveled(&mut self) {
        self.insert(StoredConfigField::LeveledL0Threshold);
        self.insert(StoredConfigField::LeveledLevelRatioPolicy);
        self.insert(StoredConfigField::LeveledTargetSize);
    }

    fn insert_fifo(&mut self) {
        self.insert(StoredConfigField::FifoLimit);
        self.insert(StoredConfigField::FifoTtl);
        self.insert(StoredConfigField::FifoTtlSeconds);
    }

    fn insert_blob(&mut self) {
        self.insert(StoredConfigField::Blob);
        self.insert(StoredConfigField::BlobAgeCutoff);
        self.insert(StoredConfigField::BlobCompression);
        self.insert(StoredConfigField::BlobFileTargetSize);
        self.insert(StoredConfigField::BlobSeparationThreshold);
        self.insert(StoredConfigField::BlobStalenessThreshold);
    }

    pub(crate) fn expected_for_persisted(
        compaction_strategy: &[u8],
        blob: Option<&[u8]>,
    ) -> crate::Result<Self> {
        let mut fields = Self::base();
        if compaction_strategy == lsm_tree::compaction::LEVELED_COMPACTION_NAME.as_bytes() {
            fields.insert_leveled();
        } else if compaction_strategy == lsm_tree::compaction::FIFO_COMPACTION_NAME.as_bytes() {
            fields.insert_fifo();
        } else {
            return Err(crate::Error::unrecoverable());
        }

        match blob {
            None => {}
            Some([1]) => fields.insert_blob(),
            Some(_) => return Err(crate::Error::unrecoverable()),
        }
        Ok(fields)
    }
}

fn required_config(
    get_config: &mut impl FnMut(&str) -> crate::Result<Option<lsm_tree::UserValue>>,
    name: &str,
) -> crate::Result<lsm_tree::UserValue> {
    get_config(name)?.ok_or(crate::Error::unrecoverable())
}

fn decode_stored_bool(value: &[u8]) -> crate::Result<bool> {
    match value {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(crate::Error::unrecoverable()),
    }
}

fn decode_stored_array<const N: usize>(value: &[u8]) -> crate::Result<[u8; N]> {
    value.try_into().map_err(|_| crate::Error::unrecoverable())
}

fn decode_stored_u8(value: &[u8]) -> crate::Result<u8> {
    Ok(u8::from_le_bytes(decode_stored_array(value)?))
}

fn decode_stored_u32(value: &[u8]) -> crate::Result<u32> {
    Ok(u32::from_le_bytes(decode_stored_array(value)?))
}

fn decode_stored_u64(value: &[u8]) -> crate::Result<u64> {
    Ok(u64::from_le_bytes(decode_stored_array(value)?))
}

fn decode_stored_f32(value: &[u8]) -> crate::Result<f32> {
    Ok(f32::from_le_bytes(decode_stored_array(value)?))
}

fn decode_stored_compression(value: &[u8]) -> crate::Result<CompressionType> {
    match value {
        [0] => Ok(CompressionType::None),
        #[cfg(feature = "lz4")]
        [1] => Ok(CompressionType::Lz4),
        _ => Err(crate::Error::unrecoverable()),
    }
}

fn validate_closed_unit_ratio(value: f32) -> crate::Result<f32> {
    if value.is_finite() && (0.0..=1.0).contains(&value) {
        Ok(value)
    } else {
        Err(crate::Error::unrecoverable())
    }
}

fn decode_leveled_ratio_policy(value: &[u8]) -> crate::Result<Vec<f32>> {
    let (item_count, payload) = value.split_first().ok_or(crate::Error::unrecoverable())?;
    if *item_count == 0 {
        return Err(crate::Error::unrecoverable());
    }

    let item_count = usize::from(*item_count);
    let expected_len = item_count
        .checked_mul(size_of::<f32>())
        .ok_or(crate::Error::unrecoverable())?;
    if payload.len() != expected_len {
        return Err(crate::Error::unrecoverable());
    }

    let mut ratios = Vec::with_capacity(item_count);
    for encoded in payload.chunks_exact(size_of::<f32>()) {
        let ratio = decode_stored_f32(encoded)?;
        if !ratio.is_finite() || ratio <= 0.0 {
            return Err(crate::Error::unrecoverable());
        }
        ratios.push(ratio);
    }
    Ok(ratios)
}

impl CreateOptions {
    pub(crate) fn expected_stored_fields(&self) -> StoredConfigFields {
        let mut fields = StoredConfigFields::base();
        let strategy_name = self.compaction_strategy.get_name();
        if strategy_name == lsm_tree::compaction::LEVELED_COMPACTION_NAME {
            fields.insert_leveled();
        } else if strategy_name == lsm_tree::compaction::FIFO_COMPACTION_NAME {
            fields.insert_fifo();
        }

        if self.kv_separation_opts.is_some() {
            fields.insert_blob();
        }

        fields
    }

    #[expect(clippy::too_many_lines)]
    pub(crate) fn from_kvs(
        mut get_config: impl FnMut(&str) -> crate::Result<Option<lsm_tree::UserValue>>,
    ) -> crate::Result<Self> {
        let blob = get_config("blob")?;
        let version = required_config(&mut get_config, "version")?;
        if version.as_ref() != [3] {
            return Err(crate::Error::unrecoverable());
        }
        let level_count = required_config(&mut get_config, "level_count")?;
        if level_count.as_ref() != [7] {
            return Err(crate::Error::unrecoverable());
        }

        let data_block_compression_policy =
            required_config(&mut get_config, "data_block_compression_policy")?;
        let data_block_compression_policy =
            CompressionPolicy::decode(&data_block_compression_policy)?;

        let index_block_compression_policy =
            required_config(&mut get_config, "index_block_compression_policy")?;
        let index_block_compression_policy =
            CompressionPolicy::decode(&index_block_compression_policy)?;

        let data_block_size_policy = required_config(&mut get_config, "data_block_size_policy")?;
        let data_block_size_policy = BlockSizePolicy::decode(&data_block_size_policy)?;

        let filter_block_partitioning_policy =
            required_config(&mut get_config, "filter_block_partitioning_policy")?;
        let filter_block_partitioning_policy =
            PinningPolicy::decode(&filter_block_partitioning_policy)?;

        let index_block_partitioning_policy =
            required_config(&mut get_config, "index_block_partitioning_policy")?;
        let index_block_partitioning_policy =
            PinningPolicy::decode(&index_block_partitioning_policy)?;

        let filter_block_pinning_policy =
            required_config(&mut get_config, "filter_block_pinning_policy")?;
        let filter_block_pinning_policy = PinningPolicy::decode(&filter_block_pinning_policy)?;

        let index_block_pinning_policy =
            required_config(&mut get_config, "index_block_pinning_policy")?;
        let index_block_pinning_policy = PinningPolicy::decode(&index_block_pinning_policy)?;

        let data_block_restart_interval_policy =
            required_config(&mut get_config, "data_block_restart_interval_policy")?;
        let data_block_restart_interval_policy =
            RestartIntervalPolicy::decode(&data_block_restart_interval_policy)?;

        let index_block_restart_interval_policy =
            required_config(&mut get_config, "index_block_restart_interval_policy")?;
        let index_block_restart_interval_policy =
            RestartIntervalPolicy::decode(&index_block_restart_interval_policy)?;

        let data_block_hash_ratio_policy =
            required_config(&mut get_config, "data_block_hash_ratio_policy")?;
        let data_block_hash_ratio_policy = HashRatioPolicy::decode(&data_block_hash_ratio_policy)?;

        let expect_point_read_hits = required_config(&mut get_config, "expect_point_read_hits")?;
        let expect_point_read_hits = decode_stored_bool(&expect_point_read_hits)?;

        let filter_policy = required_config(&mut get_config, "filter_policy")?;
        let filter_policy = FilterPolicy::decode(&filter_policy)?;

        let has_blob = blob
            .as_deref()
            .map(decode_stored_bool)
            .transpose()?
            .unwrap_or(false);
        let blob_opts = has_blob.then(|| {
            let blob_age_cutoff = required_config(&mut get_config, "blob_age_cutoff")?;
            let blob_age_cutoff = validate_closed_unit_ratio(decode_stored_f32(&blob_age_cutoff)?)?;

            let blob_compression = required_config(&mut get_config, "blob_compression")?;
            let blob_compression = decode_stored_compression(&blob_compression)?;

            let file_target_size = required_config(&mut get_config, "blob_file_target_size")?;
            let file_target_size = decode_stored_u64(&file_target_size)?;

            let separation_threshold =
                required_config(&mut get_config, "blob_separation_threshold")?;
            let separation_threshold = decode_stored_u32(&separation_threshold)?;

            let staleness_threshold = required_config(&mut get_config, "blob_staleness_threshold")?;
            let staleness_threshold =
                validate_closed_unit_ratio(decode_stored_f32(&staleness_threshold)?)?;

            Ok::<_, crate::Error>(KvSeparationOptions {
                compression: blob_compression,
                file_target_size,
                separation_threshold,
                staleness_threshold,
                age_cutoff: blob_age_cutoff,
            })
        });

        let compaction_strategy_name = required_config(&mut get_config, "compaction_strategy")?;
        let compaction_strategy_name = std::str::from_utf8(&compaction_strategy_name)
            .map_err(|_| crate::Error::unrecoverable())?;

        let compaction_strategy = match compaction_strategy_name {
            lsm_tree::compaction::LEVELED_COMPACTION_NAME => {
                let l0_threshold = required_config(&mut get_config, "leveled_l0_threshold")?;
                let l0_threshold = decode_stored_u8(&l0_threshold)?;
                if l0_threshold == 0 {
                    return Err(crate::Error::unrecoverable());
                }

                let target_size = required_config(&mut get_config, "leveled_target_size")?;
                let target_size = decode_stored_u64(&target_size)?;

                let level_ratio_policy =
                    required_config(&mut get_config, "leveled_level_ratio_policy")?;
                let level_ratio_policy = decode_leveled_ratio_policy(&level_ratio_policy)?;

                Arc::new(
                    crate::compaction::Leveled::default()
                        .with_l0_threshold(l0_threshold)
                        .with_table_target_size(target_size)
                        .with_level_ratio_policy(level_ratio_policy),
                ) as Arc<dyn lsm_tree::compaction::CompactionStrategy + Send + Sync>
            }
            lsm_tree::compaction::FIFO_COMPACTION_NAME => {
                let fifo_limit = required_config(&mut get_config, "fifo_limit")?;
                let fifo_limit = decode_stored_u64(&fifo_limit)?;

                let has_ttl = required_config(&mut get_config, "fifo_ttl")?;
                let has_ttl = decode_stored_bool(&has_ttl)?;

                let fifo_ttl_seconds = required_config(&mut get_config, "fifo_ttl_seconds")?;
                let ttl_seconds = if has_ttl {
                    Some(decode_stored_u64(&fifo_ttl_seconds)?)
                } else if fifo_ttl_seconds.as_ref() == [0; size_of::<u64>()] {
                    None
                } else {
                    return Err(crate::Error::unrecoverable());
                };

                Arc::new(crate::compaction::Fifo::new(fifo_limit, ttl_seconds))
            }
            _ => return Err(crate::Error::unrecoverable()),
        };

        let manual_journal_persist = required_config(&mut get_config, "manual_journal_persist")?;
        let manual_journal_persist = decode_stored_bool(&manual_journal_persist)?;
        if manual_journal_persist {
            return Err(crate::Error::unrecoverable());
        }

        let max_memtable_size = required_config(&mut get_config, "max_memtable_size")?;
        let max_memtable_size = decode_stored_u64(&max_memtable_size)?;

        Ok(Self {
            data_block_hash_ratio_policy,
            filter_block_partitioning_policy,
            index_block_partitioning_policy,
            filter_block_pinning_policy,
            index_block_pinning_policy,
            data_block_compression_policy,
            index_block_compression_policy,
            data_block_size_policy,
            data_block_restart_interval_policy,
            index_block_restart_interval_policy,
            expect_point_read_hits,
            filter_policy,
            level_count: 7,
            max_memtable_size,
            compaction_strategy,
            kv_separation_opts: blob_opts.transpose()?,
        })
    }
}
