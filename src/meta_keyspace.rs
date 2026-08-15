// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    keyspace::InternalKeyspaceId, snapshot_tracker::SnapshotTracker, stats::Stats, Keyspace,
};
use lsm_tree::{AbstractTree, AnyIngestion, AnyTree, SeqNo, SequenceNumberCounter, UserValue};
use std::{path::PathBuf, sync::atomic::Ordering::Relaxed, time::Instant};

pub(crate) enum CatalogPublicationOutcome {
    Durable,
    Committed(crate::Error),
}

pub fn encode_config_key(
    keyspace_id: InternalKeyspaceId,
    name: impl AsRef<[u8]>,
) -> crate::UserKey {
    let mut key: Vec<u8> =
        Vec::with_capacity(std::mem::size_of::<InternalKeyspaceId>() + 1 + name.as_ref().len());
    key.push(b'c');
    key.extend(keyspace_id.to_be_bytes());
    key.extend(name.as_ref());
    key.into()
}

pub(crate) fn tree_config(
    config: &crate::Config,
    path: PathBuf,
    seqno: SequenceNumberCounter,
    visible_seqno: SequenceNumberCounter,
) -> lsm_tree::Config {
    lsm_tree::Config::new(
        config.storage_policy.read_limits(),
        config.memtable_residency.clone(),
        path,
        seqno,
        visible_seqno,
    )
    .use_cache(config.cache.clone())
    .use_descriptor_table(config.descriptor_table.clone())
    .expect_point_read_hits(true)
    .data_block_size_policy(crate::config::BlockSizePolicy::all(4_096))
    .data_block_hash_ratio_policy(crate::config::HashRatioPolicy::all(8.0))
    .data_block_compression_policy(crate::config::CompressionPolicy::disabled())
    .data_block_restart_interval_policy(crate::config::RestartIntervalPolicy::all(1))
    .index_block_compression_policy(crate::config::CompressionPolicy::disabled())
    .filter_policy(crate::config::FilterPolicy::new([
        lsm_tree::config::FilterPolicyEntry::Bloom(
            lsm_tree::config::BloomConstructionPolicy::FalsePositiveRate(0.0001),
        ),
        lsm_tree::config::FilterPolicyEntry::Bloom(
            lsm_tree::config::BloomConstructionPolicy::FalsePositiveRate(0.01),
        ),
    ]))
}

pub(crate) fn validate_output_configuration(config: &crate::Config) -> crate::Result<()> {
    tree_config(
        config,
        config.path.clone(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .validate_output_configuration()
    .map_err(crate::Error::from_storage_read)
}

/// The meta keyspace keeps mappings of keyspace names to their internal IDs and configurations
///
/// The meta keyspace is always keyspace #0.
#[derive(Clone)]
pub struct MetaKeyspace {
    inner: AnyTree,
}

impl MetaKeyspace {
    pub(crate) fn new(inner: AnyTree) -> Self {
        Self { inner }
    }

    fn finish_publication(
        ingestion: AnyIngestion<'_>,
        gc_watermark: SeqNo,
    ) -> crate::Result<CatalogPublicationOutcome> {
        match ingestion.finish_on_empty_memtables(gc_watermark) {
            Ok(_) => Ok(CatalogPublicationOutcome::Durable),
            Err(error @ lsm_tree::Error::IngestionDurabilityAfterCommit { .. }) => Ok(
                CatalogPublicationOutcome::Committed(crate::Error::from_storage_with_commit_state(
                    error,
                    crate::CommitState::Committed,
                )),
            ),
            Err(error) => Err(crate::Error::from_storage_mutation(error)),
        }
    }

    pub(crate) fn publication_source_requirement(&self) -> crate::Result<u64> {
        if !self.inner.active_memtable().is_empty() || self.inner.sealed_memtable_count() != 0 {
            return Err(crate::Error::unrecoverable());
        }

        self.persisted_run_count()?
            .checked_add(2)
            .ok_or(crate::Error::unrecoverable())
    }

    pub(crate) fn publication_l0_run_requirement(&self) -> crate::Result<u64> {
        let version = self.inner.current_version();
        let l0 = version
            .iter_levels()
            .next()
            .ok_or(crate::Error::unrecoverable())?;
        u64::try_from(l0.run_count())
            .map_err(|_| crate::Error::unrecoverable())?
            .checked_add(1)
            .ok_or(crate::Error::unrecoverable())
    }

    pub(crate) fn publication_headroom_available(
        &self,
        max_merge_sources: u32,
    ) -> crate::Result<bool> {
        Ok(
            self.publication_source_requirement()? <= u64::from(max_merge_sources)
                && self.publication_l0_run_requirement()? <= u64::from(u8::MAX),
        )
    }

    pub(crate) fn has_compaction_debt(&self) -> crate::Result<bool> {
        Ok(self.persisted_run_count()? > 1)
    }

    pub(crate) fn run_compaction(
        &self,
        snapshot_tracker: &SnapshotTracker,
        stats: &Stats,
    ) -> crate::Result<()> {
        if !self.has_compaction_debt()? {
            return Ok(());
        }

        stats.active_compaction_count.fetch_add(1, Relaxed);
        let start = Instant::now();
        let result = self
            .inner
            .major_compact(u64::MAX, snapshot_tracker.get_seqno_safe_to_gc())
            .map_err(crate::Error::from_storage_mutation);
        stats.active_compaction_count.fetch_sub(1, Relaxed);

        result?;

        #[expect(clippy::cast_possible_truncation)]
        stats
            .time_compacting
            .fetch_add(start.elapsed().as_micros() as u64, Relaxed);
        stats.compactions_completed.fetch_add(1, Relaxed);
        Ok(())
    }

    pub(crate) fn persisted_run_count(&self) -> crate::Result<u64> {
        self.inner
            .current_version()
            .iter_levels()
            .try_fold(0u64, |count, level| {
                count
                    .checked_add(
                        u64::try_from(level.run_count())
                            .map_err(|_| crate::Error::unrecoverable())?,
                    )
                    .ok_or(crate::Error::unrecoverable())
            })
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn l0_run_count(&self) -> crate::Result<u64> {
        let version = self.inner.current_version();
        let l0 = version
            .iter_levels()
            .next()
            .ok_or(crate::Error::unrecoverable())?;
        u64::try_from(l0.run_count()).map_err(|_| crate::Error::unrecoverable())
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn table_count(&self) -> crate::Result<u64> {
        u64::try_from(self.inner.current_version().table_count())
            .map_err(|_| crate::Error::unrecoverable())
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn persist_withdrawn_inline_format(
        &self,
        keyspace_id: InternalKeyspaceId,
        snapshot_tracker: &SnapshotTracker,
    ) -> crate::Result<()> {
        const SEPARATION_FIELDS: [&str; 6] = [
            "blob",
            "blob_age_cutoff",
            "blob_compression",
            "blob_file_target_size",
            "blob_separation_threshold",
            "blob_staleness_threshold",
        ];

        let mut ingestion = self
            .inner
            .ingestion()
            .map_err(crate::Error::from_storage_mutation)?;
        for field in SEPARATION_FIELDS {
            ingestion
                .write_tombstone(encode_config_key(keyspace_id, field))
                .map_err(crate::Error::from_storage_mutation)?;
        }

        match Self::finish_publication(ingestion, snapshot_tracker.get_seqno_safe_to_gc())? {
            CatalogPublicationOutcome::Durable => Ok(()),
            CatalogPublicationOutcome::Committed(error) => Err(error),
        }
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn persist_noncanonical_separation_threshold(
        &self,
        keyspace_id: InternalKeyspaceId,
        snapshot_tracker: &SnapshotTracker,
        threshold: u32,
    ) -> crate::Result<()> {
        let mut ingestion = self
            .inner
            .ingestion()
            .map_err(crate::Error::from_storage_mutation)?;
        ingestion
            .write(
                encode_config_key(keyspace_id, "blob_separation_threshold"),
                threshold.to_le_bytes(),
            )
            .map_err(crate::Error::from_storage_mutation)?;

        match Self::finish_publication(ingestion, snapshot_tracker.get_seqno_safe_to_gc())? {
            CatalogPublicationOutcome::Durable => Ok(()),
            CatalogPublicationOutcome::Committed(error) => Err(error),
        }
    }

    pub(crate) fn create_keyspace(
        &self,
        keyspace_id: InternalKeyspaceId,
        name: &str,
        keyspace: &Keyspace,
    ) -> crate::Result<CatalogPublicationOutcome> {
        let mut kvs = keyspace.config.encode_kvs(keyspace_id);

        kvs.push({
            let mut key: Vec<u8> =
                Vec::with_capacity(std::mem::size_of::<InternalKeyspaceId>() + 1);
            key.push(b'n');
            key.extend(keyspace_id.to_be_bytes());

            let value = UserValue::new(name.as_bytes());

            (key.into(), value)
        });

        kvs.sort_by(|(a, _), (b, _)| a.cmp(b));

        #[cfg(debug_assertions)]
        {
            assert!(
                kvs.is_sorted_by_key(|(k, _)| k),
                "config KVs need to be sorted by key",
            );
        }

        let mut ingestion = self
            .inner
            .ingestion()
            .map_err(crate::Error::from_storage_mutation)?;

        for kv in kvs {
            ingestion
                .write(kv.0, kv.1)
                .map_err(crate::Error::from_storage_mutation)?;
        }

        Self::finish_publication(
            ingestion,
            keyspace.supervisor.snapshot_tracker.get_seqno_safe_to_gc(),
        )
    }
}
