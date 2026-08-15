// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod config;
mod maintenance;
pub mod name;
pub mod options;
mod pending;
mod registry;
mod write_delay;

pub(crate) use pending::PendingKeyspace;
pub(crate) use registry::{Keyspaces, SharedKeyspaces};

use crate::{
    locked_file::LockedFileGuard, stats::Stats, supervisor::Supervisor, worker_pool::WorkerMessage,
    Database,
};
use lsm_tree::{AbstractTree, AnyTree, SequenceNumberCounter};
use options::CreateOptions;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// Keyspace key (a.k.a. column family, locality group)
pub type KeyspaceKey = byteview::StrView;

pub type InternalKeyspaceId = u64;

fn default_not_committed(error: crate::Error) -> crate::Error {
    error.with_default_commit_state(crate::CommitState::NotCommitted)
}

fn apply_to_base_config(config: lsm_tree::Config, our_config: &CreateOptions) -> lsm_tree::Config {
    config
        // .level_count(our_config.level_count)
        .data_block_size_policy(our_config.data_block_size_policy.clone())
        .data_block_compression_policy(our_config.data_block_compression_policy.clone())
        .index_block_compression_policy(our_config.index_block_compression_policy.clone())
        .data_block_restart_interval_policy(our_config.data_block_restart_interval_policy.clone())
        // .index_block_restart_interval_policy(our_config.index_block_restart_interval_policy.clone())
        .filter_block_pinning_policy(our_config.filter_block_pinning_policy.clone())
        .index_block_pinning_policy(our_config.index_block_pinning_policy.clone())
        .data_block_hash_ratio_policy(our_config.data_block_hash_ratio_policy.clone())
        .expect_point_read_hits(our_config.expect_point_read_hits)
        .with_kv_separation(our_config.kv_separation_opts.clone())
        .index_block_partitioning_policy(our_config.index_block_partitioning_policy.clone())
        .filter_block_partitioning_policy(our_config.filter_block_partitioning_policy.clone())
        .filter_policy(our_config.filter_policy.clone())
}

pub(crate) fn tree_config(
    config: &crate::Config,
    path: PathBuf,
    seqno: SequenceNumberCounter,
    visible_seqno: SequenceNumberCounter,
    keyspace_config: &CreateOptions,
) -> lsm_tree::Config {
    let base = lsm_tree::Config::new(
        config.storage_policy.read_limits(),
        config.memtable_residency.clone(),
        path,
        seqno,
        visible_seqno,
    )
    .use_descriptor_table(config.descriptor_table.clone())
    .use_cache(config.cache.clone());
    apply_to_base_config(base, keyspace_config)
}

pub struct KeyspaceInner {
    /// Internal ID
    pub(crate) id: InternalKeyspaceId,

    // Internal
    //
    /// Keyspace name
    pub(crate) name: KeyspaceKey,

    // Keyspace configuration
    #[doc(hidden)]
    pub(crate) config: CreateOptions,

    /// LSM-tree wrapper
    pub(crate) tree: AnyTree,

    pub(crate) supervisor: Supervisor,

    /// Database-level stats
    pub(crate) stats: Arc<Stats>,

    pub(crate) worker_messager: flume::Sender<WorkerMessage>,

    #[expect(unused)]
    lock_file: LockedFileGuard,
}

impl Drop for KeyspaceInner {
    fn drop(&mut self) {
        log::trace!("Dropping KeyspaceInner: {:?}", self.name);
        self.supervisor.maintenance.unregister(self.id);

        #[cfg(feature = "test-faults")]
        crate::drop::decrement_drop_counter();
    }
}

/// Handle to a keyspace
///
/// Each keyspace is backed by an LSM-tree using Fjall's fixed storage format.
///
/// A keyspace generally only takes a little bit of memory and disk space,
/// but does not spawn its own background threads.
///
#[derive(Clone)]
#[doc(alias = "column family")]
#[doc(alias = "locality group")]
#[doc(alias = "table")]
pub struct Keyspace(pub(crate) Arc<KeyspaceInner>);

impl AsRef<Keyspace> for &Keyspace {
    fn as_ref(&self) -> &Keyspace {
        self
    }
}

impl std::ops::Deref for Keyspace {
    type Target = KeyspaceInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl PartialEq for Keyspace {
    fn eq(&self, other: &Self) -> bool {
        self.same_handle(other)
    }
}

impl Eq for Keyspace {}

impl std::hash::Hash for Keyspace {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(Arc::as_ptr(&self.0), state);
    }
}

impl Keyspace {
    pub(crate) fn same_handle(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Returns the keyspace's name.
    ///
    /// # Examples
    ///
    /// ```
    /// # use fjall::{Config, Database, StoragePolicy};
    /// #
    /// # let folder = tempfile::tempdir()?;
    /// # let block = fjall::BlockReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
    /// # let values = fjall::SeparatedValueReadLimits::new(
    /// #     4 * 1_024 * 1_024, 4 * 1_024 * 1_024,
    /// # )?;
    /// # let topology =
    /// #     fjall::RetainedTopologyLimits::new(u32::MAX, u32::MAX, u32::MAX, u32::MAX)?;
    /// # let tree = fjall::TreeReadLimits::new(u16::MAX.into(), block, values, 64, topology)?;
    /// # let database = fjall::DatabaseStorageLimits::new(
    /// #     16, u8::MAX.into(), 16, 100_000,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     16 * 1_024 * 1_024, 64 * 1_024 * 1_024, 100_000,
    /// # )?;
    /// # let policy = StoragePolicy::new(tree, database)?;
    /// # let db = Database::create(Config::new(policy, folder.path())?)?;
    /// let tree = db.create_keyspace("default")?;
    /// assert_eq!("default", &**tree.name());
    /// #
    /// # Ok::<(), fjall::Error>(())
    /// ```
    #[must_use]
    pub fn name(&self) -> &KeyspaceKey {
        &self.name
    }

    /// Clears the entire keyspace in O(1) time.
    ///
    /// # Examples
    ///
    /// ```
    /// # use fjall::{Config, Database, StoragePolicy};
    /// #
    /// # let folder = tempfile::tempdir()?;
    /// # let block = fjall::BlockReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
    /// # let values = fjall::SeparatedValueReadLimits::new(
    /// #     4 * 1_024 * 1_024, 4 * 1_024 * 1_024,
    /// # )?;
    /// # let topology =
    /// #     fjall::RetainedTopologyLimits::new(u32::MAX, u32::MAX, u32::MAX, u32::MAX)?;
    /// # let tree = fjall::TreeReadLimits::new(u16::MAX.into(), block, values, 64, topology)?;
    /// # let database = fjall::DatabaseStorageLimits::new(
    /// #     16, u8::MAX.into(), 16, 100_000,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     16 * 1_024 * 1_024, 64 * 1_024 * 1_024, 100_000,
    /// # )?;
    /// # let policy = StoragePolicy::new(tree, database)?;
    /// # let db = Database::create(Config::new(policy, folder.path())?)?;
    /// # let tree = db.create_keyspace("default")?;
    /// tree.insert("a", "a")?;
    /// tree.clear()?;
    /// #
    /// # Ok::<(), fjall::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Pre-journal failures report [`crate::CommitState::NotCommitted`], journal and unpublished
    /// post-journal failures report [`crate::CommitState::Indeterminate`], and failures after the
    /// empty version commits report [`crate::CommitState::Committed`]. Inspect
    /// [`crate::Error::class`] for the stable failure class.
    pub fn clear(&self) -> crate::Result<()> {
        let mut journal_writer = self.supervisor.journal.get_writer();

        // Canonical handle identity and health must be checked after getting the journal mutex so
        // a stale database generation or poison transition cannot race publication.
        self.supervisor
            .ensure_live_keyspace(self)
            .map_err(default_not_committed)?;
        self.supervisor
            .check_mutation_health()
            .map_err(default_not_committed)?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_journal_mutation();

        journal_writer
            .preflight_clear()
            .map_err(default_not_committed)?;
        let prepared_clear = self
            .tree
            .prepare_clear(self.supervisor.snapshot_tracker.get_seqno_safe_to_gc())
            .map_err(crate::Error::from_storage_mutation)?;
        let seqno = self.supervisor.seqno.next();

        if let Err(error) = journal_writer.write_clear(self.id, seqno) {
            self.supervisor.record_poison();
            return Err(error.with_commit_state(crate::CommitState::Indeterminate));
        }

        journal_writer
            .persist(crate::PersistMode::Buffer)
            .map_err(|e| {
                log::error!("persist failed, which is a FATAL, and possibly hardware-related, failure: {e:?}");
                self.supervisor.record_poison();
                crate::Error::io(e).with_commit_state(crate::CommitState::Indeterminate)
            })?;

        let (discarded_charge, committed_error) = match prepared_clear.finish() {
            Ok(discarded_charge) => (discarded_charge, None),
            Err(error @ lsm_tree::Error::ClearDurabilityAfterCommit { .. }) => {
                let discarded_charge = match &error {
                    lsm_tree::Error::ClearDurabilityAfterCommit {
                        discarded_charge, ..
                    } => *discarded_charge,
                    _ => unreachable!(),
                };
                (discarded_charge, Some(error))
            }
            Err(error @ lsm_tree::Error::ClearMaintenanceAfterCommit { .. }) => {
                let discarded_charge = match &error {
                    lsm_tree::Error::ClearMaintenanceAfterCommit {
                        discarded_charge, ..
                    } => *discarded_charge,
                    _ => unreachable!(),
                };
                (discarded_charge, Some(error))
            }
            Err(error) => {
                self.supervisor.record_poison();
                return Err(crate::Error::from_storage_with_commit_state(
                    error,
                    crate::CommitState::Indeterminate,
                ));
            }
        };

        self.supervisor.write_buffer_size.retire(discarded_charge);
        self.supervisor.snapshot_tracker.publish(seqno);

        // A committed tree clear makes every older journal entry for this keyspace obsolete. Do
        // this while the journal writer still serializes clear against rotation, otherwise a
        // rotation could publish a watermark for state that the clear has already discarded.
        let invalidated_journal_watermark = self
            .supervisor
            .journal_manager
            .write()
            .expect("lock is poisoned")
            .invalidate_keyspace_watermarks(self.id);

        drop(journal_writer);

        if invalidated_journal_watermark {
            self.supervisor.notify_journal_progress();
        }

        match committed_error {
            Some(error) => Err(crate::Error::from_storage_with_commit_state(
                error,
                crate::CommitState::Committed,
            )),
            None => Ok(()),
        }
    }

    #[doc(hidden)]
    #[must_use]
    pub(crate) fn sealed_memtable_count(&self) -> usize {
        self.tree.sealed_memtable_count()
    }

    pub(crate) fn from_database(
        keyspace_id: InternalKeyspaceId,
        db: &Database,
        tree: AnyTree,
        name: KeyspaceKey,
        config: CreateOptions,
    ) -> crate::Result<Self> {
        let handle = Self(Arc::new(KeyspaceInner {
            id: keyspace_id,
            name,
            tree,
            config,
            supervisor: db.supervisor.clone(),
            worker_messager: db.worker_pool.sender.clone(),
            lock_file: db.lock_file.clone(),
            stats: db.stats.clone(),
        }));

        #[cfg(feature = "test-faults")]
        crate::drop::increment_drop_counter();

        handle.supervisor.maintenance.register(&handle)?;
        Ok(handle)
    }

    /// Creates a new keyspace.
    pub(crate) fn create_new(
        keyspace_id: InternalKeyspaceId,
        db: &Database,
        name: KeyspaceKey,
        config: CreateOptions,
        tree_config: lsm_tree::Config,
    ) -> crate::Result<Self> {
        log::debug!("Creating keyspace {name:?}->{keyspace_id}");

        let tree = tree_config
            .open()
            .map_err(crate::Error::from_storage_mutation)?;

        let handle = Self(Arc::new(KeyspaceInner {
            supervisor: db.supervisor.clone(),
            worker_messager: db.worker_pool.sender.clone(),
            id: keyspace_id,
            name,
            config,
            tree,
            stats: db.stats.clone(),
            lock_file: db.lock_file.clone(),
        }));

        #[cfg(feature = "test-faults")]
        crate::drop::increment_drop_counter();

        handle.supervisor.maintenance.register(&handle)?;
        Ok(handle)
    }

    /// Returns the underlying LSM-tree's path.
    #[must_use]
    pub(crate) fn path(&self) -> &Path {
        self.tree.tree_config().path.as_path()
    }

    /// Number of tables (a.k.a. SST files) in the LSM-tree.
    #[doc(hidden)]
    #[must_use]
    pub(crate) fn table_count(&self) -> usize {
        self.tree.table_count()
    }

    /// Inserts a key-value pair into the keyspace.
    ///
    /// Keys may be up to 65,535 bytes long and values up to 4,294,967,295 bytes; the configured
    /// storage policy may impose lower limits.
    /// Shorter keys and values result in better performance.
    ///
    /// If the key already exists, the item will be overwritten.
    ///
    /// # Examples
    ///
    /// ```
    /// # use fjall::{Config, Database, StoragePolicy};
    /// #
    /// # let folder = tempfile::tempdir()?;
    /// # let block = fjall::BlockReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
    /// # let values = fjall::SeparatedValueReadLimits::new(
    /// #     4 * 1_024 * 1_024, 4 * 1_024 * 1_024,
    /// # )?;
    /// # let topology =
    /// #     fjall::RetainedTopologyLimits::new(u32::MAX, u32::MAX, u32::MAX, u32::MAX)?;
    /// # let tree = fjall::TreeReadLimits::new(u16::MAX.into(), block, values, 64, topology)?;
    /// # let database = fjall::DatabaseStorageLimits::new(
    /// #     16, u8::MAX.into(), 16, 100_000,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     16 * 1_024 * 1_024, 64 * 1_024 * 1_024, 100_000,
    /// # )?;
    /// # let policy = StoragePolicy::new(tree, database)?;
    /// # let db = Database::create(Config::new(policy, folder.path())?)?;
    /// # let tree = db.create_keyspace("default")?;
    /// tree.insert("a", "abc")?;
    /// #
    /// # Ok::<(), fjall::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the record is invalid or exceeds storage policy, the keyspace or
    /// database cannot accept mutations, memtable residency is unavailable, or journal I/O fails.
    /// Inspect [`crate::Error::class`] and [`crate::Error::commit_state`]; failures before journal
    /// publication report [`crate::CommitState::NotCommitted`] and later ambiguous failures report
    /// [`crate::CommitState::Indeterminate`].
    pub fn insert<K: AsRef<[u8]>, V: AsRef<[u8]>>(&self, key: K, value: V) -> crate::Result<()> {
        self.supervisor
            .ensure_live_keyspace(self)
            .map_err(default_not_committed)?;

        let key = key.as_ref();
        let value = value.as_ref();
        self.supervisor
            .db_config
            .storage_policy
            .validate_atomic_record_input(
                key,
                value,
                1,
                u64::try_from(key.len()).unwrap_or(u64::MAX),
                u64::try_from(value.len()).unwrap_or(u64::MAX),
            )
            .map_err(default_not_committed)?;

        self.local_backpressure().map_err(default_not_committed)?;

        let mut journal_writer = self.supervisor.journal.get_writer();

        // IMPORTANT: Check canonical handle identity and health after getting the journal mutex so
        // a stale database generation or poison transition cannot race publication.
        self.supervisor
            .ensure_live_keyspace(self)
            .map_err(default_not_committed)?;
        self.supervisor
            .check_mutation_health()
            .map_err(default_not_committed)?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_journal_mutation();

        let encoded_record = journal_writer
            .prepare_raw_record(self.id, key, value, lsm_tree::ValueType::Value)
            .map_err(default_not_committed)?;
        let seqno = self.supervisor.seqno.next();
        let record = self
            .tree
            .prepare_insert(key, value, seqno)
            .map_err(crate::Error::from_storage_mutation)?;

        if let Err(error) = journal_writer.write_prepared_raw(encoded_record, seqno) {
            self.supervisor.record_poison();
            return Err(error.with_commit_state(crate::CommitState::Indeterminate));
        }

        journal_writer
            .persist(crate::PersistMode::Buffer)
            .map_err(|e| {
                log::error!("persist failed, which is a FATAL, and possibly hardware-related, failure: {e:?}");
                self.supervisor.record_poison();
                crate::Error::io(e).with_commit_state(crate::CommitState::Indeterminate)
            })?;

        // Preparation used this same tree and the database's immutable shared owner. Treat any
        // mismatch as an internal post-journal invariant failure that requires recovery.
        let outcome = self.tree.apply_memtable_record(record).map_err(|error| {
            self.supervisor.record_poison();
            crate::Error::from_storage_with_commit_state(error, crate::CommitState::Indeterminate)
        })?;
        self.supervisor.write_buffer_size.apply_mutation(outcome);

        self.supervisor.snapshot_tracker.publish(seqno);

        drop(journal_writer);

        self.post_write_maintenance(outcome.active_logical().payload_bytes());

        Ok(())
    }

    /// Removes an item from the keyspace.
    ///
    /// The key may be up to 65,535 bytes long; the configured storage policy may impose a lower
    /// limit.
    /// Shorter keys result in better performance.
    ///
    /// # Examples
    ///
    /// ```
    /// # use fjall::{Config, Database, StoragePolicy};
    /// #
    /// # let folder = tempfile::tempdir()?;
    /// # let block = fjall::BlockReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
    /// # let values = fjall::SeparatedValueReadLimits::new(
    /// #     4 * 1_024 * 1_024, 4 * 1_024 * 1_024,
    /// # )?;
    /// # let topology =
    /// #     fjall::RetainedTopologyLimits::new(u32::MAX, u32::MAX, u32::MAX, u32::MAX)?;
    /// # let tree = fjall::TreeReadLimits::new(u16::MAX.into(), block, values, 64, topology)?;
    /// # let database = fjall::DatabaseStorageLimits::new(
    /// #     16, u8::MAX.into(), 16, 100_000,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     64 * 1_024 * 1_024, 64 * 1_024 * 1_024,
    /// #     16 * 1_024 * 1_024, 64 * 1_024 * 1_024, 100_000,
    /// # )?;
    /// # let policy = StoragePolicy::new(tree, database)?;
    /// # let db = Database::create(Config::new(policy, folder.path())?)?;
    /// # let tree = db.create_keyspace("default")?;
    /// tree.insert("a", "abc")?;
    /// tree.remove("a")?;
    /// #
    /// # Ok::<(), fjall::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the tombstone is invalid or exceeds storage policy, the keyspace or
    /// database cannot accept mutations, memtable residency is unavailable, or journal I/O fails.
    /// Inspect [`crate::Error::class`] and [`crate::Error::commit_state`]; failures before journal
    /// publication report [`crate::CommitState::NotCommitted`] and later ambiguous failures report
    /// [`crate::CommitState::Indeterminate`].
    pub fn remove<K: AsRef<[u8]>>(&self, key: K) -> crate::Result<()> {
        self.supervisor
            .ensure_live_keyspace(self)
            .map_err(default_not_committed)?;

        let key = key.as_ref();
        self.supervisor
            .db_config
            .storage_policy
            .validate_atomic_record_input(
                key,
                &[],
                1,
                u64::try_from(key.len()).unwrap_or(u64::MAX),
                0,
            )
            .map_err(default_not_committed)?;

        self.local_backpressure().map_err(default_not_committed)?;

        let mut journal_writer = self.supervisor.journal.get_writer();

        // IMPORTANT: Check canonical handle identity and health after getting the journal mutex so
        // a stale database generation or poison transition cannot race publication.
        self.supervisor
            .ensure_live_keyspace(self)
            .map_err(default_not_committed)?;
        self.supervisor
            .check_mutation_health()
            .map_err(default_not_committed)?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_journal_mutation();

        let encoded_record = journal_writer
            .prepare_raw_record(self.id, key, &[], lsm_tree::ValueType::Tombstone)
            .map_err(default_not_committed)?;
        let seqno = self.supervisor.seqno.next();
        let record = self
            .tree
            .prepare_remove(key, seqno)
            .map_err(crate::Error::from_storage_mutation)?;

        if let Err(error) = journal_writer.write_prepared_raw(encoded_record, seqno) {
            self.supervisor.record_poison();
            return Err(error.with_commit_state(crate::CommitState::Indeterminate));
        }

        journal_writer
            .persist(crate::PersistMode::Buffer)
            .map_err(|e| {
                log::error!("persist failed, which is a FATAL, and possibly hardware-related, failure: {e:?}");
                self.supervisor.record_poison();
                crate::Error::io(e).with_commit_state(crate::CommitState::Indeterminate)
            })?;

        // Preparation used this same tree and the database's immutable shared owner. Treat any
        // mismatch as an internal post-journal invariant failure that requires recovery.
        let outcome = self.tree.apply_memtable_record(record).map_err(|error| {
            self.supervisor.record_poison();
            crate::Error::from_storage_with_commit_state(error, crate::CommitState::Indeterminate)
        })?;
        self.supervisor.write_buffer_size.apply_mutation(outcome);

        self.supervisor.snapshot_tracker.publish(seqno);

        drop(journal_writer);

        self.post_write_maintenance(outcome.active_logical().payload_bytes());

        Ok(())
    }
}
