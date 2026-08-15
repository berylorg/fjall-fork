// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    batch::WriteBatch,
    db_config::Config,
    file::{LOCK_FILE, VERSION_MARKER},
    journal::writer::PersistMode,
    locked_file::LockedFileGuard,
    meta_keyspace::MetaKeyspace,
    snapshot::Snapshot,
    stats::Stats,
    supervisor::Supervisor,
    version::FormatVersion,
    worker_pool::WorkerPool,
    BatchCapacity,
};
use lsm_tree::SequenceNumberCounter;
use std::{
    io::Read,
    path::Path,
    sync::{atomic::AtomicUsize, Arc},
};

mod catalog;
mod fresh;

pub struct DatabaseInner {
    pub(crate) meta_keyspace: MetaKeyspace,

    /// Database configuration
    #[doc(hidden)]
    pub(crate) config: Arc<Config>,

    #[doc(hidden)]
    pub(crate) supervisor: Supervisor,

    /// Stop signal when database is dropped to stop background threads
    pub(crate) stop_signal: lsm_tree::stop_signal::StopSignal,

    /// Counter of background threads
    pub(crate) active_thread_counter: Arc<AtomicUsize>,

    pub(crate) stats: Arc<Stats>,

    pub(crate) keyspace_id_counter: SequenceNumberCounter,

    pub(crate) worker_pool: WorkerPool,

    pub(crate) lock_file: LockedFileGuard,
}

impl Drop for DatabaseInner {
    fn drop(&mut self) {
        log::debug!("Dropping database");

        self.supervisor.begin_maintenance_shutdown();
        self.stop_signal.send();

        let _ = self.worker_pool.rx.drain().count();
        self.worker_pool.close_and_join();

        // Drain again after threads are closed
        let _ = self.worker_pool.rx.drain().count();

        // IMPORTANT: Break cyclic Arcs
        self.supervisor.maintenance.clear();
        self.supervisor
            .keyspaces
            .write()
            .expect("lock is poisoned")
            .clear();
        self.supervisor
            .journal_manager
            .write()
            .expect("lock is poisoned")
            .clear();

        #[cfg(feature = "test-faults")]
        crate::drop::decrement_drop_counter();
    }
}

/// A database is a single logical database
/// which can house multiple keyspaces
///
/// In your application, you should create a single database
/// and keep it around for as long as needed
/// (as long as you are using its keyspaces).
#[derive(Clone)]
#[doc(alias = "database")]
#[doc(alias = "collection")]
pub struct Database(pub(crate) Arc<DatabaseInner>);

impl std::ops::Deref for Database {
    type Target = DatabaseInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Database {
    /// Returns the immutable bounded-storage policy selected for this database.
    #[must_use]
    pub fn storage_policy(&self) -> crate::StoragePolicy {
        self.config.storage_policy
    }

    /// Reports whether this database can still accept mutations.
    ///
    /// Reads remain available after a direct background storage-policy denial. This method,
    /// later mutations, and exact maintenance-progress waiters all return the same first retained
    /// typed denial, background failure, or poison terminal.
    pub fn health(&self) -> crate::Result<()> {
        self.supervisor.check_mutation_health()
    }

    /// Captures one coherent cross-keyspace snapshot.
    ///
    /// Snapshot reads remain available after a direct background storage-policy denial and do not
    /// consult mutation health.
    ///
    /// # Errors
    ///
    /// Returns an error when coherent snapshot capture cannot be completed.
    pub fn snapshot(&self) -> crate::Result<Snapshot> {
        Ok(Snapshot::new(
            self.supervisor.snapshot_tracker.open(),
            self.clone(),
        ))
    }

    /// Initializes a new atomic write batch.
    ///
    /// Items may be written to multiple keyspaces, which
    /// will be be updated atomically when the batch is committed.
    ///
    /// # Examples
    ///
    /// ```
    /// # use fjall::{Config, Database, PersistMode, StoragePolicy};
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
    /// let capacity = policy.batch_capacity(3, 3, 9)?;
    /// let mut batch = db.batch(capacity, PersistMode::Buffer)?;
    ///
    /// batch.insert(&tree, b"1".to_vec().into_boxed_slice(), b"abc".to_vec().into_boxed_slice())?;
    /// batch.insert(&tree, b"3".to_vec().into_boxed_slice(), b"abc".to_vec().into_boxed_slice())?;
    /// batch.insert(&tree, b"5".to_vec().into_boxed_slice(), b"abc".to_vec().into_boxed_slice())?;
    ///
    /// batch.commit()?;
    /// #
    /// # Ok::<(), fjall::Error>(())
    /// ```
    /// # Errors
    ///
    /// Returns a typed policy denial before allocation when `capacity` is incompatible with this
    /// database, or an allocation error before any input is adopted.
    pub fn batch(
        &self,
        capacity: BatchCapacity,
        durability: PersistMode,
    ) -> crate::Result<WriteBatch> {
        capacity
            .validate_against(self.storage_policy())
            .map_err(|error| error.with_default_commit_state(crate::CommitState::NotCommitted))?;
        WriteBatch::new(self.clone(), capacity, durability)
    }

    /// Returns the admitted live journal-file resource count.
    ///
    /// This includes the active journal, every sealed journal, and any prospective file slot whose
    /// creation is in progress or whose failed cleanup could not be confirmed. The count can
    /// therefore conservatively exceed the number of journal directory entries currently visible.
    #[must_use]
    pub(crate) fn journal_count(&self) -> usize {
        self.supervisor
            .journal_manager
            .read()
            .expect("lock is poisoned")
            .journal_count()
    }

    /// Flushes the active journal. The durability depends on the [`PersistMode`]
    /// used.
    ///
    /// Persisting affects durability, not logical consistency: a completed mutation remains
    /// atomic regardless of mode. Only [`PersistMode::SyncAll`] is the required acknowledgement
    /// that preceding journal bytes survived the operating-system or power-loss boundary;
    /// [`PersistMode::Buffer`] alone is not that acknowledgement.
    ///
    /// # Examples
    ///
    /// ```
    /// # use fjall::{Config, Database, PersistMode, StoragePolicy};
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
    /// let db = Database::create(Config::new(policy, folder.path())?)?;
    /// let items = db.create_keyspace("my_items")?;
    ///
    /// items.insert("a", "hello")?;
    ///
    /// db.persist(PersistMode::SyncAll)?;
    /// #
    /// # Ok::<_, fjall::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the retained database health error when mutations are unavailable. A journal
    /// persistence failure preserves its exact I/O kind through [`crate::Error::class`] and reports
    /// [`crate::CommitState::Indeterminate`] through [`crate::Error::commit_state`].
    pub fn persist(&self, mode: PersistMode) -> crate::Result<()> {
        let mut journal_writer = self.supervisor.journal.get_writer();

        self.supervisor
            .check_mutation_health()
            .map_err(|error| error.with_default_commit_state(crate::CommitState::NotCommitted))?;

        if let Err(error) = journal_writer.persist(mode) {
            self.supervisor.record_poison();

            log::error!(
                "flush failed, which is a FATAL, and possibly hardware-related, failure: {error:?}"
            );

            return Err(
                crate::Error::io(error).with_commit_state(crate::CommitState::Indeterminate)
            );
        }

        Ok(())
    }

    #[doc(hidden)]
    #[must_use]
    pub(crate) fn cache_capacity(&self) -> u64 {
        self.config.cache.capacity()
    }

    #[doc(hidden)]
    #[must_use]
    pub(crate) fn cache_size(&self) -> u64 {
        self.config.cache.size()
    }

    /// Creates a fresh database in the configured directory.
    ///
    /// # Errors
    ///
    /// Configuration, target-state, staged creation, worker-startup, cleanup, and durability
    /// failures are returned with a stable [`crate::Error::class`]. Prepublication failures report
    /// [`crate::CommitState::NotCommitted`]; failures whose cleanup cannot prove that a published
    /// marker was durably retired report [`crate::CommitState::Indeterminate`].
    pub fn create(config: Config) -> crate::Result<Self> {
        (|| {
            config.validate()?;

            log::debug!(
                "cache capacity={}MiB",
                config.cache.capacity() / 1_024 / 1_024,
            );

            match crate::recovery::filesystem::classify_database_root(&config.path)? {
                crate::recovery::filesystem::DatabaseRootState::Existing => {
                    Err(crate::Error::database_already_exists())
                }
                root_state @ (crate::recovery::filesystem::DatabaseRootState::Missing
                | crate::recovery::filesystem::DatabaseRootState::Fresh) => {
                    fresh::create(config, root_state)
                }
            }
        })()
        .map_err(|error| error.with_default_commit_state(crate::CommitState::NotCommitted))
    }

    /// Gets the would-be-next sequence number.
    #[must_use]
    #[doc(hidden)]
    pub(crate) fn seqno(&self) -> crate::SeqNo {
        self.supervisor.seqno.get()
    }

    /// Gets the currently visible sequence number.
    #[must_use]
    #[doc(hidden)]
    pub(crate) fn visible_seqno(&self) -> crate::SeqNo {
        self.supervisor.snapshot_tracker.get()
    }

    fn check_version<P: AsRef<Path>>(path: P) -> crate::Result<()> {
        let marker_path = path.as_ref().join(VERSION_MARKER);
        let entry_metadata = std::fs::symlink_metadata(&marker_path)?;
        if !entry_metadata.file_type().is_file() || entry_metadata.len() != 4 {
            return Err(crate::Error::invalid_version(None));
        }
        let mut marker = std::fs::File::open(marker_path)?;
        let mut bytes = [0_u8; 4];
        marker.read_exact(&mut bytes)?;
        let mut trailing = [0_u8; 1];
        if marker.read(&mut trailing)? != 0 {
            return Err(crate::Error::invalid_version(None));
        }

        if let Some(version) = FormatVersion::parse_file_header(&bytes) {
            if version == FormatVersion::V2 {
                log::error!("It looks like you are trying to open a V2 database - the database needs a manual migration, a tool is available at https://github.com/fjall-rs/migrate-v2-v3.");
            }
            if version as u8 > 3 {
                log::error!("It looks like you are trying to open a database from the future. Are you a time traveller?");
            }
            if version != FormatVersion::V3 {
                return Err(crate::Error::invalid_version(Some(version)));
            }
        } else {
            return Err(crate::Error::invalid_version(None));
        }

        Ok(())
    }

    /// Recovers an existing versioned database from the configured directory.
    ///
    /// Recovery never initializes a missing or admitted-fresh target and always uses the fresh
    /// cache and memtable owner created by the consumed [`Config`].
    ///
    /// # Errors
    ///
    /// Missing targets, malformed persisted state, locking, and recovery preparation report a
    /// stable [`crate::Error::class`] with [`crate::CommitState::NotCommitted`]. Once recovery
    /// commit begins, failures report [`crate::CommitState::Indeterminate`] and expose exact commit
    /// progress through the recovery accessors.
    pub fn recover(config: Config) -> crate::Result<Self> {
        (|| {
            config.validate()?;
            match crate::recovery::filesystem::classify_database_root(&config.path)? {
                crate::recovery::filesystem::DatabaseRootState::Existing => {}
                crate::recovery::filesystem::DatabaseRootState::Missing
                | crate::recovery::filesystem::DatabaseRootState::Fresh => {
                    return Err(crate::Error::database_missing());
                }
            }

            log::info!("Recovering database at {}", config.path.display());

            // Check version
            Self::check_version(&config.path)?;

            let lock_path = config.path.join(LOCK_FILE);
            crate::recovery::filesystem::require_ordinary_file(&lock_path)?;
            let lock_file = LockedFileGuard::try_acquire(&lock_path)?;

            crate::recovery::recover_database(config, lock_file)
        })()
        .map_err(|error| error.with_default_commit_state(crate::CommitState::NotCommitted))
    }
}
