// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{Database, DatabaseInner};
use crate::{
    db_config::Config,
    file::{fsync_directory, KEYSPACES_FOLDER, LOCK_FILE, PENDING_VERSION_MARKER, VERSION_MARKER},
    journal::{manager::JournalManager, Journal},
    keyspace::Keyspaces,
    locked_file::LockedFileGuard,
    maintenance::MaintenanceManager,
    meta_keyspace::MetaKeyspace,
    poison_dart::PoisonDart,
    recovery::filesystem::{
        require_fresh_candidate_root, require_fresh_database_root, DatabaseRootState,
    },
    snapshot_tracker::SnapshotTracker,
    stats::Stats,
    supervisor::{Supervisor, SupervisorInner},
    version::FormatVersion,
    worker_pool::WorkerPool,
    write_buffer_manager::WriteBufferManager,
};
use lsm_tree::SequenceNumberCounter;
use std::{
    path::{Path, PathBuf},
    sync::{atomic::AtomicUsize, Arc, Condvar, Mutex, RwLock},
};

pub(super) fn create(config: Config, root_state: DatabaseRootState) -> crate::Result<Database> {
    let seqno = SequenceNumberCounter::default();
    let visible_seqno = SequenceNumberCounter::default();
    let meta_config = crate::meta_keyspace::tree_config(
        &config,
        config.path.join(KEYSPACES_FOLDER).join("0"),
        seqno.clone(),
        visible_seqno.clone(),
    );
    meta_config
        .validate_output_configuration()
        .map_err(crate::Error::from_storage_read)?;

    let mut candidate = FreshDatabaseCandidate::new(config.path.clone(), root_state);
    if let Err(primary) = candidate.prepare_root() {
        return Err(candidate.abort(primary));
    }

    let inner = match candidate.prepare_inner(config, seqno, visible_seqno, meta_config) {
        Ok(inner) => inner,
        Err(primary) => return Err(candidate.abort(primary)),
    };
    candidate.inner = Some(inner);

    if let Err(primary) = candidate.start_workers() {
        return Err(candidate.abort(primary));
    }

    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_pause_fresh_before_commit();

    if let Err(primary) = candidate.commit_marker() {
        return Err(candidate.abort(primary));
    }

    Ok(candidate.publish())
}

struct FreshDatabaseCandidate {
    root: PathBuf,
    root_state: DatabaseRootState,
    created_directories: Vec<PathBuf>,
    lock_owned: bool,
    keyspaces_owned: bool,
    journal_owned: bool,
    pending_marker_owned: bool,
    version_marker_owned: bool,
    version_marker_durably_retired: bool,
    candidate_lock: Option<LockedFileGuard>,
    inner: Option<DatabaseInner>,
    resolved: bool,
}

impl FreshDatabaseCandidate {
    fn new(root: PathBuf, root_state: DatabaseRootState) -> Self {
        debug_assert!(root_state != DatabaseRootState::Existing);
        Self {
            root,
            root_state,
            created_directories: Vec::new(),
            lock_owned: false,
            keyspaces_owned: false,
            journal_owned: false,
            pending_marker_owned: false,
            version_marker_owned: false,
            version_marker_durably_retired: false,
            candidate_lock: None,
            inner: None,
            resolved: false,
        }
    }

    fn prepare_root(&mut self) -> crate::Result<()> {
        match self.root_state {
            DatabaseRootState::Missing => self.create_missing_directories()?,
            DatabaseRootState::Fresh => {}
            DatabaseRootState::Existing => return Err(crate::Error::unrecoverable()),
        }
        require_fresh_database_root(&self.root)
    }

    fn create_missing_directories(&mut self) -> crate::Result<()> {
        let mut missing = Vec::new();
        let mut current = self.root.as_path();
        loop {
            match std::fs::symlink_metadata(current) {
                Ok(metadata) if metadata.file_type().is_dir() => break,
                Ok(_) => return Err(crate::Error::unrecoverable()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(current.to_path_buf());
                    current = current.parent().ok_or(crate::Error::unrecoverable())?;
                }
                Err(error) => return Err(error.into()),
            }
        }

        missing.reverse();
        for directory in missing {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::RootDirectoryCreation,
            )?;
            std::fs::create_dir(&directory)?;
            self.created_directories.push(directory.clone());
            let parent = directory.parent().ok_or(crate::Error::unrecoverable())?;
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::RootParentDirectorySync,
            )?;
            fsync_directory(parent)?;
        }
        Ok(())
    }

    fn prepare_inner(
        &mut self,
        config: Config,
        seqno: SequenceNumberCounter,
        visible_seqno: SequenceNumberCounter,
        meta_config: lsm_tree::Config,
    ) -> crate::Result<DatabaseInner> {
        let lock_path = self.root.join(LOCK_FILE);
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::LockCreation,
        )?;
        let lock_file = LockedFileGuard::create_new(&lock_path)?;
        self.lock_owned = true;
        self.candidate_lock = Some(lock_file.clone());
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::LockFileSync,
        )?;
        lock_file.sync_all()?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::LockDirectorySync,
        )?;
        fsync_directory(&self.root)?;

        let keyspaces_path = self.root.join(KEYSPACES_FOLDER);
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::KeyspacesCreation,
        )?;
        std::fs::create_dir(&keyspaces_path)?;
        self.keyspaces_owned = true;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::KeyspacesDirectorySync,
        )?;
        fsync_directory(&self.root)?;

        let active_journal_path = self.root.join("0.jnl");
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::JournalCreation,
        )?;
        self.journal_owned = true;
        let journal = Journal::create_new(&active_journal_path, config.storage_policy)?
            .with_compression(
                config.journal_compression_type,
                config.journal_compression_threshold,
            );
        let journal = Arc::new(journal);

        let keyspaces = Arc::new(RwLock::new(Keyspaces::with_capacity(10)));

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::MetadataTreeCreation,
        )?;
        let meta_tree = meta_config
            .open()
            .map_err(crate::Error::from_storage_mutation)?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::KeyspacesDirectorySync,
        )?;
        fsync_directory(&keyspaces_path)?;
        fsync_directory(&self.root)?;

        let config = Arc::new(config);
        let meta_keyspace = MetaKeyspace::new(meta_tree);
        let supervisor = Supervisor::new(SupervisorInner {
            db_config: Arc::clone(&config),
            keyspaces,
            maintenance: MaintenanceManager::default(),
            meta_keyspace: meta_keyspace.clone(),
            catalog_publication_lock: Mutex::default(),
            keyspace_administration_lock: Mutex::default(),
            write_buffer_size: WriteBufferManager::default(),
            snapshot_tracker: SnapshotTracker::new(visible_seqno),
            journal,
            journal_manager: Arc::new(RwLock::new(JournalManager::new(
                &config.path,
                config.storage_policy.max_journal_files(),
            ))),
            backpressure_lock: Mutex::default(),
            journal_progress: Condvar::new(),
            maintenance_terminal: std::sync::OnceLock::new(),
            seqno,
        });
        let active_thread_counter = Arc::<AtomicUsize>::default();
        let stats = Arc::<Stats>::default();
        let inner = DatabaseInner {
            supervisor,
            worker_pool: WorkerPool::prepare(config.maintenance_worker_count()),
            keyspace_id_counter: SequenceNumberCounter::new(1),
            meta_keyspace,
            config,
            stop_signal: lsm_tree::stop_signal::StopSignal::default(),
            active_thread_counter,
            stats,
            lock_file,
        };

        #[cfg(feature = "test-faults")]
        crate::drop::increment_drop_counter();

        Ok(inner)
    }

    fn start_workers(&self) -> crate::Result<()> {
        let inner = self.inner.as_ref().ok_or(crate::Error::unrecoverable())?;
        if inner.config.maintenance_workers_enabled() {
            inner
                .worker_pool
                .start(
                    inner.config.maintenance_worker_count(),
                    &inner.supervisor,
                    &inner.stats,
                    &PoisonDart::new(inner.supervisor.clone()),
                    &inner.active_thread_counter,
                )
                .map_err(|failure| failure.primary)?;
        }
        Ok(())
    }

    fn commit_marker(&mut self) -> crate::Result<()> {
        require_fresh_candidate_root(&self.root)?;

        let pending_path = self.root.join(PENDING_VERSION_MARKER);
        let marker_path = self.root.join(VERSION_MARKER);
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::MarkerCreation,
        )?;
        let mut marker = std::fs::File::create_new(&pending_path)?;
        self.pending_marker_owned = true;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::MarkerWrite,
        )?;
        FormatVersion::V3.write_file_header(&mut marker)?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::MarkerFileSync,
        )?;
        marker.sync_all()?;
        drop(marker);

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::MarkerPublication,
        )?;
        std::fs::rename(&pending_path, &marker_path)?;
        self.pending_marker_owned = false;
        self.version_marker_owned = true;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::DatabaseDirectorySync,
        )?;
        fsync_directory(&self.root)?;
        Ok(())
    }

    fn abort(mut self, primary: crate::Error) -> crate::Error {
        drop(self.inner.take());
        let marker_was_published = self.version_marker_owned;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_fresh_before_cleanup();

        let cleanup = self.cleanup();
        self.resolved = true;
        match cleanup {
            Ok(()) => primary.with_operation_commit_state(crate::CommitState::NotCommitted),
            Err(cleanup) if marker_was_published && !self.version_marker_durably_retired => {
                crate::Error::cleanup_failed(primary, cleanup)
                    .with_operation_commit_state(crate::CommitState::Indeterminate)
            }
            Err(cleanup) => crate::Error::cleanup_failed(primary, cleanup),
        }
    }

    fn cleanup(&mut self) -> std::io::Result<()> {
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_fresh_creation(
            crate::test_faults::FreshCreationFault::Cleanup,
        )?;

        let mut marker_removed = false;
        let mut version_marker_removed = false;
        if self.version_marker_owned {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::MarkerRemoval,
            )?;
            remove_file_if_present(&self.root.join(VERSION_MARKER))?;
            self.version_marker_owned = false;
            marker_removed = true;
            version_marker_removed = true;
        }
        if self.pending_marker_owned {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::MarkerRemoval,
            )?;
            remove_file_if_present(&self.root.join(PENDING_VERSION_MARKER))?;
            self.pending_marker_owned = false;
            marker_removed = true;
        }
        if marker_removed {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::MarkerRetirementDirectorySync,
            )?;
            fsync_directory(&self.root)?;
            if version_marker_removed {
                self.version_marker_durably_retired = true;
            }
        }

        if self.keyspaces_owned {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::KeyspacesRemoval,
            )?;
            remove_directory_tree_if_present(&self.root.join(KEYSPACES_FOLDER))?;
            self.keyspaces_owned = false;
        }
        if self.journal_owned {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::JournalRemoval,
            )?;
            remove_file_if_present(&self.root.join("0.jnl"))?;
            self.journal_owned = false;
        }

        if self.root.try_exists()? {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::CleanupDirectorySync,
            )?;
            fsync_directory(&self.root)?;
        }

        if self.lock_owned {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_fresh_creation(
                crate::test_faults::FreshCreationFault::LockRemoval,
            )?;
            remove_file_if_present(&self.root.join(LOCK_FILE))?;
            self.lock_owned = false;
            if self.root.try_exists()? {
                #[cfg(feature = "test-faults")]
                crate::test_faults::maybe_fail_fresh_creation(
                    crate::test_faults::FreshCreationFault::CleanupDirectorySync,
                )?;
                fsync_directory(&self.root)?;
            }
        } else {
            debug_assert!(self.candidate_lock.is_none());
        }

        for directory in self.created_directories.iter().rev() {
            if directory.try_exists()? {
                #[cfg(feature = "test-faults")]
                crate::test_faults::maybe_fail_fresh_creation(
                    crate::test_faults::FreshCreationFault::CreatedDirectoryRemoval,
                )?;
                std::fs::remove_dir(directory)?;
                let parent = directory
                    .parent()
                    .ok_or_else(|| std::io::Error::other("created directory has no parent"))?;
                #[cfg(feature = "test-faults")]
                crate::test_faults::maybe_fail_fresh_creation(
                    crate::test_faults::FreshCreationFault::CreatedParentDirectorySync,
                )?;
                fsync_directory(parent)?;
            }
        }
        self.created_directories.clear();
        drop(self.candidate_lock.take());
        Ok(())
    }

    fn publish(mut self) -> Database {
        self.resolved = true;
        self.version_marker_owned = false;
        drop(self.candidate_lock.take());
        let inner = self
            .inner
            .take()
            .expect("fresh candidate must own its complete runtime before publication");
        Database(Arc::new(inner))
    }
}

impl Drop for FreshDatabaseCandidate {
    fn drop(&mut self) {
        debug_assert!(
            self.resolved,
            "fresh database candidate must be explicitly published or aborted"
        );
    }
}

fn remove_file_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => std::fs::remove_file(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn remove_directory_tree_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => std::fs::remove_dir_all(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}
