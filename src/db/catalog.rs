// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::Database;
use crate::{
    file::KEYSPACES_FOLDER,
    keyspace::{
        name::is_valid_keyspace_name, options::CreateOptions, tree_config, KeyspaceKey, Keyspaces,
        PendingKeyspace,
    },
    meta_keyspace::CatalogPublicationOutcome,
    Keyspace,
};

fn default_not_committed(error: crate::Error) -> crate::Error {
    error.with_default_commit_state(crate::CommitState::NotCommitted)
}

impl Database {
    fn validate_keyspace_name(&self, name: &str) -> crate::Result<()> {
        if !is_valid_keyspace_name(name) {
            return Err(crate::Error::invalid_keyspace_name());
        }
        self.storage_policy().validate_keyspace_name(name)
    }

    fn acquire_catalog_publication_permit(&self) -> crate::Result<std::sync::MutexGuard<'_, ()>> {
        loop {
            let permit = self
                .supervisor
                .catalog_publication_lock
                .lock()
                .expect("lock is poisoned");
            self.supervisor.check_mutation_health()?;

            if self
                .meta_keyspace
                .publication_headroom_available(self.storage_policy().max_merge_sources())?
            {
                #[cfg(feature = "test-faults")]
                crate::test_faults::maybe_pause_catalog_publication_permit();
                return Ok(permit);
            }

            let target = match self.supervisor.maintenance.pending_metadata_target() {
                Some(target) => target,
                None => self
                    .supervisor
                    .request_metadata_maintenance(&self.worker_pool.sender)?,
            };
            drop(permit);
            self.supervisor.wait_for_metadata_maintenance(target)?;
        }
    }

    fn schedule_catalog_maintenance(
        &self,
        publication: CatalogPublicationOutcome,
    ) -> crate::Result<Option<crate::Error>> {
        let mut publication_error = match publication {
            CatalogPublicationOutcome::Durable => None,
            CatalogPublicationOutcome::Committed(error) => Some(error),
        };
        self.supervisor
            .request_catalog_maintenance(&mut publication_error, &self.worker_pool.sender)?;
        Ok(publication_error)
    }

    /// Creates one fresh fixed-policy keyspace.
    ///
    /// # Errors
    ///
    /// Invalid names, duplicate live names, policy denials, I/O, and prepublication failures
    /// report [`crate::CommitState::NotCommitted`]. A catalog publication or required maintenance
    /// failure that follows committed publication reports [`crate::CommitState::Committed`].
    pub fn create_keyspace(&self, name: &str) -> crate::Result<Keyspace> {
        (|| {
            self.validate_keyspace_name(name)?;
            let _administration = self
                .supervisor
                .keyspace_administration_lock
                .lock()
                .expect("lock is poisoned");
            self.supervisor.check_mutation_health()?;

            Keyspaces::validate_new(
                &self.supervisor.keyspaces,
                name,
                self.storage_policy().max_application_keyspaces(),
            )?;

            let opts = CreateOptions::default();
            opts.validate_storage_policy(self.storage_policy())?;
            let keyspace_id = self.keyspace_id_counter.get();
            let application_config = tree_config(
                &self.config,
                self.config
                    .path
                    .join(KEYSPACES_FOLDER)
                    .join(keyspace_id.to_string()),
                self.supervisor.seqno.clone(),
                self.supervisor.snapshot_tracker.get_ref(),
                &opts,
            );
            application_config
                .validate_output_configuration()
                .map_err(crate::Error::from_storage_read)?;

            // Acquire admitted catalog headroom before filesystem or durable catalog mutation.
            let _catalog_publication = self.acquire_catalog_publication_permit()?;

            if self.keyspace_id_counter.next() != keyspace_id {
                return Err(crate::Error::unrecoverable());
            }
            let name: KeyspaceKey = name.into();
            let pending =
                PendingKeyspace::create(keyspace_id, self, name.clone(), opts, application_config)?;
            let publication =
                match self
                    .meta_keyspace
                    .create_keyspace(keyspace_id, &name, pending.handle())
                {
                    Ok(publication) => publication,
                    Err(primary) => return Err(pending.abort(primary)),
                };
            let handle = Keyspaces::publish(&self.supervisor.keyspaces, name, pending.publish());

            match self.schedule_catalog_maintenance(publication)? {
                Some(error) => Err(error),
                None => Ok(handle),
            }
        })()
        .map_err(default_not_committed)
    }

    /// Opens one existing keyspace in this exact database generation.
    ///
    /// # Errors
    ///
    /// Returns a stable [`crate::Error::class`] for an invalid name, policy denial, or missing
    /// canonical live keyspace. This read-only lookup does not invent a commit state.
    pub fn open_keyspace(&self, name: &str) -> crate::Result<Keyspace> {
        self.validate_keyspace_name(name)?;
        let _administration = self
            .supervisor
            .keyspace_administration_lock
            .lock()
            .expect("lock is poisoned");
        self.supervisor
            .keyspaces
            .read()
            .expect("lock is poisoned")
            .get(name)
            .cloned()
            .ok_or(crate::Error::keyspace_missing())
    }

    /// Returns `true` if the keyspace with the given name exists.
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
    /// assert!(!db.keyspace_exists("default")?);
    /// db.create_keyspace("default")?;
    /// assert!(db.keyspace_exists("default")?);
    /// #
    /// # Ok::<(), fjall::Error>(())
    /// ```
    pub fn keyspace_exists(&self, name: &str) -> crate::Result<bool> {
        self.validate_keyspace_name(name)?;
        let _administration = self
            .supervisor
            .keyspace_administration_lock
            .lock()
            .expect("lock is poisoned");
        Ok(self
            .supervisor
            .keyspaces
            .read()
            .expect("lock is poisoned")
            .contains_key(name))
    }
}
