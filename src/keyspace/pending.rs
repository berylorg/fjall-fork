// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{CreateOptions, InternalKeyspaceId, Keyspace, KeyspaceKey};
use crate::{file::KEYSPACES_FOLDER, Database};
use std::path::PathBuf;

/// Owns one numeric keyspace directory until metadata publication commits.
pub(crate) struct PendingKeyspace {
    handle: Option<Keyspace>,
    path: PathBuf,
    parent: PathBuf,
    resolved: bool,
}

impl PendingKeyspace {
    pub(crate) fn create(
        keyspace_id: InternalKeyspaceId,
        db: &Database,
        name: KeyspaceKey,
        config: CreateOptions,
        tree_config: lsm_tree::Config,
    ) -> crate::Result<Self> {
        let parent = db.config.path.join(KEYSPACES_FOLDER);
        let path = parent.join(keyspace_id.to_string());
        let mut pending = Self {
            handle: None,
            path,
            parent,
            resolved: false,
        };

        match pending.path.try_exists() {
            Ok(false) => {}
            Ok(true) => {
                pending.resolved = true;
                return Err(crate::Error::unrecoverable());
            }
            Err(error) => {
                pending.resolved = true;
                return Err(error.into());
            }
        }

        let handle = match Keyspace::create_new(keyspace_id, db, name, config, tree_config) {
            Ok(handle) => handle,
            Err(primary) => return Err(pending.abort(primary)),
        };
        pending.handle = Some(handle);

        if let Err(primary) = crate::file::fsync_directory(&pending.parent) {
            return Err(pending.abort(primary.into()));
        }

        Ok(pending)
    }

    #[expect(
        clippy::expect_used,
        reason = "constructor installs the handle before returning"
    )]
    pub(crate) fn handle(&self) -> &Keyspace {
        self.handle.as_ref().expect("pending keyspace has a handle")
    }

    #[expect(
        clippy::expect_used,
        reason = "only a constructed pending keyspace can publish"
    )]
    pub(crate) fn publish(mut self) -> Keyspace {
        self.resolved = true;
        self.handle.take().expect("pending keyspace has a handle")
    }

    pub(crate) fn abort(mut self, primary: crate::Error) -> crate::Error {
        drop(self.handle.take());
        let cleanup = self.cleanup();
        self.resolved = true;

        match cleanup {
            Ok(()) => primary.with_operation_commit_state(crate::CommitState::NotCommitted),
            Err(cleanup) => crate::Error::cleanup_failed(primary, cleanup),
        }
    }

    fn cleanup(&self) -> std::io::Result<()> {
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_pending_keyspace_cleanup()?;

        if self.path.try_exists()? {
            std::fs::remove_dir_all(&self.path)?;
            crate::file::fsync_directory(&self.parent)?;
        }
        Ok(())
    }
}

impl Drop for PendingKeyspace {
    fn drop(&mut self) {
        debug_assert!(
            self.resolved,
            "pending keyspace must be explicitly published or aborted"
        );
    }
}
