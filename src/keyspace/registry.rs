// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{Keyspace, KeyspaceKey};
use crate::{HashMap, StorageResource};
use std::{
    ops::{Deref, DerefMut},
    sync::{Arc, RwLock},
};

pub(crate) type SharedKeyspaces = Arc<RwLock<Keyspaces>>;

/// Canonical live keyspaces.
pub(crate) struct Keyspaces {
    live: HashMap<KeyspaceKey, Keyspace>,
}

impl Keyspaces {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            live: HashMap::with_capacity_and_hasher(
                capacity,
                xxhash_rust::xxh3::Xxh3Builder::new(),
            ),
        }
    }

    pub(crate) fn validate_new(
        registry: &SharedKeyspaces,
        name: &str,
        limit: u64,
    ) -> crate::Result<()> {
        let keyspaces = registry.read().expect("lock is poisoned");
        if keyspaces.live.contains_key(name) {
            return Err(crate::Error::keyspace_already_exists());
        }

        let Some(requested) = keyspaces
            .live
            .len()
            .checked_add(1)
            .and_then(|count| u64::try_from(count).ok())
        else {
            return Err(crate::Error::policy_denied(
                StorageResource::ApplicationKeyspaces,
                u64::MAX,
                limit,
            ));
        };
        if requested > limit {
            return Err(crate::Error::policy_denied(
                StorageResource::ApplicationKeyspaces,
                requested,
                limit,
            ));
        }
        Ok(())
    }

    pub(crate) fn publish(
        registry: &SharedKeyspaces,
        name: KeyspaceKey,
        handle: Keyspace,
    ) -> Keyspace {
        let mut keyspaces = registry.write().expect("lock is poisoned");
        debug_assert_eq!(&name, handle.name());
        let replaced = keyspaces.live.insert(name, handle.clone());
        assert!(
            replaced.is_none(),
            "serialized keyspace publication replaced a live keyspace"
        );
        handle
    }
}

impl Deref for Keyspaces {
    type Target = HashMap<KeyspaceKey, Keyspace>;

    fn deref(&self) -> &Self::Target {
        &self.live
    }
}

impl DerefMut for Keyspaces {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.live
    }
}
