// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::Keyspace;
use lsm_tree::ValueType;

#[derive(PartialEq, Eq)]
pub struct Item {
    /// Keyspace
    pub keyspace: Keyspace,

    /// Exact admitted user-key backing.
    pub key: Box<[u8]>,

    /// Exact admitted user-value backing.
    pub value: Box<[u8]>,

    /// Tombstone marker - if this is true, the value has been deleted
    pub value_type: ValueType,
}

impl std::fmt::Debug for Item {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{:?}:{} => {:?}",
            self.keyspace.id,
            self.key,
            match self.value_type {
                ValueType::Value => "V",
                ValueType::Tombstone => "T",
                ValueType::WeakTombstone => "W",
                ValueType::Indirection => "Vb",
            },
            self.value
        )
    }
}

impl Item {
    pub(super) fn from_admitted_owned(
        keyspace: Keyspace,
        key: Box<[u8]>,
        value: Box<[u8]>,
        value_type: ValueType,
    ) -> Self {
        Self {
            keyspace,
            key,
            value,
            value_type,
        }
    }
}
