// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    keyspace::{
        options::recovery::{StoredConfigField, StoredConfigFields},
        InternalKeyspaceId, KeyspaceKey,
    },
    StoragePolicy,
};
use lsm_tree::SeqNo;

pub(super) struct PreparedCatalogEntry {
    pub(super) id: InternalKeyspaceId,
    pub(super) name: KeyspaceKey,
    pub(super) config_fields: StoredConfigFields,
    pub(super) directory_seen: bool,
}

pub(super) fn prepared_catalog_entries(
    tree: &lsm_tree::PreparedTree<'_>,
    storage_policy: StoragePolicy,
) -> crate::Result<Vec<PreparedCatalogEntry>> {
    let mut count = 0_u64;
    let mut cursor = tree
        .prefix(*b"n", SeqNo::MAX)
        .map_err(crate::Error::from_storage_read)?;
    while let Some(current) = cursor.next().map_err(crate::Error::from_storage_read)? {
        let (key, value) = current.acquire().map_err(crate::Error::from_storage_read)?;
        validate_catalog_entry(&key, &value, storage_policy)?;
        count = count.checked_add(1).ok_or(crate::Error::unrecoverable())?;
        storage_policy.validate_application_keyspace_count(count)?;
    }

    let capacity = usize::try_from(count).map_err(|_| crate::Error::unrecoverable())?;
    let mut entries = Vec::with_capacity(capacity);
    let mut cursor = tree
        .prefix(*b"n", SeqNo::MAX)
        .map_err(crate::Error::from_storage_read)?;
    while let Some(current) = cursor.next().map_err(crate::Error::from_storage_read)? {
        let (key, value) = current.acquire().map_err(crate::Error::from_storage_read)?;
        let (id, name) = validate_catalog_entry(&key, &value, storage_policy)?;
        entries.push(PreparedCatalogEntry {
            id,
            name: name.into(),
            config_fields: StoredConfigFields::empty(),
            directory_seen: false,
        });
    }
    if entries.len() != capacity {
        return Err(crate::Error::unrecoverable());
    }

    entries.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    if entries.windows(2).any(|pair| pair[0].name == pair[1].name) {
        return Err(crate::Error::unrecoverable());
    }
    entries.sort_unstable_by_key(|entry| entry.id);
    if entries.windows(2).any(|pair| pair[0].id == pair[1].id) {
        return Err(crate::Error::unrecoverable());
    }

    Ok(entries)
}

fn validate_catalog_entry<'a>(
    key: &[u8],
    value: &'a [u8],
    storage_policy: StoragePolicy,
) -> crate::Result<(InternalKeyspaceId, &'a str)> {
    let id_bytes: [u8; std::mem::size_of::<InternalKeyspaceId>()] = key
        .get(1..)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(crate::Error::unrecoverable())?;
    if key.first() != Some(&b'n') {
        return Err(crate::Error::unrecoverable());
    }
    let id = InternalKeyspaceId::from_be_bytes(id_bytes);
    if id == 0 {
        return Err(crate::Error::unrecoverable());
    }
    let name = std::str::from_utf8(value).map_err(|_| crate::Error::unrecoverable())?;
    if !crate::keyspace::name::is_valid_keyspace_name(name) {
        return Err(crate::Error::unrecoverable());
    }
    storage_policy.validate_keyspace_name(name)?;
    Ok((id, name))
}

pub(super) fn prepared_catalog_config_fields(
    tree: &lsm_tree::PreparedTree<'_>,
    catalog: &mut [PreparedCatalogEntry],
) -> crate::Result<()> {
    let mut cursor = tree
        .prefix(*b"c", SeqNo::MAX)
        .map_err(crate::Error::from_storage_read)?;
    while let Some(current) = cursor.next().map_err(crate::Error::from_storage_read)? {
        let (keyspace_id, name) = prepared_config_key(current.key())?;
        let field = StoredConfigField::from_name(name).ok_or(crate::Error::unrecoverable())?;
        let position = catalog
            .binary_search_by_key(&keyspace_id, |entry| entry.id)
            .map_err(|_| crate::Error::unrecoverable())?;
        let entry = catalog
            .get_mut(position)
            .ok_or(crate::Error::unrecoverable())?;
        if !entry.config_fields.insert(field) {
            return Err(crate::Error::unrecoverable());
        }
    }

    for entry in catalog {
        let strategy = prepared_config_value(tree, entry.id, "compaction_strategy")?
            .ok_or(crate::Error::unrecoverable())?;
        let blob = prepared_config_value(tree, entry.id, "blob")?;
        let expected = StoredConfigFields::expected_for_persisted(&strategy, blob.as_deref())?;
        if entry.config_fields != expected {
            return Err(crate::Error::unrecoverable());
        }
    }

    Ok(())
}

fn prepared_config_key(key: &[u8]) -> crate::Result<(InternalKeyspaceId, &str)> {
    let id_end = 1_usize
        .checked_add(std::mem::size_of::<InternalKeyspaceId>())
        .ok_or(crate::Error::unrecoverable())?;
    if key.first() != Some(&b'c') || key.len() <= id_end {
        return Err(crate::Error::unrecoverable());
    }
    let id_bytes: [u8; std::mem::size_of::<InternalKeyspaceId>()] = key
        .get(1..id_end)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(crate::Error::unrecoverable())?;
    let keyspace_id = InternalKeyspaceId::from_be_bytes(id_bytes);
    if keyspace_id == 0 {
        return Err(crate::Error::unrecoverable());
    }
    let field = key
        .get(id_end..)
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .ok_or(crate::Error::unrecoverable())?;
    Ok((keyspace_id, field))
}

pub(super) fn prepared_config_value(
    tree: &lsm_tree::PreparedTree<'_>,
    keyspace_id: InternalKeyspaceId,
    name: &str,
) -> crate::Result<Option<lsm_tree::UserValue>> {
    let key = crate::meta_keyspace::encode_config_key(keyspace_id, name);
    tree.point(key, SeqNo::MAX)
        .map_err(crate::Error::from_storage_read)?
        .map(|point| {
            point
                .acquire()
                .map(|(_, value)| value)
                .map_err(crate::Error::from_storage_read)
        })
        .transpose()
}
