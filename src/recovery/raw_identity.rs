// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::PreparedKeyspace;
use crate::keyspace::InternalKeyspaceId;
use lsm_tree::MemtableCharge;
use std::io::{Read, Seek, SeekFrom};

pub(super) const RAW_CHUNK_BYTES: usize = 8 * 1_024;

pub(super) enum RawBatchRecord {
    Item(RawBatchItem),
    Clear {
        keyspace_id: InternalKeyspaceId,
        catalog_position: Option<usize>,
    },
}

pub(super) struct RawBatchItem {
    pub(super) keyspace_id: InternalKeyspaceId,
    pub(super) catalog_position: Option<usize>,
    pub(super) raw_key_offset: u64,
    pub(super) raw_key_len: u64,
    pub(super) encoded_value_len: u64,
    pub(super) decoded_value_len: u64,
    pub(super) charge: MemtableCharge,
    pub(super) fingerprint: u64,
}

pub(super) struct RawIdentityWorkspace {
    pub(super) bytes: [u8; RAW_CHUNK_BYTES],
    pub(super) compare: [u8; RAW_CHUNK_BYTES],
}

impl Default for RawIdentityWorkspace {
    fn default() -> Self {
        Self {
            bytes: [0; RAW_CHUNK_BYTES],
            compare: [0; RAW_CHUNK_BYTES],
        }
    }
}

pub(super) fn catalog_position(
    keyspaces: &[PreparedKeyspace],
    keyspace_id: InternalKeyspaceId,
) -> Option<usize> {
    keyspaces
        .binary_search_by_key(&keyspace_id, |keyspace| keyspace.id)
        .ok()
}

pub(super) fn has_later_equal_item<R: Read + Seek>(
    reader: &mut R,
    workspace: &mut RawIdentityWorkspace,
    item: &RawBatchItem,
    later: &[RawBatchRecord],
) -> crate::Result<bool> {
    for candidate in later {
        let RawBatchRecord::Item(candidate) = candidate else {
            continue;
        };
        if item.catalog_position != candidate.catalog_position
            || item.keyspace_id != candidate.keyspace_id
            || item.raw_key_len != candidate.raw_key_len
            || item.fingerprint != candidate.fingerprint
        {
            continue;
        }
        if raw_keys_equal(reader, workspace, item, candidate)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn raw_keys_equal<R: Read + Seek>(
    reader: &mut R,
    workspace: &mut RawIdentityWorkspace,
    left: &RawBatchItem,
    right: &RawBatchItem,
) -> crate::Result<bool> {
    let return_position = reader.stream_position()?;
    let result = (|| {
        let mut compared = 0_u64;
        while compared < left.raw_key_len {
            let remaining = left.raw_key_len - compared;
            let chunk_len = usize::try_from(remaining.min(RAW_CHUNK_BYTES as u64))
                .map_err(|_| crate::Error::unrecoverable())?;
            let left_position = left
                .raw_key_offset
                .checked_add(compared)
                .ok_or(crate::Error::unrecoverable())?;
            let right_position = right
                .raw_key_offset
                .checked_add(compared)
                .ok_or(crate::Error::unrecoverable())?;

            reader.seek(SeekFrom::Start(left_position))?;
            reader.read_exact(&mut workspace.bytes[..chunk_len])?;
            reader.seek(SeekFrom::Start(right_position))?;
            reader.read_exact(&mut workspace.compare[..chunk_len])?;
            if workspace.bytes[..chunk_len] != workspace.compare[..chunk_len] {
                return Ok(false);
            }
            compared = compared
                .checked_add(u64::try_from(chunk_len).map_err(|_| crate::Error::unrecoverable())?)
                .ok_or(crate::Error::unrecoverable())?;
        }
        Ok(true)
    })();
    reader.seek(SeekFrom::Start(return_position))?;
    result
}

pub(super) fn raw_value_offset(item: &RawBatchItem) -> crate::Result<u64> {
    item.raw_key_offset
        .checked_add(item.raw_key_len)
        .ok_or(crate::Error::unrecoverable())
}
