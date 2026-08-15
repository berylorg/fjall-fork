#![allow(dead_code)]

use std::path::{Path, PathBuf};

pub const VALUE: u8 = 0;
pub const TOMBSTONE: u8 = 1;
pub const WEAK_TOMBSTONE: u8 = 2;
pub const INDIRECTION: u8 = 4;
pub const NONE: u8 = 0;
pub const LZ4: u8 = 1;

#[derive(Clone)]
pub struct RawItem {
    pub value_type: u8,
    pub compression: u8,
    pub keyspace_id: u64,
    pub key: Vec<u8>,
    pub decoded_value_len: u32,
    pub encoded_value: Vec<u8>,
}

#[derive(Clone)]
pub enum RawRecord {
    Item(RawItem),
    Clear(u64),
}

impl RawRecord {
    pub fn value(keyspace_id: u64, key: &[u8], value: &[u8]) -> Self {
        Self::Item(RawItem {
            value_type: VALUE,
            compression: NONE,
            keyspace_id,
            key: key.to_vec(),
            decoded_value_len: u32::try_from(value.len()).unwrap_or(u32::MAX),
            encoded_value: value.to_vec(),
        })
    }

    pub fn encoded_value(
        keyspace_id: u64,
        key: &[u8],
        compression: u8,
        decoded_value_len: u32,
        encoded_value: &[u8],
    ) -> Self {
        Self::Item(RawItem {
            value_type: VALUE,
            compression,
            keyspace_id,
            key: key.to_vec(),
            decoded_value_len,
            encoded_value: encoded_value.to_vec(),
        })
    }

    pub fn tombstone(keyspace_id: u64, key: &[u8]) -> Self {
        Self::Item(RawItem {
            value_type: TOMBSTONE,
            compression: NONE,
            keyspace_id,
            key: key.to_vec(),
            decoded_value_len: 0,
            encoded_value: Vec::new(),
        })
    }

    pub fn clear(keyspace_id: u64) -> Self {
        Self::Clear(keyspace_id)
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Item(item) => {
                let mut encoded = vec![2, item.value_type, item.compression];
                encoded.extend(item.keyspace_id.to_le_bytes());
                encoded.extend(
                    u16::try_from(item.key.len())
                        .unwrap_or(u16::MAX)
                        .to_le_bytes(),
                );
                encoded.extend(item.decoded_value_len.to_le_bytes());
                encoded.extend(
                    u32::try_from(item.encoded_value.len())
                        .unwrap_or(u32::MAX)
                        .to_le_bytes(),
                );
                encoded.extend(&item.key);
                encoded.extend(&item.encoded_value);
                encoded
            }
            Self::Clear(keyspace_id) => {
                let mut encoded = vec![4];
                encoded.extend(keyspace_id.to_le_bytes());
                encoded
            }
        }
    }
}

pub fn batch(seqno: u64, records: &[RawRecord]) -> Vec<u8> {
    batch_with(
        seqno,
        u32::try_from(records.len()).unwrap_or(u32::MAX),
        records,
        None,
        *b"FJL\x03",
    )
}

pub fn batch_with(
    seqno: u64,
    declared_count: u32,
    records: &[RawRecord],
    checksum_override: Option<u64>,
    trailer: [u8; 4],
) -> Vec<u8> {
    let encoded_records = records.iter().map(RawRecord::encode).collect::<Vec<_>>();
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    use std::hash::Hasher;
    for record in &encoded_records {
        hasher.update(record);
    }

    let mut encoded = vec![1];
    encoded.extend(declared_count.to_le_bytes());
    encoded.extend(seqno.to_le_bytes());
    for record in encoded_records {
        encoded.extend(record);
    }
    encoded.push(3);
    encoded.extend(
        checksum_override
            .unwrap_or_else(|| hasher.finish())
            .to_le_bytes(),
    );
    encoded.extend(trailer);
    encoded
}

pub fn write_journal(path: impl AsRef<Path>, bytes: &[u8]) -> std::io::Result<()> {
    let path = path.as_ref();
    std::fs::write(path, bytes)?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .sync_all()
}

pub fn policy(
    batch_records: u32,
    encoded_record_bytes: u64,
    decoded_record_bytes: u64,
    memtable_payload_bytes: u64,
    memtable_records: u64,
) -> fjall::StoragePolicy {
    super::storage_policy_with(super::StoragePolicyDimensions {
        batch_records,
        journal_encoded_bytes: encoded_record_bytes,
        journal_decoded_bytes: decoded_record_bytes,
        memtable_payload_bytes,
        memtable_records,
        ..super::StoragePolicyDimensions::STANDARD
    })
}

pub fn snapshot_tree(root: &Path) -> std::io::Result<Vec<(PathBuf, Option<Vec<u8>>)>> {
    let mut snapshot = Vec::new();
    snapshot_directory(root, root, &mut snapshot)?;
    snapshot.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    Ok(snapshot)
}

fn snapshot_directory(
    root: &Path,
    directory: &Path,
    snapshot: &mut Vec<(PathBuf, Option<Vec<u8>>)>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let relative = path
            .strip_prefix(root)
            .map_err(std::io::Error::other)?
            .to_path_buf();
        if entry.file_type()?.is_dir() {
            snapshot.push((relative, None));
            snapshot_directory(root, &path, snapshot)?;
        } else {
            snapshot.push((relative, Some(std::fs::read(path)?)));
        }
    }
    Ok(())
}
