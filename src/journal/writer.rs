// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::entry::{
    serialize_marker_item, Entry, Tag, CLEAR_BYTES, END_BYTES, ITEM_FIXED_BYTES, START_BYTES,
};
mod lifecycle;

use crate::{
    batch::item::Item as BatchItem,
    file::fsync_directory,
    journal::recovery::{revalidate_journal_file, JournalId},
    keyspace::InternalKeyspaceId,
    StoragePolicy,
};
use byteorder::{LittleEndian, WriteBytesExt};
use lsm_tree::coding::Encode;
use lsm_tree::{CompressionType, SeqNo, ValueType};
use std::{
    fs::File,
    hash::Hasher,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};

// TODO: this should be a database configuration
pub const PRE_ALLOCATED_BYTES: u64 = 64 * 1_024 * 1_024;

pub const JOURNAL_BUFFER_BYTES: usize = 8 * 1_024;

pub(crate) fn abort_created_file(
    root: &Path,
    journal_id: JournalId,
    primary: crate::Error,
) -> crate::Error {
    let cleanup = (|| -> std::io::Result<()> {
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_journal_file_removal()?;

        let target = revalidate_journal_file(root, journal_id)
            .map_err(|_| std::io::Error::other("journal cleanup target changed"))?;
        std::fs::remove_file(target)
    })()
    .and_then(|()| fsync_directory(root));
    match cleanup {
        Ok(()) => primary,
        Err(cleanup) => crate::Error::cleanup_failed(primary, cleanup),
    }
}

#[cfg(feature = "lz4")]
pub(crate) fn lz4_encoded_len_is_representable(encoded_len: usize) -> bool {
    u32::try_from(encoded_len).is_ok()
}

#[cfg(feature = "lz4")]
fn should_keep_lz4_encoded_value(encoded_len: usize, plain_len: usize) -> bool {
    encoded_len < plain_len
}

pub struct Writer {
    pub(crate) path: PathBuf,
    file: BufWriter<File>,
    buf: Vec<u8>,
    is_buffer_dirty: bool,

    compression: CompressionType,
    compression_threshold: usize,
    storage_policy: StoragePolicy,
}

/// The persist mode allows setting the durability guarantee of previous writes
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PersistMode {
    /// Flushes data to OS buffers. This allows the OS to write out data in case of an
    /// application crash.
    ///
    /// When this function returns, data is **not** guaranteed to be persisted in case
    /// of a power loss event or OS crash.
    Buffer,

    /// Flushes data using `fdatasync`.
    ///
    /// Use if you know that `fdatasync` is sufficient for your file system and/or operating system.
    SyncData,

    /// Flushes data + metadata using `fsync`.
    SyncAll,
}

impl Writer {
    fn selected_compression(&self, value: &[u8]) -> CompressionType {
        if self.compression_threshold > 0 && value.len() >= self.compression_threshold {
            self.compression
        } else {
            CompressionType::None
        }
    }

    fn prepare_record_workspace(&mut self, workspace_len: usize) {
        self.buf.clear();
        if self.buf.capacity() < workspace_len {
            self.buf.reserve_exact(workspace_len);
        }
    }

    fn encode_item_record(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        key: &[u8],
        value: &[u8],
        value_type: ValueType,
    ) -> crate::Result<()> {
        self.storage_policy
            .validate_journal_record_input(key, value)?;

        let compression = self.selected_compression(value);
        match compression {
            CompressionType::None => {
                self.encode_plain_item_record(keyspace_id, key, value, value_type)
            }
            #[cfg(feature = "lz4")]
            CompressionType::Lz4 => {
                self.encode_lz4_item_record(keyspace_id, key, value, value_type)
            }
        }
    }

    fn encode_plain_item_record(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        key: &[u8],
        value: &[u8],
        value_type: ValueType,
    ) -> crate::Result<()> {
        let requested = ITEM_FIXED_BYTES
            .checked_add(u64::try_from(key.len()).unwrap_or(u64::MAX))
            .and_then(|len| len.checked_add(u64::try_from(value.len()).unwrap_or(u64::MAX)))
            .unwrap_or(u64::MAX);
        self.storage_policy
            .validate_encoded_journal_record(requested)?;

        let workspace_len =
            usize::try_from(requested).map_err(|_| crate::Error::unrecoverable())?;
        self.prepare_record_workspace(workspace_len);
        serialize_marker_item(
            &mut self.buf,
            keyspace_id,
            key,
            value,
            value_type,
            CompressionType::None,
        )
        .map_err(crate::Error::from_storage_mutation)?;
        debug_assert_eq!(requested, u64::try_from(self.buf.len()).unwrap_or(u64::MAX));
        Ok(())
    }

    #[cfg(feature = "lz4")]
    fn encode_lz4_item_record(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        key: &[u8],
        value: &[u8],
        value_type: ValueType,
    ) -> crate::Result<()> {
        let maximum = lz4_flex::block::get_maximum_output_size(value.len());
        let value_offset_u64 = ITEM_FIXED_BYTES
            .checked_add(u64::try_from(key.len()).unwrap_or(u64::MAX))
            .unwrap_or(u64::MAX);
        let encoded_limit = self.storage_policy.max_encoded_journal_record_bytes();
        self.buf.clear();

        if value_offset_u64 > encoded_limit {
            let mut no_workspace = [];
            let encoded_len = match lz4_flex::block::compress_into_bounded(value, &mut no_workspace)
            {
                Ok(encoded_len) => encoded_len,
                Err(error) => error.required(),
            };
            if !lz4_encoded_len_is_representable(encoded_len) {
                return self.encode_plain_item_record(keyspace_id, key, value, value_type);
            }
            let requested = value_offset_u64
                .checked_add(u64::try_from(encoded_len).unwrap_or(u64::MAX))
                .unwrap_or(u64::MAX);
            return Err(crate::Error::policy_denied(
                crate::StorageResource::EncodedJournalRecordBytes,
                requested,
                encoded_limit,
            ));
        }

        let value_offset =
            usize::try_from(value_offset_u64).map_err(|_| crate::Error::unrecoverable())?;
        let available_value_bytes = usize::try_from(encoded_limit - value_offset_u64)
            .unwrap_or(usize::MAX)
            .min(maximum)
            .min(usize::try_from(u32::MAX).unwrap_or(usize::MAX));
        let workspace_len = value_offset
            .checked_add(available_value_bytes)
            .ok_or(crate::Error::unrecoverable())?;
        self.prepare_record_workspace(workspace_len);

        self.buf.write_u8(Tag::Item.into())?;
        self.buf.write_u8(u8::from(value_type))?;
        CompressionType::Lz4
            .encode_into(&mut self.buf)
            .map_err(crate::Error::from_storage_mutation)?;
        self.buf.write_u64::<LittleEndian>(keyspace_id)?;
        self.buf.write_u16::<LittleEndian>(
            u16::try_from(key.len())
                .map_err(|_| lsm_tree::Error::InvalidUserKeyLength {
                    requested: u64::try_from(key.len()).unwrap_or(u64::MAX),
                })
                .map_err(crate::Error::from_storage_mutation)?,
        )?;
        self.buf.write_u32::<LittleEndian>(
            u32::try_from(value.len())
                .map_err(|_| lsm_tree::Error::InvalidUserValueLength {
                    requested: u64::try_from(value.len()).unwrap_or(u64::MAX),
                })
                .map_err(crate::Error::from_storage_mutation)?,
        )?;
        let encoded_len_offset = self.buf.len();
        self.buf.write_u32::<LittleEndian>(0)?;
        self.buf.extend_from_slice(key);

        debug_assert_eq!(value_offset, self.buf.len());
        self.buf.resize(workspace_len, 0);
        let encoded_len =
            match lz4_flex::block::compress_into_bounded(value, &mut self.buf[value_offset..]) {
                Ok(encoded_len) => encoded_len,
                Err(error) => {
                    self.buf.clear();
                    let plain_requested = value_offset_u64
                        .checked_add(u64::try_from(value.len()).unwrap_or(u64::MAX))
                        .unwrap_or(u64::MAX);
                    if !lz4_encoded_len_is_representable(error.required())
                        || (!should_keep_lz4_encoded_value(error.required(), value.len())
                            && plain_requested <= encoded_limit)
                    {
                        return self.encode_plain_item_record(keyspace_id, key, value, value_type);
                    }
                    let requested = value_offset_u64
                        .checked_add(u64::try_from(error.required()).unwrap_or(u64::MAX))
                        .unwrap_or(u64::MAX);
                    return Err(crate::Error::policy_denied(
                        crate::StorageResource::EncodedJournalRecordBytes,
                        requested,
                        encoded_limit,
                    ));
                }
            };
        if !should_keep_lz4_encoded_value(encoded_len, value.len()) {
            self.buf.clear();
            return self.encode_plain_item_record(keyspace_id, key, value, value_type);
        }
        let encoded_len_u32 =
            u32::try_from(encoded_len).map_err(|_| crate::Error::unrecoverable())?;
        let requested = u64::try_from(value_offset)
            .ok()
            .and_then(|prefix| {
                u64::try_from(encoded_len)
                    .ok()
                    .and_then(|encoded| prefix.checked_add(encoded))
            })
            .unwrap_or(u64::MAX);
        debug_assert!(self
            .storage_policy
            .validate_encoded_journal_record(requested)
            .is_ok());

        self.buf[encoded_len_offset..encoded_len_offset + 4]
            .copy_from_slice(&encoded_len_u32.to_le_bytes());
        self.buf.truncate(value_offset + encoded_len);
        Ok(())
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn record_workspace_state(&self) -> (usize, usize) {
        (self.buf.len(), self.buf.capacity())
    }

    /// Writes a batch start marker to the journal
    fn write_start(&mut self, item_count: u32, seqno: SeqNo) -> Result<usize, crate::Error> {
        debug_assert!(self.buf.is_empty());

        let mut encoded = [0_u8; START_BYTES];
        let mut output = encoded.as_mut_slice();
        Entry::Start { item_count, seqno }.encode_into(&mut output)?;
        debug_assert!(output.is_empty());

        self.file.write_all(&encoded)?;

        Ok(encoded.len())
    }

    /// Writes a batch end marker to the journal
    fn write_end(&mut self, checksum: u64) -> Result<usize, crate::Error> {
        debug_assert!(self.buf.is_empty());

        let mut encoded = [0_u8; END_BYTES];
        let mut output = encoded.as_mut_slice();
        Entry::End(checksum).encode_into(&mut output)?;
        debug_assert!(output.is_empty());

        self.file.write_all(&encoded)?;

        Ok(encoded.len())
    }

    pub(crate) fn prepare_raw_record(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        key: &[u8],
        value: &[u8],
        value_type: ValueType,
    ) -> crate::Result<Vec<u8>> {
        self.storage_policy.validate_batch_record_count(1)?;
        self.storage_policy
            .validate_batch_key_bytes(u64::try_from(key.len()).unwrap_or(u64::MAX))?;
        self.storage_policy
            .validate_batch_value_bytes(u64::try_from(value.len()).unwrap_or(u64::MAX))?;
        self.encode_item_record(keyspace_id, key, value, value_type)?;
        Ok(std::mem::take(&mut self.buf))
    }

    pub(crate) fn preflight_clear(&mut self) -> crate::Result<()> {
        self.storage_policy.validate_batch_record_count(1)?;
        self.storage_policy
            .validate_encoded_journal_record(CLEAR_BYTES)
    }

    pub(crate) fn preflight_batch<'a, I>(
        &mut self,
        items: I,
        batch_size: usize,
    ) -> crate::Result<()>
    where
        I: Iterator<Item = &'a BatchItem>,
    {
        let requested = u64::try_from(batch_size).unwrap_or(u64::MAX);
        let result = (|| {
            self.storage_policy.validate_batch_record_count(requested)?;

            let mut observed = 0_u64;
            let mut aggregate_key_bytes = 0_u64;
            let mut aggregate_value_bytes = 0_u64;
            for item in items {
                observed = observed
                    .checked_add(1)
                    .ok_or(crate::Error::unrecoverable())?;
                aggregate_key_bytes = aggregate_key_bytes
                    .checked_add(u64::try_from(item.key.len()).unwrap_or(u64::MAX))
                    .unwrap_or(u64::MAX);
                aggregate_value_bytes = aggregate_value_bytes
                    .checked_add(u64::try_from(item.value.len()).unwrap_or(u64::MAX))
                    .unwrap_or(u64::MAX);
                self.storage_policy
                    .validate_batch_key_bytes(aggregate_key_bytes)?;
                self.storage_policy
                    .validate_batch_value_bytes(aggregate_value_bytes)?;
                self.encode_item_record(
                    item.keyspace.id,
                    item.key.as_ref(),
                    item.value.as_ref(),
                    item.value_type,
                )?;
            }
            if observed != requested {
                return Err(crate::Error::unrecoverable());
            }
            Ok(())
        })();
        self.buf.clear();
        result
    }

    pub(crate) fn write_prepared_raw(
        &mut self,
        encoded_record: Vec<u8>,
        seqno: u64,
    ) -> crate::Result<usize> {
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_journal_write()?;

        self.is_buffer_dirty = true;

        let mut hasher = xxhash_rust::xxh3::Xxh3::default();
        let mut byte_count = 0;

        byte_count += self.write_start(1, seqno)?;
        self.buf = encoded_record;

        self.file.write_all(&self.buf)?;

        hasher.update(&self.buf);
        byte_count += self.buf.len();

        self.buf.clear();
        let checksum = hasher.finish();
        byte_count += self.write_end(checksum)?;

        Ok(byte_count)
    }

    pub(crate) fn write_clear(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        seqno: SeqNo,
    ) -> crate::Result<usize> {
        self.preflight_clear()?;
        self.prepare_record_workspace(
            usize::try_from(CLEAR_BYTES).map_err(|_| crate::Error::unrecoverable())?,
        );
        Entry::Clear { keyspace_id }.encode_into(&mut self.buf)?;
        let encoded_record = std::mem::take(&mut self.buf);

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_journal_write()?;

        self.is_buffer_dirty = true;

        let mut hasher = xxhash_rust::xxh3::Xxh3::default();
        let mut byte_count = 0;

        byte_count += self.write_start(1, seqno)?;
        self.buf = encoded_record;
        self.file.write_all(&self.buf)?;
        hasher.update(&self.buf);
        byte_count += self.buf.len();

        self.buf.clear();
        let checksum = hasher.finish();
        byte_count += self.write_end(checksum)?;

        Ok(byte_count)
    }

    #[cfg(test)]
    pub fn write_batch<'a, I>(
        &mut self,
        items: I,
        batch_size: usize,
        seqno: SeqNo,
    ) -> crate::Result<usize>
    where
        I: Iterator<Item = &'a BatchItem> + Clone,
    {
        self.preflight_batch(items.clone(), batch_size)?;
        self.write_batch_preflighted(items, batch_size, seqno)
    }

    pub(crate) fn write_batch_preflighted<'a, I>(
        &mut self,
        items: I,
        batch_size: usize,
        seqno: SeqNo,
    ) -> crate::Result<usize>
    where
        I: Iterator<Item = &'a BatchItem> + Clone,
    {
        if batch_size == 0 {
            return Ok(0);
        }

        let requested = u64::try_from(batch_size).unwrap_or(u64::MAX);
        self.buf.clear();
        let item_count = u32::try_from(batch_size).map_err(|_| {
            crate::Error::policy_denied(
                crate::StorageResource::AtomicBatchRecords,
                requested,
                u64::from(self.storage_policy.max_atomic_batch_records()),
            )
        })?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_journal_write()?;

        self.is_buffer_dirty = true;

        let mut hasher = xxhash_rust::xxh3::Xxh3::default();
        let mut byte_count = 0;

        byte_count += self.write_start(item_count, seqno)?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_batch_journal_write(
            crate::test_faults::BatchJournalFaultPoint::AfterStart,
        )?;
        self.buf.clear();

        let mut written_records = 0_u32;
        for item in items {
            debug_assert!(self.buf.is_empty());

            self.encode_item_record(
                item.keyspace.id,
                item.key.as_ref(),
                item.value.as_ref(),
                item.value_type,
            )?;

            self.file.write_all(&self.buf)?;

            hasher.update(&self.buf);
            byte_count += self.buf.len();

            self.buf.clear();
            written_records = written_records
                .checked_add(1)
                .ok_or(crate::Error::unrecoverable())?;
            #[cfg(feature = "test-faults")]
            if let Some(written_records) = std::num::NonZeroU32::new(written_records) {
                crate::test_faults::maybe_fail_batch_journal_write(
                    crate::test_faults::BatchJournalFaultPoint::AfterRecords(written_records),
                )?;
            }
        }
        debug_assert_eq!(written_records, item_count);

        let checksum = hasher.finish();
        byte_count += self.write_end(checksum)?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_batch_journal_write(
            crate::test_faults::BatchJournalFaultPoint::AfterEnd,
        )?;

        Ok(byte_count)
    }
}

#[cfg(all(test, feature = "lz4"))]
mod tests {
    use super::should_keep_lz4_encoded_value;

    fn incompressible_bytes(len: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_u32;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect()
    }

    #[test]
    fn expanding_lz4_output_selects_the_plain_record() {
        let value = incompressible_bytes(8 * 1_024);
        let encoded_len = lz4_flex::block::compress(&value).len();

        assert!(encoded_len > value.len());
        assert!(!should_keep_lz4_encoded_value(encoded_len, value.len()));
    }
}
