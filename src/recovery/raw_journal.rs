// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    raw_identity::{
        catalog_position, has_later_equal_item, RawBatchItem, RawBatchRecord, RawIdentityWorkspace,
        RAW_CHUNK_BYTES,
    },
    raw_record_validation::{
        validate_batch_decoding as validate_record_decoding, RawDecodeWorkspace,
    },
    PreparedKeyspace,
};
use crate::{
    file::MAGIC_BYTES,
    journal::{
        entry::{
            CLEAR_BODY_BYTES, CLEAR_BYTES, END_BYTES, ITEM_BODY_BYTES, ITEM_FIXED_BYTES,
            START_BYTES,
        },
        JournalId,
    },
    StoragePolicy,
};
use lsm_tree::{CompressionType, MemtableCharge, SeqNo, ValueType};
use std::{
    fs::File,
    hash::Hasher,
    io::{BufReader, Read, Seek, SeekFrom},
    path::Path,
};

const START_BODY_BYTES: usize = START_BYTES - 1;
const END_BODY_BYTES: usize = END_BYTES - 1;

#[derive(Debug, Eq, PartialEq)]
struct RawItemExtents {
    decoded_len: u64,
    encoded_len: u64,
    record_end: u64,
}

fn checked_raw_item_extents(
    raw_key_offset: u64,
    raw_key_len: u64,
    encoded_value_len: u64,
    decoded_value_len: u64,
) -> Option<RawItemExtents> {
    let decoded_len = raw_key_len.checked_add(decoded_value_len)?;
    let payload_len = raw_key_len.checked_add(encoded_value_len)?;
    let encoded_len = ITEM_FIXED_BYTES.checked_add(payload_len)?;
    let record_end = raw_key_offset.checked_add(payload_len)?;
    Some(RawItemExtents {
        decoded_len,
        encoded_len,
        record_end,
    })
}

pub(super) struct RawBatch {
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) seqno: SeqNo,
    pub(super) records: Vec<RawBatchRecord>,
    pub(super) pending_error: Option<crate::Error>,
}

pub(super) fn read_item_kinds<R: Read + Seek>(
    reader: &mut R,
    item: &RawBatchItem,
) -> crate::Result<(ValueType, CompressionType)> {
    let return_position = reader.stream_position()?;
    let result = (|| {
        let header_offset = item
            .raw_key_offset
            .checked_sub(ITEM_FIXED_BYTES)
            .ok_or(crate::Error::unrecoverable())?;
        reader.seek(SeekFrom::Start(header_offset))?;
        let mut tags = [0_u8; 3];
        reader.read_exact(&mut tags)?;
        if tags[0] != 2 {
            return Err(crate::Error::unrecoverable());
        }
        let value_type =
            ValueType::try_from(tags[1]).map_err(|()| crate::Error::unrecoverable())?;
        let compression = compression_from_tag(tags[2]).ok_or(crate::Error::unrecoverable())?;
        Ok((value_type, compression))
    })();
    reader.seek(SeekFrom::Start(return_position))?;
    result
}

pub(super) enum RawReadOutcome {
    End,
    Batch(RawBatch),
    MalformedTail,
}

pub(super) struct RawJournalReader {
    journal_id: JournalId,
    original_len: u64,
    reader: BufReader<File>,
    last_valid_pos: u64,
    identity_workspace: RawIdentityWorkspace,
    decode_workspace: RawDecodeWorkspace,
    revalidation: bool,
}

impl RawJournalReader {
    fn new(journal_id: JournalId, original_len: u64, reader: BufReader<File>) -> Self {
        #[cfg(feature = "test-faults")]
        crate::test_faults::observe_recovery_batch_workspace(RAW_CHUNK_BYTES, 0);
        Self {
            journal_id,
            original_len,
            reader,
            last_valid_pos: 0,
            identity_workspace: RawIdentityWorkspace::default(),
            decode_workspace: RawDecodeWorkspace::default(),
            revalidation: false,
        }
    }

    pub(super) fn open(journal_id: JournalId, path: &Path) -> crate::Result<Self> {
        let file = File::open(path)?;
        let original_len = file.metadata()?.len();
        Ok(Self::new(
            journal_id,
            original_len,
            BufReader::with_capacity(RAW_CHUNK_BYTES, file),
        ))
    }

    pub(super) fn open_admitted(
        path: &Path,
        journal_id: JournalId,
        original_len: u64,
        admitted_len: u64,
    ) -> crate::Result<Self> {
        let file = File::open(path)?;
        if file.metadata()?.len() != original_len {
            return Err(crate::Error::unrecoverable());
        }
        let mut reader = Self::new(
            journal_id,
            admitted_len,
            BufReader::with_capacity(RAW_CHUNK_BYTES, file),
        );
        reader.revalidation = true;
        Ok(reader)
    }

    pub(super) fn mark_admitted(&mut self, end: u64) {
        self.last_valid_pos = end;
    }

    pub(super) fn admitted_len(&self) -> u64 {
        self.last_valid_pos
    }

    pub(super) fn into_admitted_parts(self) -> (JournalId, u64, u64) {
        (self.journal_id, self.original_len, self.last_valid_pos)
    }

    pub(super) fn read_next_batch(
        &mut self,
        keyspaces: &[PreparedKeyspace],
        policy: StoragePolicy,
    ) -> crate::Result<RawReadOutcome> {
        let start = self.reader.stream_position()?;
        if start == self.original_len {
            return Ok(RawReadOutcome::End);
        }
        if start > self.original_len {
            return Err(crate::Error::unrecoverable());
        }

        let mut tag = [0_u8; 1];
        if !self.read_exact_or_tail(&mut tag)? || tag[0] != 1 {
            return Ok(RawReadOutcome::MalformedTail);
        }

        let mut header = [0_u8; START_BODY_BYTES];
        if !self.read_exact_or_tail(&mut header)? {
            return Ok(RawReadOutcome::MalformedTail);
        }
        let item_count = u32::from_le_bytes(
            header[..4]
                .try_into()
                .map_err(|_| crate::Error::unrecoverable())?,
        );
        let seqno = u64::from_le_bytes(
            header[4..]
                .try_into()
                .map_err(|_| crate::Error::unrecoverable())?,
        );
        self.read_batch_body(keyspaces, policy, start, item_count, seqno)
    }

    pub(super) fn is_final_item(
        &mut self,
        records: &[RawBatchRecord],
        position: usize,
    ) -> crate::Result<bool> {
        let Some(RawBatchRecord::Item(item)) = records.get(position) else {
            return Err(crate::Error::unrecoverable());
        };
        Ok(!has_later_equal_item(
            &mut self.reader,
            &mut self.identity_workspace,
            item,
            &records[position.saturating_add(1)..],
        )?)
    }

    fn read_batch_body(
        &mut self,
        keyspaces: &[PreparedKeyspace],
        policy: StoragePolicy,
        start: u64,
        item_count: u32,
        seqno: SeqNo,
    ) -> crate::Result<RawReadOutcome> {
        let mut pending_error = policy
            .validate_batch_record_count(u64::from(item_count))
            .err();
        let mut records = if pending_error.is_none() {
            let capacity =
                usize::try_from(item_count).map_err(|_| crate::Error::unrecoverable())?;
            let records = Vec::with_capacity(capacity);
            #[cfg(feature = "test-faults")]
            crate::test_faults::observe_recovery_batch_workspace(
                RAW_CHUNK_BYTES,
                records.capacity(),
            );
            Some(records)
        } else {
            None
        };
        let mut checksum = xxhash_rust::xxh3::Xxh3::new();
        let mut semantic_invalid = false;
        let mut observed = 0_u32;
        let mut aggregate_key_bytes = 0_u64;
        let mut aggregate_value_bytes = 0_u64;

        loop {
            let mut tag = [0_u8; 1];
            if !self.read_exact_or_tail(&mut tag)? {
                return Ok(RawReadOutcome::MalformedTail);
            }
            match tag[0] {
                2 => {
                    if observed >= item_count {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                    observed = observed
                        .checked_add(1)
                        .ok_or(crate::Error::unrecoverable())?;
                    checksum.update(&tag);
                    if !self.scan_item(
                        keyspaces,
                        policy,
                        &mut checksum,
                        &mut records,
                        &mut pending_error,
                        &mut semantic_invalid,
                        &mut aggregate_key_bytes,
                        &mut aggregate_value_bytes,
                    )? {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                }
                4 => {
                    if observed >= item_count {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                    observed = observed
                        .checked_add(1)
                        .ok_or(crate::Error::unrecoverable())?;
                    checksum.update(&tag);
                    if !self.scan_clear(
                        keyspaces,
                        policy,
                        &mut checksum,
                        &mut records,
                        &mut pending_error,
                        &mut semantic_invalid,
                    )? {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                }
                3 => {
                    if observed != item_count {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                    let mut end = [0_u8; END_BODY_BYTES];
                    if !self.read_exact_or_tail(&mut end)? {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                    let expected = u64::from_le_bytes(
                        end[..8]
                            .try_into()
                            .map_err(|_| crate::Error::unrecoverable())?,
                    );
                    let actual = checksum.finish();
                    #[cfg(feature = "test-faults")]
                    let actual = if self.revalidation {
                        crate::test_faults::maybe_fail_recovery_revalidation_checksum(actual)
                    } else {
                        actual
                    };
                    if &end[8..] != MAGIC_BYTES || actual != expected {
                        return Ok(RawReadOutcome::MalformedTail);
                    }
                    if semantic_invalid {
                        return Err(crate::Error::unrecoverable());
                    }
                    let records = records.unwrap_or_default();
                    if pending_error.is_none() {
                        if records.len()
                            != usize::try_from(item_count)
                                .map_err(|_| crate::Error::unrecoverable())?
                        {
                            return Err(crate::Error::unrecoverable());
                        }
                    }
                    return Ok(RawReadOutcome::Batch(RawBatch {
                        start,
                        end: self.reader.stream_position()?,
                        seqno,
                        records,
                        pending_error,
                    }));
                }
                _ => return Ok(RawReadOutcome::MalformedTail),
            }
        }
    }

    pub(super) fn validate_batch_decoding(
        &mut self,
        records: &[RawBatchRecord],
    ) -> crate::Result<bool> {
        validate_record_decoding(&mut self.reader, &mut self.decode_workspace, records)
    }

    fn scan_item(
        &mut self,
        keyspaces: &[PreparedKeyspace],
        policy: StoragePolicy,
        checksum: &mut xxhash_rust::xxh3::Xxh3,
        records: &mut Option<Vec<RawBatchRecord>>,
        pending_error: &mut Option<crate::Error>,
        semantic_invalid: &mut bool,
        aggregate_key_bytes: &mut u64,
        aggregate_value_bytes: &mut u64,
    ) -> crate::Result<bool> {
        let mut body = [0_u8; ITEM_BODY_BYTES];
        if !self.read_exact_or_tail(&mut body)? {
            return Ok(false);
        }
        checksum.update(&body);

        let value_type = match ValueType::try_from(body[0]) {
            Ok(value_type) => value_type,
            Err(()) => return Ok(false),
        };
        let Some(compression) = compression_from_tag(body[1]) else {
            return Ok(false);
        };
        let keyspace_id = u64::from_le_bytes(
            body[2..10]
                .try_into()
                .map_err(|_| crate::Error::unrecoverable())?,
        );
        let raw_key_len = u64::from(u16::from_le_bytes(
            body[10..12]
                .try_into()
                .map_err(|_| crate::Error::unrecoverable())?,
        ));
        let decoded_value_len = u64::from(u32::from_le_bytes(
            body[12..16]
                .try_into()
                .map_err(|_| crate::Error::unrecoverable())?,
        ));
        let encoded_value_len = u64::from(u32::from_le_bytes(
            body[16..20]
                .try_into()
                .map_err(|_| crate::Error::unrecoverable())?,
        ));

        if raw_key_len == 0
            || (compression == CompressionType::None && decoded_value_len != encoded_value_len)
            || (value_type.is_tombstone()
                && (compression != CompressionType::None
                    || decoded_value_len != 0
                    || encoded_value_len != 0))
        {
            return Ok(false);
        }
        if keyspace_id == 0 || value_type == ValueType::Indirection {
            *semantic_invalid = true;
        }

        let raw_key_offset = self.reader.stream_position()?;
        let extents = checked_raw_item_extents(
            raw_key_offset,
            raw_key_len,
            encoded_value_len,
            decoded_value_len,
        )
        .ok_or(crate::Error::unrecoverable())?;
        if extents.record_end > self.original_len {
            return Ok(false);
        }

        let mut fingerprint = xxhash_rust::xxh3::Xxh3::new();
        if !self.stream_hashed(raw_key_len, checksum, Some(&mut fingerprint))?
            || !self.stream_hashed(encoded_value_len, checksum, None)?
        {
            return Ok(false);
        }
        let fingerprint = recovery_key_fingerprint(fingerprint.finish());
        let charge = MemtableCharge::checked_for_record_lengths(
            raw_key_len,
            if value_type.is_tombstone() {
                0
            } else {
                decoded_value_len
            },
        )
        .ok_or(crate::Error::unrecoverable())?;

        *aggregate_key_bytes = aggregate_key_bytes
            .checked_add(raw_key_len)
            .unwrap_or(u64::MAX);
        *aggregate_value_bytes = aggregate_value_bytes
            .checked_add(decoded_value_len)
            .unwrap_or(u64::MAX);
        if pending_error.is_none() {
            if let Err(error) = policy.validate_batch_key_bytes(*aggregate_key_bytes) {
                *pending_error = Some(error);
            }
        }
        if pending_error.is_none() {
            if let Err(error) = policy.validate_batch_value_bytes(*aggregate_value_bytes) {
                *pending_error = Some(error);
            }
        }
        if pending_error.is_none() {
            if let Err(error) = policy.validate_decoded_journal_record_len(extents.decoded_len) {
                *pending_error = Some(error);
            }
        }
        if pending_error.is_none() {
            if let Err(error) = policy.validate_encoded_journal_record(extents.encoded_len) {
                *pending_error = Some(error);
            }
        }

        if let Some(records) = records {
            records.push(RawBatchRecord::Item(RawBatchItem {
                keyspace_id,
                catalog_position: catalog_position(keyspaces, keyspace_id),
                raw_key_offset,
                raw_key_len,
                encoded_value_len,
                decoded_value_len,
                charge,
                fingerprint,
            }));
        }
        Ok(true)
    }

    fn scan_clear(
        &mut self,
        keyspaces: &[PreparedKeyspace],
        policy: StoragePolicy,
        checksum: &mut xxhash_rust::xxh3::Xxh3,
        records: &mut Option<Vec<RawBatchRecord>>,
        pending_error: &mut Option<crate::Error>,
        semantic_invalid: &mut bool,
    ) -> crate::Result<bool> {
        let mut body = [0_u8; CLEAR_BODY_BYTES];
        if !self.read_exact_or_tail(&mut body)? {
            return Ok(false);
        }
        checksum.update(&body);
        let keyspace_id = u64::from_le_bytes(body);
        if keyspace_id == 0 {
            *semantic_invalid = true;
        }
        if pending_error.is_none() {
            if let Err(error) = policy.validate_encoded_journal_record(CLEAR_BYTES) {
                *pending_error = Some(error);
            }
        }
        if let Some(records) = records {
            records.push(RawBatchRecord::Clear {
                keyspace_id,
                catalog_position: catalog_position(keyspaces, keyspace_id),
            });
        }
        Ok(true)
    }

    fn stream_hashed(
        &mut self,
        len: u64,
        checksum: &mut xxhash_rust::xxh3::Xxh3,
        mut key_fingerprint: Option<&mut xxhash_rust::xxh3::Xxh3>,
    ) -> crate::Result<bool> {
        let mut remaining = len;
        while remaining > 0 {
            let chunk_len = usize::try_from(remaining.min(RAW_CHUNK_BYTES as u64))
                .map_err(|_| crate::Error::unrecoverable())?;
            match self
                .reader
                .read_exact(&mut self.identity_workspace.bytes[..chunk_len])
            {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(false);
                }
                Err(error) => return Err(error.into()),
            }
            let bytes = &self.identity_workspace.bytes[..chunk_len];
            checksum.update(bytes);
            if let Some(fingerprint) = key_fingerprint.as_deref_mut() {
                fingerprint.update(bytes);
            }
            remaining = remaining
                .checked_sub(u64::try_from(chunk_len).map_err(|_| crate::Error::unrecoverable())?)
                .ok_or(crate::Error::unrecoverable())?;
        }
        Ok(true)
    }

    fn read_exact_or_tail(&mut self, buf: &mut [u8]) -> crate::Result<bool> {
        match self.reader.read_exact(buf) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

fn compression_from_tag(tag: u8) -> Option<CompressionType> {
    match tag {
        0 => Some(CompressionType::None),
        #[cfg(feature = "lz4")]
        1 => Some(CompressionType::Lz4),
        _ => None,
    }
}

fn recovery_key_fingerprint(fingerprint: u64) -> u64 {
    #[cfg(feature = "test-faults")]
    {
        return crate::test_faults::recovery_key_fingerprint(fingerprint);
    }
    #[cfg(not(feature = "test-faults"))]
    fingerprint
}

#[cfg(test)]
mod tests {
    use super::{checked_raw_item_extents, RawItemExtents};
    use crate::journal::entry::ITEM_FIXED_BYTES;

    #[test]
    fn raw_item_extent_arithmetic_rejects_every_overflow() {
        assert!(checked_raw_item_extents(0, u64::MAX, 0, 1).is_none());
        assert!(checked_raw_item_extents(0, u64::MAX, 1, 0).is_none());
        assert!(checked_raw_item_extents(0, u64::MAX - ITEM_FIXED_BYTES + 1, 0, 0).is_none());
        assert!(checked_raw_item_extents(u64::MAX - 1, 1, 1, 0).is_none());

        assert_eq!(
            Some(RawItemExtents {
                decoded_len: 2,
                encoded_len: ITEM_FIXED_BYTES + 2,
                record_end: u64::MAX,
            }),
            checked_raw_item_extents(u64::MAX - 2, 1, 1, 1)
        );
    }
}
