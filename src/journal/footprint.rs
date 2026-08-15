// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::entry::checked_atomic_batch_append_bytes;

/// Conservative maximum encoded journal bytes appended by one atomic batch.
///
/// Construct this format-owned value from the exact batch record count and aggregate encoded key
/// and value bytes before a batch is allocated. It includes Fjall's start and end markers and one
/// item's fixed framing per record. LZ4 compression cannot increase this result because the journal
/// writer falls back to the uncompressed encoded item when needed.
///
/// This is not a physical-allocation, compression-result, journal-rotation, flush, or compaction
/// estimate. It owns no application admission policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalAppendFootprint {
    max_encoded_bytes: u64,
}

impl JournalAppendFootprint {
    /// Computes the conservative maximum encoded journal append bytes for one atomic batch.
    ///
    /// An empty batch with zero aggregate bytes appends nothing and has a zero footprint. Values
    /// that cannot be represented by Fjall's journal batch framing or whose calculation overflows
    /// return a checked configuration error.
    pub fn try_from_batch_totals(
        record_count: u64,
        key_bytes: u64,
        value_bytes: u64,
    ) -> crate::Result<Self> {
        if record_count > u64::from(u32::MAX) {
            return Err(crate::Error::invalid_journal_append_footprint(
                "record count exceeds journal batch framing",
            ));
        }

        let aggregate_key_value_bytes = key_bytes.checked_add(value_bytes).ok_or_else(|| {
            crate::Error::invalid_journal_append_footprint(
                "aggregate encoded key and value bytes overflow",
            )
        })?;
        let max_encoded_bytes =
            checked_atomic_batch_append_bytes(record_count, aggregate_key_value_bytes).ok_or_else(
                || {
                    crate::Error::invalid_journal_append_footprint(
                        "journal append footprint arithmetic overflow or zero-record payload",
                    )
                },
            )?;

        Ok(Self { max_encoded_bytes })
    }

    /// Returns the conservative maximum encoded journal bytes appended by the batch.
    #[must_use]
    pub const fn max_encoded_bytes(self) -> u64 {
        self.max_encoded_bytes
    }
}
