// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_GENERATION: AtomicU64 = AtomicU64::new(0);
static JOURNAL_FAILURE: AtomicU64 = AtomicU64::new(0);
static JOURNAL_FAILURE_POINT: AtomicU64 = AtomicU64::new(0);
static PUBLICATION_FAILURE: AtomicU64 = AtomicU64::new(0);
static PUBLICATION_FAILURE_AFTER: AtomicU64 = AtomicU64::new(0);
static VISIBLE_PUBLICATION_FAILURE: AtomicU64 = AtomicU64::new(0);

const AFTER_START: u64 = 1;
const AFTER_RECORD_BASE: u64 = 2;
const AFTER_END: u64 = u64::MAX;

fn next_generation() -> u64 {
    NEXT_GENERATION
        .fetch_add(1, Ordering::Relaxed)
        .checked_add(1)
        .expect("test fault generation counter exhausted")
}

/// One deterministic batch-journal write boundary.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchJournalFaultPoint {
    /// After the batch start marker.
    AfterStart,
    /// After this many complete item records, before the end marker.
    AfterRecords(std::num::NonZeroU32),
    /// After the complete end marker has been accepted by the buffered writer.
    AfterEnd,
}

impl BatchJournalFaultPoint {
    fn encoded(self) -> u64 {
        match self {
            Self::AfterStart => AFTER_START,
            Self::AfterRecords(records) => AFTER_RECORD_BASE + u64::from(records.get()),
            Self::AfterEnd => AFTER_END,
        }
    }
}

/// Guard for one deterministic batch-journal write failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct BatchJournalFault {
    generation: u64,
}

impl Drop for BatchJournalFault {
    fn drop(&mut self) {
        let _ = JOURNAL_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next batch journal write at the selected structural boundary.
#[doc(hidden)]
#[must_use]
pub fn fail_batch_journal_write_at(point: BatchJournalFaultPoint) -> BatchJournalFault {
    let generation = next_generation();
    JOURNAL_FAILURE_POINT.store(point.encoded(), Ordering::Release);
    JOURNAL_FAILURE.store(generation, Ordering::Release);
    BatchJournalFault { generation }
}

pub(crate) fn maybe_fail_batch_journal_write(point: BatchJournalFaultPoint) -> std::io::Result<()> {
    let generation = JOURNAL_FAILURE.load(Ordering::Acquire);
    if generation != 0
        && JOURNAL_FAILURE_POINT.load(Ordering::Acquire) == point.encoded()
        && JOURNAL_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    {
        return Err(std::io::Error::from(std::io::ErrorKind::WriteZero));
    }
    Ok(())
}

/// Guard for one failure after journal authority and before complete memory publication.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct BatchPublicationFault {
    generation: u64,
}

impl Drop for BatchPublicationFault {
    fn drop(&mut self) {
        let _ = PUBLICATION_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next batch publication after exactly `applied_records` records were installed.
#[doc(hidden)]
#[must_use]
pub fn fail_batch_publication_after(applied_records: u32) -> BatchPublicationFault {
    let generation = next_generation();
    PUBLICATION_FAILURE_AFTER.store(u64::from(applied_records), Ordering::Release);
    PUBLICATION_FAILURE.store(generation, Ordering::Release);
    BatchPublicationFault { generation }
}

pub(crate) fn maybe_fail_batch_publication(applied_records: u32) -> bool {
    let generation = PUBLICATION_FAILURE.load(Ordering::Acquire);
    generation != 0
        && PUBLICATION_FAILURE_AFTER.load(Ordering::Acquire) == u64::from(applied_records)
        && PUBLICATION_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
}

/// Guard for one failure immediately after visible in-memory batch publication.
#[doc(hidden)]
#[must_use = "dropping the guard disarms its fault"]
pub struct BatchVisiblePublicationFault {
    generation: u64,
}

impl Drop for BatchVisiblePublicationFault {
    fn drop(&mut self) {
        let _ = VISIBLE_PUBLICATION_FAILURE.compare_exchange(
            self.generation,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// Fails the next batch immediately after its snapshot-visible publication point.
#[doc(hidden)]
#[must_use]
pub fn fail_batch_after_visible_publication() -> BatchVisiblePublicationFault {
    let generation = next_generation();
    VISIBLE_PUBLICATION_FAILURE.store(generation, Ordering::Release);
    BatchVisiblePublicationFault { generation }
}

pub(crate) fn maybe_fail_batch_after_visible_publication() -> bool {
    let generation = VISIBLE_PUBLICATION_FAILURE.load(Ordering::Acquire);
    generation != 0
        && VISIBLE_PUBLICATION_FAILURE
            .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
}

/// Content-free addresses and lengths of one retained batch item's owned backing.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchBackingProbe {
    /// Address of the retained exact key backing.
    pub key_address: usize,
    /// Length of the retained exact key backing.
    pub key_len: usize,
    /// Address of the retained exact value backing.
    pub value_address: usize,
    /// Length of the retained exact value backing.
    pub value_len: usize,
}

/// Observes one retained batch item's exact backing without exposing its content.
#[doc(hidden)]
#[must_use]
pub fn batch_backing(batch: &crate::WriteBatch, index: usize) -> Option<BatchBackingProbe> {
    batch.data.get(index).map(|item| BatchBackingProbe {
        key_address: item.key.as_ptr() as usize,
        key_len: item.key.len(),
        value_address: item.value.as_ptr() as usize,
        value_len: item.value.len(),
    })
}

/// Returns the current length and allocated item-slot capacity of one batch.
#[doc(hidden)]
#[must_use]
pub fn batch_item_storage(batch: &crate::WriteBatch) -> (usize, usize) {
    (batch.data.len(), batch.data.capacity())
}
