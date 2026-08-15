// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

pub(crate) mod item;

use crate::{BatchCapacity, Database, Keyspace, PersistMode};
use item::Item;
use lsm_tree::{AbstractTree, ValueType};
use std::collections::HashSet;

fn default_not_committed(error: crate::Error) -> crate::Error {
    error.with_default_commit_state(crate::CommitState::NotCommitted)
}

/// A checked-capacity atomic write batch.
///
/// The batch owns the exact boxed key and value backings supplied by the caller, cannot grow
/// beyond its admitted [`BatchCapacity`], and commits with the [`PersistMode`] selected when it
/// was created by [`Database::batch`].
pub struct WriteBatch {
    pub(crate) data: Vec<Item>,
    encoded_key_bytes: u64,
    encoded_value_bytes: u64,
    capacity: BatchCapacity,
    db: Database,
    durability: PersistMode,
}

impl WriteBatch {
    pub(crate) fn new(
        db: Database,
        capacity: BatchCapacity,
        durability: PersistMode,
    ) -> crate::Result<Self> {
        let item_capacity = usize::try_from(capacity.records())
            .map_err(|_| crate::Error::unrecoverable())
            .map_err(default_not_committed)?;
        let mut data = Vec::new();
        data.try_reserve_exact(item_capacity)
            .map_err(crate::Error::batch_allocation)
            .map_err(default_not_committed)?;
        Ok(Self {
            data,
            encoded_key_bytes: 0,
            encoded_value_bytes: 0,
            capacity,
            db,
            durability,
        })
    }

    /// Gets the number of batched items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns `true` if there are no batched items.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Inserts a key-value pair into the batch.
    ///
    /// # Errors
    ///
    /// Returns an error if the keyspace is not live in this database, the record is invalid, or
    /// retaining its exact owned backing would exceed the admitted batch capacity or an
    /// atomic-record policy limit.
    pub fn insert(&mut self, p: &Keyspace, key: Box<[u8]>, value: Box<[u8]>) -> crate::Result<()> {
        self.push_owned(p, key, value, ValueType::Value)
    }

    /// Removes a key-value pair.
    ///
    /// # Errors
    ///
    /// Returns an error if the keyspace is not live in this database, the key is invalid, or
    /// retaining its exact owned backing would exceed the admitted batch capacity or an
    /// atomic-record policy limit.
    pub fn remove(&mut self, p: &Keyspace, key: Box<[u8]>) -> crate::Result<()> {
        self.push_owned(p, key, Box::default(), ValueType::Tombstone)
    }

    fn prospective_len(&self) -> u64 {
        u64::try_from(self.data.len())
            .ok()
            .and_then(|len| len.checked_add(1))
            .unwrap_or(u64::MAX)
    }

    fn prospective_key_bytes(&self, key_len: usize) -> u64 {
        u64::try_from(key_len)
            .ok()
            .and_then(|len| self.encoded_key_bytes.checked_add(len))
            .unwrap_or(u64::MAX)
    }

    fn prospective_value_bytes(&self, value_len: usize) -> u64 {
        u64::try_from(value_len)
            .ok()
            .and_then(|len| self.encoded_value_bytes.checked_add(len))
            .unwrap_or(u64::MAX)
    }

    fn push_owned(
        &mut self,
        keyspace: &Keyspace,
        key: Box<[u8]>,
        value: Box<[u8]>,
        value_type: ValueType,
    ) -> crate::Result<()> {
        self.db
            .supervisor
            .ensure_live_keyspace(keyspace)
            .map_err(default_not_committed)?;
        let prospective_len = self.prospective_len();
        let prospective_key_bytes = self.prospective_key_bytes(key.len());
        let prospective_value_bytes = self.prospective_value_bytes(value.len());
        self.db
            .config
            .storage_policy
            .validate_atomic_record_input(
                key.as_ref(),
                value.as_ref(),
                prospective_len,
                prospective_key_bytes,
                prospective_value_bytes,
            )
            .map_err(default_not_committed)?;
        self.capacity
            .validate_prospective(
                prospective_len,
                prospective_key_bytes,
                prospective_value_bytes,
            )
            .map_err(default_not_committed)?;
        self.data.push(Item::from_admitted_owned(
            keyspace.clone(),
            key,
            value,
            value_type,
        ));
        self.encoded_key_bytes = prospective_key_bytes;
        self.encoded_value_bytes = prospective_value_bytes;
        Ok(())
    }

    /// Commits the batch to the [`Database`] atomically.
    ///
    /// # Errors
    ///
    /// Returns an error if a retained keyspace is no longer live, the database cannot admit the
    /// mutation, or journal writing or persistence fails. Pre-journal failures report
    /// [`crate::CommitState::NotCommitted`]. Failures during journal publication or persistence
    /// report [`crate::CommitState::Indeterminate`]. Once the complete journal authority passes
    /// its mandatory persistence step, a memory-publication or later follow-up failure reports
    /// [`crate::CommitState::Committed`], even when the new sequence was not made visible in the
    /// running process. Inspect [`crate::Error::class`] and [`crate::Error::commit_state`] for the
    /// stable public outcome.
    #[allow(clippy::missing_panics_doc)]
    pub fn commit(mut self) -> crate::Result<()> {
        if self.is_empty() {
            return Ok(());
        }

        if self
            .data
            .iter()
            .any(|item| !self.db.supervisor.same_database(&item.keyspace.supervisor))
        {
            return Err(crate::Error::foreign_keyspace()
                .with_default_commit_state(crate::CommitState::NotCommitted));
        }

        #[expect(clippy::mutable_key_type)]
        let mut keyspaces_with_possible_stall = HashSet::new();
        keyspaces_with_possible_stall
            .try_reserve(self.data.len())
            .map_err(crate::Error::batch_allocation)
            .map_err(default_not_committed)?;
        for item in &self.data {
            keyspaces_with_possible_stall.insert(item.keyspace.clone());
        }

        for keyspace in &keyspaces_with_possible_stall {
            keyspace.local_backpressure().map_err(|error| {
                error.with_default_commit_state(crate::CommitState::NotCommitted)
            })?;
        }

        log::trace!("batch: Acquiring journal writer");
        let mut journal_writer = self.db.supervisor.journal.get_writer();

        // Revalidate every handle after journal admission. The early foreign check prevents
        // cross-database backpressure, while this canonical check rejects stale database
        // generations before record preparation or journal mutation.
        for item in &self.data {
            self.db
                .supervisor
                .ensure_live_keyspace(&item.keyspace)
                .map_err(|error| {
                    error.with_default_commit_state(crate::CommitState::NotCommitted)
                })?;
        }

        // IMPORTANT: Check exact retained maintenance and poison state after getting the journal
        // mutex, otherwise TOCTOU.
        self.db
            .supervisor
            .check_mutation_health()
            .map_err(|error| error.with_default_commit_state(crate::CommitState::NotCommitted))?;

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_journal_mutation();

        journal_writer
            .preflight_batch(self.data.iter(), self.data.len())
            .map_err(|error| error.with_default_commit_state(crate::CommitState::NotCommitted))?;

        let mut prepared_records = Vec::new();
        prepared_records
            .try_reserve_exact(self.data.len())
            .map_err(crate::Error::batch_allocation)
            .map_err(default_not_committed)?;

        let batch_seqno = self.db.supervisor.seqno.next();
        for item in &self.data {
            let record = match item.value_type {
                ValueType::Value => item
                    .keyspace
                    .tree
                    .prepare_insert(item.key.as_ref(), item.value.as_ref(), batch_seqno)
                    .map_err(crate::Error::from_storage_mutation)
                    .map_err(default_not_committed)?,
                ValueType::Tombstone => item
                    .keyspace
                    .tree
                    .prepare_remove(item.key.as_ref(), batch_seqno)
                    .map_err(crate::Error::from_storage_mutation)
                    .map_err(default_not_committed)?,
                ValueType::WeakTombstone | ValueType::Indirection => unreachable!(),
            };
            prepared_records.push((&item.keyspace, record));
        }

        if let Err(error) =
            journal_writer.write_batch_preflighted(self.data.iter(), self.data.len(), batch_seqno)
        {
            self.db.supervisor.record_poison();
            return Err(error.with_commit_state(crate::CommitState::Indeterminate));
        }

        if let Err(error) = journal_writer.persist(self.durability) {
            self.db.supervisor.record_poison();

            log::error!(
                "persist failed, which is a FATAL, and possibly hardware-related, failure: {error:?}"
            );

            return Err(
                crate::Error::io(error).with_commit_state(crate::CommitState::Indeterminate)
            );
        }

        log::trace!("Applying batch (size={}) to memtable(s)", self.data.len());

        let mut applied_records = 0_u32;
        #[cfg(feature = "test-faults")]
        if crate::test_faults::maybe_fail_batch_publication(applied_records) {
            self.db.supervisor.record_poison();
            return Err(crate::Error::batch_publication_failed(
                crate::Error::unrecoverable(),
            ));
        }

        for (keyspace, record) in prepared_records {
            // Each record was prepared by this same tree under the database's immutable shared
            // owner. A mismatch here is therefore an internal post-journal invariant failure;
            // poison the database so reopen replays the journal before any later mutation.
            let outcome = match keyspace.tree.apply_memtable_record(record) {
                Ok(outcome) => outcome,
                Err(error) => {
                    self.db.supervisor.record_poison();
                    return Err(crate::Error::batch_publication_failed(
                        crate::Error::from_storage_read(error),
                    ));
                }
            };
            self.db.supervisor.write_buffer_size.apply_mutation(outcome);
            let Some(next_applied_records) = applied_records.checked_add(1) else {
                self.db.supervisor.record_poison();
                return Err(crate::Error::batch_publication_failed(
                    crate::Error::unrecoverable(),
                ));
            };
            applied_records = next_applied_records;
            #[cfg(feature = "test-faults")]
            if crate::test_faults::maybe_fail_batch_publication(applied_records) {
                self.db.supervisor.record_poison();
                return Err(crate::Error::batch_publication_failed(
                    crate::Error::unrecoverable(),
                ));
            }
        }
        debug_assert_eq!(
            u64::from(applied_records),
            u64::try_from(self.data.len()).unwrap_or(u64::MAX)
        );
        self.data.clear();

        self.db.supervisor.snapshot_tracker.publish(batch_seqno);
        #[cfg(feature = "test-faults")]
        if crate::test_faults::maybe_fail_batch_after_visible_publication() {
            self.db.supervisor.record_poison();
            return Err(crate::Error::batch_publication_failed(
                crate::Error::unrecoverable(),
            ));
        }

        drop(journal_writer);

        log::trace!("batch: Freed journal writer");

        // A committed batch must not report a later maintenance terminal. Only request the
        // rotations made necessary by the newly published memtables here; all waiting happened
        // before journal mutation.
        for keyspace in &keyspaces_with_possible_stall {
            let memtable_size = keyspace
                .tree
                .active_memtable()
                .active_logical_charge()
                .payload_bytes();
            keyspace.check_memtable_rotate(memtable_size);
        }

        Ok(())
    }
}
