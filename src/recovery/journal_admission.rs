// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    raw_identity::RawBatchRecord,
    raw_journal::{RawJournalReader, RawReadOutcome},
    PreparedKeyspace,
};
use crate::{
    journal::{reader::JournalRepair, JournalId, PreparedRecovery},
    StoragePolicy,
};
use lsm_tree::{MemtableCharge, MemtableResidency, SeqNo};
use std::path::Path;

const ORDINARY_SEQUENCE_END: SeqNo = 0x8000_0000_0000_0000;

pub(super) struct AdmittedJournal {
    pub(super) id: JournalId,
    pub(super) original_len: u64,
    pub(super) admitted_len: u64,
    pub(super) repair: Option<JournalRepair>,
}

pub(super) struct AdmittedJournalHistory {
    pub(super) journals: Vec<AdmittedJournal>,
}

struct CatalogState {
    replay_charge: MemtableCharge,
    persisted_highest: Option<SeqNo>,
    journal_watermark: Option<SeqNo>,
}

struct AdmissionPlanner<'a> {
    keyspaces: &'a [PreparedKeyspace],
    policy: StoragePolicy,
    residency: &'a MemtableResidency,
    catalog: Vec<CatalogState>,
    retained_charge: MemtableCharge,
    previous_seqno: Option<SeqNo>,
}

pub(super) fn admit_raw_journal_history(
    journal: &PreparedRecovery,
    keyspaces: &[PreparedKeyspace],
    policy: StoragePolicy,
    residency: &MemtableResidency,
) -> crate::Result<AdmittedJournalHistory> {
    let capacity = journal.journal_count();
    let mut journals = Vec::with_capacity(capacity);
    let mut planner = AdmissionPlanner::new(keyspaces, policy, residency);

    for &journal_id in journal.sealed() {
        let path = journal.revalidate_file(journal_id)?;
        let admitted = planner.scan_journal(journal_id, &path)?;
        planner.finish_sealed_journal()?;
        journals.push(admitted);
    }

    if let Some(journal_id) = journal.active_id() {
        let path = journal.revalidate_file(journal_id)?;
        journals.push(planner.scan_journal(journal_id, &path)?);
    }

    if journals.len() != capacity {
        return Err(crate::Error::unrecoverable());
    }
    Ok(AdmittedJournalHistory { journals })
}

impl<'a> AdmissionPlanner<'a> {
    fn new(
        keyspaces: &'a [PreparedKeyspace],
        policy: StoragePolicy,
        residency: &'a MemtableResidency,
    ) -> Self {
        let catalog = keyspaces
            .iter()
            .map(|keyspace| CatalogState {
                replay_charge: MemtableCharge::zero(),
                persisted_highest: keyspace.tree.tree().get_highest_persisted_seqno(),
                journal_watermark: None,
            })
            .collect();
        Self {
            keyspaces,
            policy,
            residency,
            catalog,
            retained_charge: MemtableCharge::zero(),
            previous_seqno: None,
        }
    }

    fn scan_journal(
        &mut self,
        journal_id: JournalId,
        path: &Path,
    ) -> crate::Result<AdmittedJournal> {
        let mut reader = RawJournalReader::open(journal_id, path)?;
        loop {
            let mut batch = match reader.read_next_batch(self.keyspaces, self.policy)? {
                RawReadOutcome::End => return Ok(finish_journal(reader, false)),
                RawReadOutcome::MalformedTail => return Ok(finish_journal(reader, true)),
                RawReadOutcome::Batch(batch) => batch,
            };
            self.validate_sequence(batch.seqno)?;
            if let Some(error) = batch.pending_error.take() {
                return Err(error);
            }
            self.validate_batch_peak(&batch.records)?;
            if !reader.validate_batch_decoding(&batch.records)? {
                debug_assert_eq!(reader.admitted_len(), batch.start);
                return Ok(finish_journal(reader, true));
            }
            self.commit_batch(&mut reader, &batch.records, batch.seqno)?;
            reader.mark_admitted(batch.end);
        }
    }

    fn finish_sealed_journal(&mut self) -> crate::Result<()> {
        for state in &mut self.catalog {
            if state
                .journal_watermark
                .zip(state.persisted_highest)
                .is_some_and(|(watermark, persisted)| persisted >= watermark)
            {
                self.retained_charge = self
                    .retained_charge
                    .checked_sub(state.replay_charge)
                    .ok_or(crate::Error::unrecoverable())?;
                state.replay_charge = MemtableCharge::zero();
            }
            state.journal_watermark = None;
        }
        Ok(())
    }

    fn validate_sequence(&self, seqno: SeqNo) -> crate::Result<()> {
        validate_sequence(self.previous_seqno, seqno)
    }

    fn validate_batch_peak(&self, records: &[RawBatchRecord]) -> crate::Result<()> {
        let batch_input = records
            .iter()
            .try_fold(MemtableCharge::zero(), |charge, record| match record {
                RawBatchRecord::Item(item) if item.catalog_position.is_some() => charge
                    .checked_add(item.charge)
                    .ok_or(crate::Error::unrecoverable()),
                _ => Ok(charge),
            })?;
        let simultaneous = self
            .retained_charge
            .checked_add(batch_input)
            .ok_or(crate::Error::unrecoverable())?;
        self.residency
            .validate_additional(simultaneous)
            .map_err(crate::Error::from_storage_read)?;
        Ok(())
    }

    fn commit_batch(
        &mut self,
        reader: &mut RawJournalReader,
        records: &[RawBatchRecord],
        seqno: SeqNo,
    ) -> crate::Result<()> {
        self.previous_seqno = Some(seqno);
        for (position, record) in records.iter().enumerate() {
            let RawBatchRecord::Item(item) = record else {
                continue;
            };
            let Some(catalog_position) = item.catalog_position else {
                continue;
            };
            debug_assert_eq!(
                item.raw_key_len + item.decoded_value_len,
                item.charge.payload_bytes()
            );
            if !reader.is_final_item(records, position)? {
                continue;
            }

            let state = self
                .catalog
                .get_mut(catalog_position)
                .ok_or(crate::Error::unrecoverable())?;
            state.replay_charge = state
                .replay_charge
                .checked_add(item.charge)
                .ok_or(crate::Error::unrecoverable())?;
            self.retained_charge = self
                .retained_charge
                .checked_add(item.charge)
                .ok_or(crate::Error::unrecoverable())?;
        }

        for record in records {
            let RawBatchRecord::Clear {
                catalog_position: Some(catalog_position),
                ..
            } = record
            else {
                continue;
            };
            let state = self
                .catalog
                .get_mut(*catalog_position)
                .ok_or(crate::Error::unrecoverable())?;
            self.retained_charge = self
                .retained_charge
                .checked_sub(state.replay_charge)
                .ok_or(crate::Error::unrecoverable())?;
            state.replay_charge = MemtableCharge::zero();
            state.persisted_highest = None;
        }

        for record in records {
            let catalog_position = match record {
                RawBatchRecord::Item(item) => item.catalog_position,
                RawBatchRecord::Clear {
                    keyspace_id,
                    catalog_position,
                } => {
                    if let Some(position) = catalog_position {
                        if self
                            .keyspaces
                            .get(*position)
                            .is_none_or(|keyspace| keyspace.id != *keyspace_id)
                        {
                            return Err(crate::Error::unrecoverable());
                        }
                    }
                    *catalog_position
                }
            };
            if let Some(catalog_position) = catalog_position {
                self.catalog
                    .get_mut(catalog_position)
                    .ok_or(crate::Error::unrecoverable())?
                    .journal_watermark = Some(seqno);
            }
        }
        Ok(())
    }
}

pub(super) fn validate_sequence(previous: Option<SeqNo>, seqno: SeqNo) -> crate::Result<()> {
    if seqno >= ORDINARY_SEQUENCE_END || previous.is_some_and(|previous| seqno <= previous) {
        return Err(crate::Error::unrecoverable());
    }
    Ok(())
}

fn finish_journal(reader: RawJournalReader, repair_tail: bool) -> AdmittedJournal {
    let (id, original_len, admitted_len) = reader.into_admitted_parts();
    let repair =
        (repair_tail && original_len != admitted_len).then(|| JournalRepair::new(id, admitted_len));
    AdmittedJournal {
        id,
        original_len,
        admitted_len,
        repair,
    }
}
