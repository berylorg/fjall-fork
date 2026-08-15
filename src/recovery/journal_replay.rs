// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    apply_replay_outcome,
    journal_admission::{validate_sequence, AdmittedJournal},
    raw_identity::{raw_value_offset, RawBatchItem, RawBatchRecord},
    raw_journal::{read_item_kinds, RawJournalReader, RawReadOutcome},
    raw_record_validation::resize_zeroed,
    record_watermark, PreparedJournalReplay, PreparedKeyspace, PreparedWatermark,
};
use crate::{journal::JournalId, keyspace::InternalKeyspaceId, HashMap, StoragePolicy};
use lsm_tree::{CompressionType, MemtableCharge, SeqNo, ValueType};
use std::{
    collections::HashSet,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

#[derive(Default)]
struct ReplayRecordWorkspace {
    key: Vec<u8>,
    encoded_value: Vec<u8>,
    decoded_value: Vec<u8>,
}

impl ReplayRecordWorkspace {
    fn load(
        &mut self,
        file: &mut File,
        item: &RawBatchItem,
    ) -> crate::Result<(ValueType, CompressionType)> {
        let (value_type, compression) = read_item_kinds(file, item)?;
        let key_len =
            usize::try_from(item.raw_key_len).map_err(|_| crate::Error::unrecoverable())?;
        let encoded_len =
            usize::try_from(item.encoded_value_len).map_err(|_| crate::Error::unrecoverable())?;
        resize_zeroed(&mut self.key, key_len)?;
        resize_zeroed(&mut self.encoded_value, encoded_len)?;

        file.seek(SeekFrom::Start(item.raw_key_offset))?;
        file.read_exact(&mut self.key)?;
        file.seek(SeekFrom::Start(raw_value_offset(item)?))?;
        file.read_exact(&mut self.encoded_value)?;

        match compression {
            CompressionType::None => self.decoded_value.clear(),
            #[cfg(feature = "lz4")]
            CompressionType::Lz4 => {
                let decoded_len = usize::try_from(item.decoded_value_len)
                    .map_err(|_| crate::Error::unrecoverable())?;
                resize_zeroed(&mut self.decoded_value, decoded_len)?;
                let actual_len =
                    lz4_flex::decompress_into(&self.encoded_value, &mut self.decoded_value)
                        .map_err(|_| crate::Error::unrecoverable())?;
                if actual_len != decoded_len {
                    return Err(crate::Error::unrecoverable());
                }
            }
        }
        #[cfg(feature = "test-faults")]
        crate::test_faults::observe_recovery_record_workspace(
            self.key.capacity(),
            self.encoded_value.capacity(),
            self.decoded_value.capacity(),
        );
        Ok((value_type, compression))
    }

    fn value(&self, compression: CompressionType) -> &[u8] {
        match compression {
            CompressionType::None => &self.encoded_value,
            #[cfg(feature = "lz4")]
            CompressionType::Lz4 => &self.decoded_value,
        }
    }
}

#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn replay_journal(
    journal_id: JournalId,
    path: &Path,
    admitted: AdmittedJournal,
    keyspaces: &mut [PreparedKeyspace],
    policy: StoragePolicy,
    seal_recovered_memtables: bool,
    logical_memtable_charge: &mut MemtableCharge,
    previous_seqno: &mut Option<SeqNo>,
) -> crate::Result<PreparedJournalReplay> {
    log::debug!("Preparing admitted journal replay from {}", path.display());
    if admitted.id != journal_id {
        return Err(crate::Error::unrecoverable());
    }

    let original_size = admitted.original_len;
    let mut raw_reader = RawJournalReader::open_admitted(
        path,
        admitted.id,
        admitted.original_len,
        admitted.admitted_len,
    )?;
    let mut payload_file = File::open(path)?;
    if payload_file.metadata()?.len() != original_size {
        return Err(crate::Error::unrecoverable());
    }
    let mut workspace = ReplayRecordWorkspace::default();
    let mut watermarks = HashMap::<InternalKeyspaceId, SeqNo>::default();
    let mut cleared_keyspace_ids = HashSet::new();
    let mut highest_seqno = None;
    let mut highest_keyspace_id = None;

    loop {
        let mut batch = match raw_reader.read_next_batch(keyspaces, policy)? {
            RawReadOutcome::End => break,
            RawReadOutcome::MalformedTail => return Err(crate::Error::unrecoverable()),
            RawReadOutcome::Batch(batch) => batch,
        };
        validate_sequence(*previous_seqno, batch.seqno)?;
        if let Some(error) = batch.pending_error.take() {
            return Err(error);
        }
        *previous_seqno = Some(batch.seqno);
        highest_seqno = highest_seqno.max(Some(batch.seqno));

        for record in &batch.records {
            let keyspace_id = match record {
                RawBatchRecord::Item(item) => item.keyspace_id,
                RawBatchRecord::Clear { keyspace_id, .. } => *keyspace_id,
            };
            highest_keyspace_id = highest_keyspace_id.max(Some(keyspace_id));
        }

        replay_items(
            &mut raw_reader,
            &mut payload_file,
            &mut workspace,
            &batch.records,
            batch.seqno,
            keyspaces,
            logical_memtable_charge,
            &mut watermarks,
        )?;
        replay_clears(
            &batch.records,
            batch.seqno,
            keyspaces,
            &mut cleared_keyspace_ids,
            &mut watermarks,
        )?;
    }

    let mut replayed_watermarks = watermarks
        .into_iter()
        .map(|(keyspace_id, lsn)| PreparedWatermark { keyspace_id, lsn })
        .collect::<Vec<_>>();
    replayed_watermarks.sort_unstable_by_key(|watermark| watermark.keyspace_id);
    let watermarks =
        finish_journal_memtables(keyspaces, replayed_watermarks, seal_recovered_memtables)?;

    Ok(PreparedJournalReplay {
        original_size,
        watermarks,
        cleared_keyspace_ids: cleared_keyspace_ids.into_iter().collect(),
        repair: admitted.repair,
        highest_seqno,
        highest_keyspace_id,
    })
}

fn validate_replay_items(
    raw_reader: &mut RawJournalReader,
    file: &mut File,
    workspace: &mut ReplayRecordWorkspace,
    records: &[RawBatchRecord],
) -> crate::Result<()> {
    for (position, record) in records.iter().enumerate() {
        let RawBatchRecord::Item(item) = record else {
            continue;
        };
        if item.catalog_position.is_some() && raw_reader.is_final_item(records, position)? {
            let _ = workspace.load(file, item)?;
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn replay_items(
    raw_reader: &mut RawJournalReader,
    file: &mut File,
    workspace: &mut ReplayRecordWorkspace,
    records: &[RawBatchRecord],
    seqno: SeqNo,
    keyspaces: &[PreparedKeyspace],
    logical_memtable_charge: &mut MemtableCharge,
    watermarks: &mut HashMap<InternalKeyspaceId, SeqNo>,
) -> crate::Result<()> {
    validate_replay_items(raw_reader, file, workspace, records)?;
    for (position, record) in records.iter().enumerate() {
        let RawBatchRecord::Item(item) = record else {
            continue;
        };
        if !raw_reader.is_final_item(records, position)? {
            continue;
        }
        let Some(position) = item.catalog_position else {
            continue;
        };
        let keyspace = keyspaces
            .get(position)
            .filter(|keyspace| keyspace.id == item.keyspace_id)
            .ok_or(crate::Error::unrecoverable())?;
        let (value_type, compression) = workspace.load(file, item)?;
        let tree = keyspace.tree.tree();
        let outcome = match value_type {
            ValueType::Value => tree
                .insert(&workspace.key, workspace.value(compression), seqno)
                .map_err(crate::Error::from_storage_read)?,
            ValueType::Tombstone => tree
                .remove(&workspace.key, seqno)
                .map_err(crate::Error::from_storage_read)?,
            ValueType::WeakTombstone => tree
                .remove_weak(&workspace.key, seqno)
                .map_err(crate::Error::from_storage_read)?,
            ValueType::Indirection => return Err(crate::Error::unrecoverable()),
        };
        apply_replay_outcome(logical_memtable_charge, outcome)?;
        record_watermark(watermarks, item.keyspace_id, seqno);
    }
    Ok(())
}

fn replay_clears(
    records: &[RawBatchRecord],
    seqno: SeqNo,
    keyspaces: &mut [PreparedKeyspace],
    cleared_keyspace_ids: &mut HashSet<InternalKeyspaceId>,
    watermarks: &mut HashMap<InternalKeyspaceId, SeqNo>,
) -> crate::Result<()> {
    for record in records {
        let RawBatchRecord::Clear {
            keyspace_id,
            catalog_position,
        } = record
        else {
            continue;
        };
        let Some(position) = catalog_position else {
            continue;
        };
        let keyspace = keyspaces
            .get_mut(*position)
            .filter(|keyspace| keyspace.id == *keyspace_id)
            .ok_or(crate::Error::unrecoverable())?;
        keyspace
            .tree
            .clear()
            .map_err(crate::Error::from_storage_read)?;
        cleared_keyspace_ids.insert(*keyspace_id);
        record_watermark(watermarks, *keyspace_id, seqno);
    }
    Ok(())
}

fn finish_journal_memtables(
    keyspaces: &mut [PreparedKeyspace],
    replayed_watermarks: Vec<PreparedWatermark>,
    seal_recovered_memtables: bool,
) -> crate::Result<Vec<PreparedWatermark>> {
    if !seal_recovered_memtables {
        return Ok(Vec::new());
    }

    let mut eviction_watermarks = Vec::new();
    for watermark in replayed_watermarks {
        let position = keyspaces
            .binary_search_by_key(&watermark.keyspace_id, |keyspace| keyspace.id)
            .map_err(|_| crate::Error::unrecoverable())?;
        let tree = keyspaces
            .get(position)
            .ok_or(crate::Error::unrecoverable())?
            .tree
            .tree();
        let already_persisted = tree
            .get_highest_persisted_seqno()
            .is_some_and(|seqno| seqno >= watermark.lsn);
        if already_persisted {
            tree.clear_active_memtable()
                .map_err(crate::Error::from_storage_read)?;
        } else if let Some(sealed) = tree
            .rotate_memtable()
            .map_err(crate::Error::from_storage_read)?
        {
            if sealed.highest_seqno() != Some(watermark.lsn) {
                return Err(crate::Error::unrecoverable());
            }
            eviction_watermarks.push(watermark);
        }
    }
    Ok(eviction_watermarks)
}
