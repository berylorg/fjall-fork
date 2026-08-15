// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod catalog;
mod commit;
pub(crate) mod filesystem;
mod journal_admission;
mod journal_replay;
mod raw_identity;
mod raw_journal;
mod raw_record_validation;

use crate::{
    db::DatabaseInner,
    db_config::Config,
    journal::{
        manager::{EvictionWatermark, Item as JournalManagerItem, JournalManager},
        reader::JournalRepair,
        writer::PersistMode,
        Journal,
    },
    keyspace::{
        options::CreateOptions as KeyspaceCreateOptions, tree_config as application_tree_config,
        InternalKeyspaceId, KeyspaceKey, Keyspaces,
    },
    locked_file::LockedFileGuard,
    maintenance::{MaintenanceManager, RecoveredMaintenancePlan},
    meta_keyspace::MetaKeyspace,
    snapshot_tracker::SnapshotTracker,
    stats::Stats,
    supervisor::{Supervisor, SupervisorInner},
    worker_pool::WorkerPool,
    write_buffer_manager::WriteBufferManager,
    Database, HashMap, Keyspace,
};
use catalog::{prepared_catalog_config_fields, prepared_catalog_entries, prepared_config_value};
use lsm_tree::{
    AbstractTree, MemtableCharge, MemtableMutationOutcome, PreparedOpen, SeqNo,
    SequenceNumberCounter,
};
use std::sync::{atomic::AtomicUsize, Arc, Condvar, Mutex, RwLock};

struct PreparedKeyspace {
    id: InternalKeyspaceId,
    name: KeyspaceKey,
    config: KeyspaceCreateOptions,
    tree: PreparedOpen,
    directory_seen: bool,
}

struct RecoveredKeyspace {
    id: InternalKeyspaceId,
    name: KeyspaceKey,
    config: KeyspaceCreateOptions,
    tree: lsm_tree::AnyTree,
}

struct PreparedWatermark {
    keyspace_id: InternalKeyspaceId,
    lsn: SeqNo,
}

struct PreparedSealedJournal {
    id: crate::journal::JournalId,
    size_in_bytes: u64,
    watermarks: Vec<PreparedWatermark>,
}

struct PreparedJournalReplay {
    original_size: u64,
    watermarks: Vec<PreparedWatermark>,
    cleared_keyspace_ids: Vec<InternalKeyspaceId>,
    repair: Option<JournalRepair>,
    highest_seqno: Option<SeqNo>,
    highest_keyspace_id: Option<InternalKeyspaceId>,
}

struct PreparedDatabase {
    config: Config,
    lock_file: LockedFileGuard,
    seqno: SequenceNumberCounter,
    visible_seqno: SequenceNumberCounter,
    meta_tree: PreparedOpen,
    keyspaces: Vec<PreparedKeyspace>,
    journal: crate::journal::PreparedRecovery,
    journal_repairs: Vec<JournalRepair>,
    sealed_journals: Vec<PreparedSealedJournal>,
    highest_keyspace_id: InternalKeyspaceId,
    next_keyspace_id: InternalKeyspaceId,
    next_seqno: SeqNo,
    logical_memtable_charge: MemtableCharge,
}

/// Recovers one database through a mutation-free, database-wide prepared candidate.
pub(crate) fn recover_database(
    config: Config,
    lock_file: LockedFileGuard,
) -> crate::Result<Database> {
    let prepared = PreparedDatabase::prepare(config, lock_file)?;
    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_pause_recovery_before_commit();
    prepared.finish()
}

impl PreparedDatabase {
    #[expect(clippy::too_many_lines)]
    fn prepare(config: Config, lock_file: LockedFileGuard) -> crate::Result<Self> {
        let seqno = SequenceNumberCounter::default();
        let visible_seqno = SequenceNumberCounter::default();
        let keyspaces_path = filesystem::prepare_roots(&config.path)?;
        let meta_path = keyspaces_path.join("0");

        filesystem::require_recoverable_tree(&meta_path)?;
        let journal = Journal::prepare_recovery(
            &config.path,
            config.journal_compression_type,
            config.journal_compression_threshold,
            config.storage_policy,
        )?;

        let meta_config = crate::meta_keyspace::tree_config(
            &config,
            meta_path,
            seqno.clone(),
            visible_seqno.clone(),
        );
        meta_config
            .validate_output_configuration()
            .map_err(crate::Error::from_storage_read)?;
        let meta_tree = meta_config
            .prepare_open()
            .map_err(crate::Error::from_storage_read)?;
        let mut catalog = prepared_catalog_entries(&meta_tree.tree(), config.storage_policy)?;
        prepared_catalog_config_fields(&meta_tree.tree(), &mut catalog)?;
        let inventory = filesystem::discover_keyspaces(&keyspaces_path, &mut catalog)?;

        let mut keyspaces = Vec::with_capacity(catalog.len());
        for entry in catalog {
            let path = keyspaces_path.join(entry.id.to_string());
            filesystem::require_recoverable_tree(&path)?;

            let recovered_config = KeyspaceCreateOptions::from_kvs(|name| {
                prepared_config_value(&meta_tree.tree(), entry.id, name)
            })?;
            recovered_config.validate_fixed_format()?;
            recovered_config.validate_storage_policy(config.storage_policy)?;
            if entry.config_fields != recovered_config.expected_stored_fields() {
                return Err(crate::Error::unrecoverable());
            }

            let application_config = application_tree_config(
                &config,
                path,
                seqno.clone(),
                visible_seqno.clone(),
                &recovered_config,
            );
            application_config
                .validate_output_configuration()
                .map_err(crate::Error::from_storage_read)?;
            let tree = application_config
                .prepare_open()
                .map_err(crate::Error::from_storage_read)?;
            keyspaces.push(PreparedKeyspace {
                id: entry.id,
                name: entry.name,
                config: recovered_config,
                tree,
                directory_seen: true,
            });
        }

        let mut journal_repairs = Vec::with_capacity(journal.journal_count());
        let mut sealed_journals = Vec::with_capacity(journal.sealed().len());
        let mut highest_journal_seqno = None;
        let mut highest_journal_keyspace_id = None;
        let mut logical_memtable_charge = MemtableCharge::zero();
        let mut replay_previous_seqno = None;
        let raw_history = journal_admission::admit_raw_journal_history(
            &journal,
            &keyspaces,
            config.storage_policy,
            &config.memtable_residency,
        )?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_recovery_after_admission();
        let mut admitted_journals = raw_history.journals.into_iter();

        for &journal_id in journal.sealed() {
            let path = journal.revalidate_file(journal_id)?;
            let admitted = admitted_journals
                .next()
                .ok_or(crate::Error::unrecoverable())?;
            let replay = journal_replay::replay_journal(
                journal_id,
                &path,
                admitted,
                &mut keyspaces,
                config.storage_policy,
                true,
                &mut logical_memtable_charge,
                &mut replay_previous_seqno,
            )?;
            highest_journal_seqno = max_option(highest_journal_seqno, replay.highest_seqno);
            highest_journal_keyspace_id =
                max_option(highest_journal_keyspace_id, replay.highest_keyspace_id);
            invalidate_prior_watermarks(&mut sealed_journals, &replay.cleared_keyspace_ids);
            let size_in_bytes = replay
                .repair
                .as_ref()
                .map_or(replay.original_size, JournalRepair::resulting_len);
            if let Some(repair) = replay.repair {
                journal_repairs.push(repair);
            }
            sealed_journals.push(PreparedSealedJournal {
                id: journal_id,
                size_in_bytes,
                watermarks: replay.watermarks,
            });
        }

        if let Some(journal_id) = journal.active_id() {
            let active_path = journal.revalidate_file(journal_id)?;
            let admitted = admitted_journals
                .next()
                .ok_or(crate::Error::unrecoverable())?;
            let replay = journal_replay::replay_journal(
                journal_id,
                &active_path,
                admitted,
                &mut keyspaces,
                config.storage_policy,
                false,
                &mut logical_memtable_charge,
                &mut replay_previous_seqno,
            )?;
            highest_journal_seqno = max_option(highest_journal_seqno, replay.highest_seqno);
            highest_journal_keyspace_id =
                max_option(highest_journal_keyspace_id, replay.highest_keyspace_id);
            invalidate_prior_watermarks(&mut sealed_journals, &replay.cleared_keyspace_ids);
            if let Some(repair) = replay.repair {
                journal_repairs.push(repair);
            }
        }
        if admitted_journals.next().is_some() {
            return Err(crate::Error::unrecoverable());
        }

        let next_keyspace_id = keyspaces
            .iter()
            .map(|keyspace| keyspace.id)
            .max()
            .unwrap_or(0)
            .max(inventory.highest_keyspace_id)
            .max(highest_journal_keyspace_id.unwrap_or(0))
            .checked_add(1)
            .ok_or(crate::Error::unrecoverable())?;
        let next_seqno = candidate_next_seqno(&meta_tree, &keyspaces, highest_journal_seqno)?;

        Ok(Self {
            config,
            lock_file,
            seqno,
            visible_seqno,
            meta_tree,
            keyspaces,
            journal,
            journal_repairs,
            sealed_journals,
            highest_keyspace_id: inventory.highest_keyspace_id,
            next_keyspace_id,
            next_seqno,
            logical_memtable_charge,
        })
    }
}

fn apply_replay_outcome(
    current: &mut MemtableCharge,
    outcome: MemtableMutationOutcome,
) -> crate::Result<()> {
    *current = current
        .checked_sub(outcome.displaced())
        .and_then(|charge| charge.checked_add(outcome.admitted()))
        .ok_or(crate::Error::unrecoverable())?;
    Ok(())
}

fn retire_replay_charge(
    current: &mut MemtableCharge,
    discarded: MemtableCharge,
) -> crate::Result<()> {
    *current = current
        .checked_sub(discarded)
        .ok_or(crate::Error::unrecoverable())?;
    Ok(())
}

fn record_watermark(
    watermarks: &mut HashMap<InternalKeyspaceId, SeqNo>,
    keyspace_id: InternalKeyspaceId,
    seqno: SeqNo,
) {
    watermarks
        .entry(keyspace_id)
        .and_modify(|previous| *previous = (*previous).max(seqno))
        .or_insert(seqno);
}

fn max_option<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    left.max(right)
}

fn invalidate_prior_watermarks(
    journals: &mut [PreparedSealedJournal],
    cleared_keyspace_ids: &[InternalKeyspaceId],
) {
    for journal in journals {
        journal
            .watermarks
            .retain(|watermark| !cleared_keyspace_ids.contains(&watermark.keyspace_id));
    }
}

fn candidate_next_seqno(
    meta_tree: &PreparedOpen,
    keyspaces: &[PreparedKeyspace],
    highest_journal_seqno: Option<SeqNo>,
) -> crate::Result<SeqNo> {
    let highest_seqno = keyspaces
        .iter()
        .filter_map(|keyspace| keyspace.tree.tree().get_highest_seqno())
        .chain(meta_tree.tree().get_highest_seqno())
        .chain(highest_journal_seqno)
        .max();
    let next_seqno = highest_seqno.map_or(Ok(0), |seqno| {
        seqno
            .checked_add(1)
            .filter(|next| *next < 0x8000_0000_0000_0000)
            .ok_or(crate::Error::unrecoverable())
    })?;
    Ok(next_seqno)
}
