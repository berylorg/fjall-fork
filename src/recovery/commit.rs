// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::*;
use crate::{
    journal::{
        manager::{JournalMaintenanceFailure, JournalMaintenanceStage},
        JournalCommitFailure, JournalCommitStage, JournalReconciliationFailure,
    },
    Error, RecoveryCommitProgress, RecoveryCommitStage,
};

struct TreeFinishFailure {
    committed: bool,
    primary: Error,
}

fn commit_failure(
    progress: RecoveryCommitProgress,
    stage: RecoveryCommitStage,
    primary: Error,
) -> Error {
    Error::recovery_commit_failed(stage, progress, primary)
}

fn journal_failure_stage(stage: JournalCommitStage) -> RecoveryCommitStage {
    match stage {
        JournalCommitStage::Repair(journal_id) => RecoveryCommitStage::JournalRepair { journal_id },
        JournalCommitStage::ActivePublication(journal_id) => {
            RecoveryCommitStage::ActiveJournalPublication { journal_id }
        }
    }
}

fn finish_prepared_tree(
    prepared: PreparedOpen,
    logical_memtable_charge: &mut MemtableCharge,
) -> Result<lsm_tree::AnyTree, TreeFinishFailure> {
    match prepared.finish() {
        Ok(outcome) => {
            let (tree, discarded_charge) = outcome.into_parts();
            retire_replay_charge(logical_memtable_charge, discarded_charge).map_err(|primary| {
                TreeFinishFailure {
                    committed: true,
                    primary,
                }
            })?;
            Ok(tree)
        }
        Err(error) => {
            let discarded_charge = match &error {
                lsm_tree::Error::PreparedOpenCommitted {
                    discarded_charge, ..
                } => Some(*discarded_charge),
                _ => None,
            };
            let committed = discarded_charge.is_some();
            let dependency_state = if committed {
                crate::CommitState::Committed
            } else {
                crate::CommitState::NotCommitted
            };
            let primary = Error::from_storage_with_commit_state(error, dependency_state);
            let primary = if let Some(discarded_charge) = discarded_charge {
                match retire_replay_charge(logical_memtable_charge, discarded_charge) {
                    Ok(()) => primary,
                    Err(followup) => Error::recovery_commit_followup_failed(primary, followup),
                }
            } else {
                primary
            };
            Err(TreeFinishFailure { committed, primary })
        }
    }
}

fn install_recovered_journals(
    db: &Database,
    journals: Vec<PreparedSealedJournal>,
) -> Result<u64, JournalMaintenanceFailure> {
    let keyspaces = db.supervisor.keyspaces.read().expect("lock is poisoned");
    let mut manager = db
        .supervisor
        .journal_manager
        .write()
        .expect("lock is poisoned");
    for journal in journals {
        let watermarks = journal
            .watermarks
            .into_iter()
            .filter_map(|watermark| {
                keyspaces
                    .values()
                    .find(|keyspace| keyspace.id == watermark.keyspace_id)
                    .cloned()
                    .map(|keyspace| EvictionWatermark {
                        keyspace,
                        lsn: watermark.lsn,
                    })
            })
            .collect();
        manager.install_recovered(JournalManagerItem {
            journal_id: journal.id,
            size_in_bytes: journal.size_in_bytes,
            watermarks,
        });
    }
    manager
        .maintenance_for_recovery()
        .map(|outcome| outcome.retired)
}

fn journal_maintenance_stage(stage: JournalMaintenanceStage) -> RecoveryCommitStage {
    match stage {
        JournalMaintenanceStage::Removal(journal_id) => {
            RecoveryCommitStage::SealedJournalRetirement { journal_id }
        }
        JournalMaintenanceStage::DirectorySync(journal_id) => {
            RecoveryCommitStage::JournalDirectorySync { journal_id }
        }
    }
}

impl PreparedDatabase {
    #[expect(clippy::too_many_lines)]
    pub(super) fn finish(mut self) -> crate::Result<Database> {
        let mut progress = RecoveryCommitProgress::default();
        self.journal
            .revalidate(&self.journal_repairs)
            .map_err(|primary| {
                commit_failure(progress, RecoveryCommitStage::JournalRevalidation, primary)
            })?;
        filesystem::revalidate_keyspaces(
            &self.config.path,
            &mut self.keyspaces,
            self.highest_keyspace_id,
        )
        .map_err(|primary| {
            commit_failure(progress, RecoveryCommitStage::KeyspaceRevalidation, primary)
        })?;
        self.journal
            .reconcile_files()
            .map_err(|failure: JournalReconciliationFailure| {
                commit_failure(
                    progress,
                    RecoveryCommitStage::JournalFileReconciliation {
                        journal_id: failure.journal_id,
                    },
                    failure.primary,
                )
            })?;
        filesystem::reconcile_database_directory(&self.config.path).map_err(|primary| {
            commit_failure(
                progress,
                RecoveryCommitStage::DatabaseDirectoryReconciliation,
                primary,
            )
        })?;
        filesystem::reconcile_keyspace_directory(&self.config.path).map_err(|primary| {
            commit_failure(
                progress,
                RecoveryCommitStage::KeyspaceDirectoryReconciliation,
                primary,
            )
        })?;

        let Self {
            config,
            lock_file,
            seqno,
            visible_seqno,
            meta_tree,
            keyspaces,
            journal,
            journal_repairs,
            sealed_journals,
            highest_keyspace_id: _,
            next_keyspace_id,
            next_seqno,
            mut logical_memtable_charge,
        } = self;
        let active_journal_id = journal.active_id().unwrap_or(0);
        let journal_commit =
            journal
                .commit(journal_repairs)
                .map_err(|failure: JournalCommitFailure| {
                    progress.journal_repairs_completed = failure.progress.repairs_completed;
                    commit_failure(
                        progress,
                        journal_failure_stage(failure.stage),
                        failure.primary,
                    )
                })?;
        progress.journal_repairs_completed = journal_commit.progress.repairs_completed;
        let mut active_journal = journal_commit.recovery.active;
        let active_persist = (|| -> crate::Result<()> {
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_recovery_commit(
                crate::test_faults::RecoveryCommitFault::JournalFileSync,
            )?;
            active_journal.persist(PersistMode::SyncAll)
        })();
        if let Err(primary) = active_persist {
            active_journal.disable_persist_on_drop();
            return Err(commit_failure(
                progress,
                RecoveryCommitStage::ActiveJournalPersist {
                    journal_id: active_journal_id,
                },
                primary,
            ));
        }
        progress.active_journal_ready = true;
        let active_journal = Arc::new(active_journal);

        filesystem::revalidate_tree(&config.path, 0).map_err(|primary| {
            commit_failure(progress, RecoveryCommitStage::MetadataTree, primary)
        })?;
        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_fail_recovery_commit(
            crate::test_faults::RecoveryCommitFault::MetadataTreeFinish,
        )
        .map_err(|primary| {
            commit_failure(progress, RecoveryCommitStage::MetadataTree, primary.into())
        })?;
        let meta_tree =
            finish_prepared_tree(meta_tree, &mut logical_memtable_charge).map_err(|failure| {
                if failure.committed {
                    progress.metadata_tree_finished = true;
                }
                commit_failure(progress, RecoveryCommitStage::MetadataTree, failure.primary)
            })?;
        progress.metadata_tree_finished = true;

        let mut recovered_keyspaces = Vec::with_capacity(keyspaces.len());
        for keyspace in keyspaces {
            let keyspace_id = keyspace.id;
            filesystem::revalidate_tree(&config.path, keyspace_id).map_err(|primary| {
                commit_failure(
                    progress,
                    RecoveryCommitStage::ApplicationTree { keyspace_id },
                    primary,
                )
            })?;
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_fail_recovery_commit(
                crate::test_faults::RecoveryCommitFault::ApplicationTreeFinish,
            )
            .map_err(|primary| {
                commit_failure(
                    progress,
                    RecoveryCommitStage::ApplicationTree { keyspace_id },
                    primary.into(),
                )
            })?;
            let tree = finish_prepared_tree(keyspace.tree, &mut logical_memtable_charge).map_err(
                |failure| {
                    if failure.committed {
                        progress.application_trees_finished = progress
                            .application_trees_finished
                            .checked_add(1)
                            .unwrap_or(u64::MAX);
                    }
                    commit_failure(
                        progress,
                        RecoveryCommitStage::ApplicationTree { keyspace_id },
                        failure.primary,
                    )
                },
            )?;
            progress.application_trees_finished = progress
                .application_trees_finished
                .checked_add(1)
                .ok_or_else(|| {
                    commit_failure(
                        progress,
                        RecoveryCommitStage::ApplicationTree { keyspace_id },
                        Error::unrecoverable(),
                    )
                })?;
            recovered_keyspaces.push(RecoveredKeyspace {
                id: keyspace_id,
                name: keyspace.name,
                config: keyspace.config,
                tree,
            });
        }

        match filesystem::remove_orphan_keyspaces(&config.path, |id| {
            recovered_keyspaces
                .binary_search_by_key(&id, |keyspace| keyspace.id)
                .is_ok()
        }) {
            Ok(retired) => progress.orphan_keyspaces_retired = retired,
            Err(failure) => {
                progress.orphan_keyspaces_retired = failure.retired;
                let stage = match failure.stage {
                    filesystem::OrphanCleanupStage::Inventory => {
                        RecoveryCommitStage::KeyspaceRevalidation
                    }
                    filesystem::OrphanCleanupStage::Removal(keyspace_id) => {
                        RecoveryCommitStage::OrphanKeyspace { keyspace_id }
                    }
                    filesystem::OrphanCleanupStage::DirectorySync(keyspace_id) => {
                        RecoveryCommitStage::KeyspaceDirectorySync { keyspace_id }
                    }
                };
                return Err(commit_failure(progress, stage, failure.primary));
            }
        }

        seqno.fetch_max(next_seqno);
        visible_seqno.fetch_max(seqno.get());

        let keyspace_map = Arc::new(RwLock::new(Keyspaces::with_capacity(
            recovered_keyspaces.len(),
        )));
        let config = Arc::new(config);
        let meta_keyspace = MetaKeyspace::new(meta_tree);
        let supervisor = Supervisor::new(SupervisorInner {
            db_config: Arc::clone(&config),
            keyspaces: keyspace_map,
            maintenance: MaintenanceManager::default(),
            meta_keyspace: meta_keyspace.clone(),
            catalog_publication_lock: Mutex::default(),
            keyspace_administration_lock: Mutex::default(),
            write_buffer_size: WriteBufferManager::default(),
            snapshot_tracker: SnapshotTracker::new(visible_seqno),
            journal: active_journal,
            journal_manager: Arc::new(RwLock::new(JournalManager::new(
                &config.path,
                config.storage_policy.max_journal_files(),
            ))),
            backpressure_lock: Mutex::default(),
            journal_progress: Condvar::new(),
            maintenance_terminal: std::sync::OnceLock::new(),
            seqno,
        });
        let active_thread_counter = Arc::<AtomicUsize>::default();
        let stats = Arc::<Stats>::default();
        let inner = DatabaseInner {
            supervisor,
            worker_pool: WorkerPool::prepare(config.maintenance_worker_count()),
            keyspace_id_counter: SequenceNumberCounter::new(next_keyspace_id),
            meta_keyspace,
            config,
            stop_signal: lsm_tree::stop_signal::StopSignal::default(),
            active_thread_counter,
            stats,
            lock_file,
        };
        #[cfg(feature = "test-faults")]
        crate::drop::increment_drop_counter();
        let db = Database(Arc::new(inner));

        let application_keyspace_count = recovered_keyspaces.len();
        let mut recovered_flush_ids = Vec::with_capacity(application_keyspace_count);
        {
            let mut runtime_keyspaces = db.supervisor.keyspaces.write().expect("lock is poisoned");
            for recovered in recovered_keyspaces {
                let keyspace_id = recovered.id;
                let flush_pending = recovered.tree.sealed_memtable_count() > 0;
                #[cfg(feature = "test-faults")]
                crate::test_faults::maybe_fail_recovery_commit(
                    crate::test_faults::RecoveryCommitFault::RuntimeKeyspaceInstall,
                )
                .map_err(|primary| {
                    commit_failure(
                        progress,
                        RecoveryCommitStage::RuntimeKeyspace { keyspace_id },
                        primary.into(),
                    )
                })?;
                let handle = Keyspace::from_database(
                    keyspace_id,
                    &db,
                    recovered.tree,
                    recovered.name.clone(),
                    recovered.config,
                )
                .map_err(|primary| {
                    commit_failure(
                        progress,
                        RecoveryCommitStage::RuntimeKeyspace { keyspace_id },
                        primary,
                    )
                })?;
                runtime_keyspaces.insert(recovered.name, handle);
                progress.runtime_keyspaces_installed = progress
                    .runtime_keyspaces_installed
                    .checked_add(1)
                    .ok_or_else(|| {
                        commit_failure(
                            progress,
                            RecoveryCommitStage::RuntimeKeyspace { keyspace_id },
                            Error::unrecoverable(),
                        )
                    })?;
                if flush_pending {
                    recovered_flush_ids.push(keyspace_id);
                }
            }
        }

        match install_recovered_journals(&db, sealed_journals) {
            Ok(retired) => progress.sealed_journals_retired = retired,
            Err(failure) => {
                progress.sealed_journals_retired = failure.retired;
                return Err(commit_failure(
                    progress,
                    journal_maintenance_stage(failure.stage),
                    failure.primary,
                ));
            }
        }
        db.supervisor
            .write_buffer_size
            .install_recovered(logical_memtable_charge);
        db.supervisor
            .snapshot_tracker
            .set(db.supervisor.seqno.get());
        db.supervisor.snapshot_tracker.gc();
        let metadata_pending = db.meta_keyspace.has_compaction_debt().map_err(|primary| {
            commit_failure(progress, RecoveryCommitStage::RecoveredMaintenance, primary)
        })?;
        let recovered_plan = RecoveredMaintenancePlan::new(
            application_keyspace_count,
            metadata_pending,
            recovered_flush_ids,
        )
        .map_err(|primary| {
            commit_failure(progress, RecoveryCommitStage::RecoveredMaintenance, primary)
        })?;
        let installed_maintenance_items = db
            .supervisor
            .maintenance
            .install_recovered_plan(recovered_plan)
            .map_err(|primary| {
                commit_failure(progress, RecoveryCommitStage::RecoveredMaintenance, primary)
            })?;
        progress.recovered_maintenance_items = installed_maintenance_items;

        if db.config.maintenance_workers_enabled() {
            match db.worker_pool.start(
                db.config.maintenance_worker_count(),
                &db.supervisor,
                &db.stats,
                &crate::poison_dart::PoisonDart::new(db.supervisor.clone()),
                &db.active_thread_counter,
            ) {
                Ok(workers_started) => progress.workers_started = workers_started,
                Err(failure) => {
                    progress.workers_started = failure.workers_started;
                    let error = commit_failure(
                        progress,
                        RecoveryCommitStage::WorkerStartup {
                            worker_index: failure.worker_index,
                        },
                        failure.primary,
                    );
                    drop(db);
                    return Err(error);
                }
            }

            match db
                .supervisor
                .publish_initial_recovered_maintenance(&db.worker_pool.sender)
            {
                Ok(_) => {}
                Err(primary) => {
                    let error = commit_failure(
                        progress,
                        RecoveryCommitStage::RecoveryWakePublication,
                        primary,
                    );
                    drop(db);
                    return Err(error);
                }
            }
        }

        Ok(db)
    }
}
