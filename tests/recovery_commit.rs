// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    test_faults::{fail_recovery_commit_at, RecoveryCommitFault},
    CommitState, Config, Database, Error, ErrorClass, RecoveryCommitProgress, RecoveryCommitStage,
};
use std::{
    error::Error as _,
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
};
use test_log::test;

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(support::storage_policy(), path)
}

fn create(path: &Path) -> fjall::Result<Database> {
    Database::create(config(path)?)
}

fn recover(path: &Path) -> fjall::Result<Database> {
    Database::recover(config(path)?)
}

fn populated(path: &Path) -> fjall::Result<()> {
    let db = create(path)?;
    let keyspace = db.create_keyspace("application")?;
    keyspace.insert("key", "value")?;
    drop(db);
    Ok(())
}

fn append_tail(path: impl AsRef<Path>) -> std::io::Result<()> {
    let mut file = OpenOptions::new().append(true).open(path)?;
    file.write_all(b"incomplete recovery tail")?;
    file.sync_all()
}

fn commit_error(
    result: fjall::Result<Database>,
) -> (RecoveryCommitStage, RecoveryCommitProgress, Error) {
    let error = match result {
        Ok(_) => panic!("expected database-wide recovery commit provenance"),
        Err(error) => error,
    };
    let stage = error
        .recovery_stage()
        .expect("recovery failure should retain its exact commit stage");
    let progress = error
        .recovery_progress()
        .expect("recovery failure should retain its bounded progress");
    assert_eq!(ErrorClass::Integrity, error.class());
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    (stage, progress, error)
}

fn assert_primary_io(error: &Error) {
    let primary = error
        .source()
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("recovery diagnostics should retain the primary Fjall error");
    assert!(matches!(primary.class(), ErrorClass::Io(_)));
}

fn two_repair_fixture(path: &Path) -> fjall::Result<()> {
    let db = create(path)?;
    let keyspace = db.create_keyspace("application")?;
    keyspace.insert("first", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    keyspace.insert("second", "value")?;
    drop(db);
    append_tail(path.join("0.jnl"))?;
    append_tail(path.join("1.jnl"))?;
    Ok(())
}

#[test]
fn first_journal_repair_failure_is_mutation_free_and_identified() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    two_repair_fixture(folder.path())?;
    let before = [
        std::fs::metadata(folder.path().join("0.jnl"))?.len(),
        std::fs::metadata(folder.path().join("1.jnl"))?.len(),
    ];

    let fault = fail_recovery_commit_at(RecoveryCommitFault::JournalRepairBeforeApply, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(RecoveryCommitStage::JournalRepair { journal_id: 0 }, stage);
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    assert_eq!(
        before,
        [
            std::fs::metadata(folder.path().join("0.jnl"))?.len(),
            std::fs::metadata(folder.path().join("1.jnl"))?.len(),
        ]
    );
    drop(fault);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn later_journal_repair_persist_failure_reports_completed_prefix_and_reconciles_retry(
) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    two_repair_fixture(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::JournalFileSync, 4);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(RecoveryCommitStage::JournalRepair { journal_id: 1 }, stage);
    assert_eq!(1, progress.journal_repairs_completed());
    assert!(!progress.active_journal_ready());
    assert_primary_io(&error);
    drop(fault);

    let reconciliation = fail_recovery_commit_at(RecoveryCommitFault::JournalFileSync, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::JournalFileReconciliation { journal_id: 1 },
        stage
    );
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    drop(reconciliation);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn active_journal_directory_failure_retains_stage_and_reconciles_retry() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;
    std::fs::remove_file(folder.path().join("0.jnl"))?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::DatabaseDirectorySync, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::ActiveJournalPublication { journal_id: 0 },
        stage
    );
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    assert!(folder.path().join("0.jnl").is_file());
    drop(fault);

    let reconciliation = fail_recovery_commit_at(RecoveryCommitFault::DatabaseDirectorySync, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(RecoveryCommitStage::DatabaseDirectoryReconciliation, stage);
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    drop(reconciliation);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn active_journal_initialization_failure_cleans_unpublished_file() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;
    let journal = folder.path().join("0.jnl");
    std::fs::remove_file(&journal)?;

    let fault = fjall::test_faults::fail_next_journal_file_initialization();
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::ActiveJournalPublication { journal_id: 0 },
        stage
    );
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    assert!(!journal.try_exists()?);
    drop(fault);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn active_journal_persist_failure_does_not_claim_readiness_and_reconciles_retry(
) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::JournalFileSync, 3);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::ActiveJournalPersist { journal_id: 0 },
        stage
    );
    assert!(!progress.active_journal_ready());
    assert_primary_io(&error);
    drop(fault);

    let reconciliation = fail_recovery_commit_at(RecoveryCommitFault::JournalFileSync, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::JournalFileReconciliation { journal_id: 0 },
        stage
    );
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    drop(reconciliation);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn metadata_and_application_finish_failures_advance_exactly() -> fjall::Result<()> {
    for (fault_point, expected_stage, metadata_finished) in [
        (
            RecoveryCommitFault::MetadataTreeFinish,
            RecoveryCommitStage::MetadataTree,
            false,
        ),
        (
            RecoveryCommitFault::ApplicationTreeFinish,
            RecoveryCommitStage::ApplicationTree { keyspace_id: 1 },
            true,
        ),
    ] {
        let folder = tempfile::tempdir()?;
        populated(folder.path())?;
        let fault = fail_recovery_commit_at(fault_point, 1);
        let (stage, progress, error) = commit_error(recover(folder.path()));
        assert_eq!(expected_stage, stage);
        assert!(progress.active_journal_ready());
        assert_eq!(metadata_finished, progress.metadata_tree_finished());
        assert_eq!(0, progress.application_trees_finished());
        assert_primary_io(&error);
        drop(fault);
        drop(recover(folder.path())?);
    }
    Ok(())
}

fn add_orphans(path: &Path) -> std::io::Result<[PathBuf; 2]> {
    let first = path.join("keyspaces").join("999");
    let second = path.join("keyspaces").join("1000");
    std::fs::create_dir(&first)?;
    std::fs::create_dir(&second)?;
    std::fs::write(first.join("sentinel"), b"first")?;
    std::fs::write(second.join("sentinel"), b"second")?;
    Ok([first, second])
}

#[test]
fn later_orphan_failure_reports_completed_removal_count() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;
    let orphans = add_orphans(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::OrphanRemoval, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert!(matches!(
        stage,
        RecoveryCommitStage::OrphanKeyspace {
            keyspace_id: 999 | 1000
        }
    ));
    assert!(progress.active_journal_ready());
    assert!(progress.metadata_tree_finished());
    assert_eq!(1, progress.application_trees_finished());
    assert_eq!(1, progress.orphan_keyspaces_retired());
    assert_eq!(1, orphans.iter().filter(|path| path.exists()).count());
    assert_primary_io(&error);
    drop(fault);

    drop(recover(folder.path())?);
    assert!(orphans.iter().all(|path| !path.exists()));
    Ok(())
}

#[test]
fn first_orphan_failure_preserves_both_targets() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;
    let orphans = add_orphans(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::OrphanRemoval, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert!(matches!(
        stage,
        RecoveryCommitStage::OrphanKeyspace {
            keyspace_id: 999 | 1000
        }
    ));
    assert_eq!(0, progress.orphan_keyspaces_retired());
    assert!(orphans.iter().all(|path| path.exists()));
    assert_primary_io(&error);
    drop(fault);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn orphan_directory_sync_failure_reports_durable_prefix_and_reconciles_retry() -> fjall::Result<()>
{
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;
    let orphans = add_orphans(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::KeyspaceDirectorySync, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    let RecoveryCommitStage::KeyspaceDirectorySync { keyspace_id } = stage else {
        panic!("expected keyspace-directory synchronization stage");
    };
    assert!(matches!(keyspace_id, 999 | 1000));
    assert_eq!(0, progress.orphan_keyspaces_retired());
    assert_eq!(1, orphans.iter().filter(|path| path.exists()).count());
    assert_primary_io(&error);
    drop(fault);

    let reconciliation = fail_recovery_commit_at(RecoveryCommitFault::KeyspaceDirectorySync, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(RecoveryCommitStage::KeyspaceDirectoryReconciliation, stage);
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    drop(reconciliation);

    drop(recover(folder.path())?);
    assert!(orphans.iter().all(|path| !path.exists()));
    Ok(())
}

fn sealed_journal_fixture(path: &Path) -> fjall::Result<()> {
    let db = create(path)?;
    drop(db);
    for journal_id in [1_u64, 2] {
        let journal = path.join(format!("{journal_id}.jnl"));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(journal)?;
        file.sync_all()?;
    }
    Ok(())
}

#[test]
fn later_sealed_journal_failure_reports_retired_prefix() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    sealed_journal_fixture(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::SealedJournalRemoval, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::SealedJournalRetirement { journal_id: 1 },
        stage
    );
    assert_eq!(1, progress.sealed_journals_retired());
    assert!(!folder.path().join("0.jnl").try_exists()?);
    assert!(folder.path().join("1.jnl").is_file());
    assert!(folder.path().join("2.jnl").is_file());
    assert_primary_io(&error);
    drop(fault);

    drop(recover(folder.path())?);
    assert!(!folder.path().join("1.jnl").try_exists()?);
    assert!(folder.path().join("2.jnl").is_file());
    Ok(())
}

#[test]
fn first_sealed_journal_failure_preserves_inventory() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    sealed_journal_fixture(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::SealedJournalRemoval, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::SealedJournalRetirement { journal_id: 0 },
        stage
    );
    assert_eq!(0, progress.sealed_journals_retired());
    assert!(folder.path().join("0.jnl").is_file());
    assert!(folder.path().join("1.jnl").is_file());
    assert!(folder.path().join("2.jnl").is_file());
    assert_primary_io(&error);
    drop(fault);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn sealed_journal_directory_failure_reports_durable_prefix_and_reconciles_retry(
) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    sealed_journal_fixture(folder.path())?;

    let fault = fail_recovery_commit_at(RecoveryCommitFault::DatabaseDirectorySync, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::JournalDirectorySync { journal_id: 0 },
        stage
    );
    assert_eq!(0, progress.sealed_journals_retired());
    assert!(!folder.path().join("0.jnl").try_exists()?);
    assert!(folder.path().join("1.jnl").is_file());
    assert_primary_io(&error);
    drop(fault);

    let reconciliation = fail_recovery_commit_at(RecoveryCommitFault::DatabaseDirectorySync, 1);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(RecoveryCommitStage::DatabaseDirectoryReconciliation, stage);
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    drop(reconciliation);

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn later_runtime_install_failure_reports_exact_prefix_and_retries() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create(folder.path())?;
        db.create_keyspace("first")?.insert("key", "first")?;
        db.create_keyspace("second")?.insert("key", "second")?;
    }

    let fault = fail_recovery_commit_at(RecoveryCommitFault::RuntimeKeyspaceInstall, 2);
    let (stage, progress, error) = commit_error(recover(folder.path()));
    assert_eq!(
        RecoveryCommitStage::RuntimeKeyspace { keyspace_id: 2 },
        stage
    );
    assert!(progress.active_journal_ready());
    assert!(progress.metadata_tree_finished());
    assert_eq!(2, progress.application_trees_finished());
    assert_eq!(1, progress.runtime_keyspaces_installed());
    assert_eq!(0, progress.recovered_maintenance_items());
    assert_eq!(0, progress.workers_started());
    assert!(!progress.recovery_wake_published());
    assert_primary_io(&error);
    drop(fault);

    let reopened = recover(folder.path())?;
    let _first = reopened.open_keyspace("first")?;
    let _second = reopened.open_keyspace("second")?;
    Ok(())
}
