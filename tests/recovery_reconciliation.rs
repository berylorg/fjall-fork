// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    test_faults::{fail_recovery_commit_at, RecoveryCommitFault},
    CommitState, Config, Database, Error, ErrorClass, RecoveryCommitProgress, RecoveryCommitStage,
};
use std::{error::Error as _, path::Path};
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

fn two_journal_fixture(path: &Path) -> fjall::Result<()> {
    let db = create(path)?;
    let keyspace = db.create_keyspace("application")?;
    keyspace.insert("first", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    keyspace.insert("second", "value")?;
    drop(db);
    Ok(())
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

fn expect_reconciliation_failure(
    path: &Path,
    fault: RecoveryCommitFault,
    occurrence: u64,
    expected_stage: RecoveryCommitStage,
) {
    let fault = fail_recovery_commit_at(fault, occurrence);
    let (stage, progress, error) = commit_error(recover(path));
    assert_eq!(expected_stage, stage);
    assert_eq!(RecoveryCommitProgress::default(), progress);
    assert_primary_io(&error);
    drop(fault);
}

#[test]
fn journal_file_reconciliation_repeats_in_ascending_identity_order() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    two_journal_fixture(folder.path())?;

    for _ in 0..2 {
        expect_reconciliation_failure(
            folder.path(),
            RecoveryCommitFault::JournalFileSync,
            2,
            RecoveryCommitStage::JournalFileReconciliation { journal_id: 1 },
        );
    }

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn database_directory_reconciliation_repeats_before_commit() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;

    for _ in 0..2 {
        expect_reconciliation_failure(
            folder.path(),
            RecoveryCommitFault::DatabaseDirectorySync,
            1,
            RecoveryCommitStage::DatabaseDirectoryReconciliation,
        );
    }

    drop(recover(folder.path())?);
    Ok(())
}

#[test]
fn keyspace_directory_reconciliation_repeats_before_commit() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated(folder.path())?;

    for _ in 0..2 {
        expect_reconciliation_failure(
            folder.path(),
            RecoveryCommitFault::KeyspaceDirectorySync,
            1,
            RecoveryCommitStage::KeyspaceDirectoryReconciliation,
        );
    }

    drop(recover(folder.path())?);
    Ok(())
}
