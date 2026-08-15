// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    CommitState, Config, Database, Error, ErrorClass, RecoveryCommitProgress, RecoveryCommitStage,
};
use std::{error::Error as _, path::Path};
use test_log::test;

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(support::storage_policy(), path)
}

fn create_recovered_flush(path: &Path) -> fjall::Result<()> {
    let db = fjall::test_faults::create_without_maintenance_workers(config(path)?)?;
    let keyspace = db.create_keyspace("application")?;
    support::settle_metadata_maintenance(&db)?;
    keyspace.insert("key", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    Ok(())
}

fn recovery_commit_error(
    result: fjall::Result<Database>,
) -> (RecoveryCommitStage, RecoveryCommitProgress, Error) {
    let error = match result {
        Ok(_) => panic!("expected database-wide recovery commit failure"),
        Err(error) => error,
    };
    let stage = error
        .recovery_stage()
        .expect("recovery failure should retain its exact commit stage");
    let progress = error
        .recovery_progress()
        .expect("recovery failure should retain bounded progress");
    assert_eq!(ErrorClass::Integrity, error.class());
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    (stage, progress, error)
}

fn recovery_primary(error: &Error) -> &Error {
    error
        .source()
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("recovery diagnostics should retain the primary Fjall error")
}

#[test]
fn fixed_pool_spawn_failure_rolls_back_fresh_creation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    assert_eq!(0, fjall::test_faults::active_worker_count());
    let fault = fjall::test_faults::fail_worker_spawn_at(1);

    let error = match Database::create(config(folder.path())?) {
        Ok(_) => panic!("the second fixed worker spawn should fail"),
        Err(error) => error,
    };
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(0, fjall::test_faults::active_worker_count());
    for entry in ["version", "version.pending", "lock", "0.jnl", "keyspaces"] {
        assert!(
            !folder.path().join(entry).try_exists()?,
            "failed fresh startup retained {entry}"
        );
    }
    drop(fault);

    let db = Database::create(config(folder.path())?)?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&db));
    drop(db);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}

#[test]
fn recovery_spawn_failures_report_the_fixed_pool_prefix() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovered_flush(folder.path())?;

    for (worker_index, workers_started) in [(0, 0), (1, 1)] {
        let fault = fjall::test_faults::fail_worker_spawn_at(worker_index);
        let (stage, progress, error) =
            recovery_commit_error(Database::recover(config(folder.path())?));
        assert_eq!(RecoveryCommitStage::WorkerStartup { worker_index }, stage);
        assert!(progress.active_journal_ready());
        assert!(progress.metadata_tree_finished());
        assert_eq!(1, progress.application_trees_finished());
        assert_eq!(1, progress.runtime_keyspaces_installed());
        assert_eq!(1, progress.recovered_maintenance_items());
        assert_eq!(workers_started, progress.workers_started());
        assert!(!progress.recovery_wake_published());
        assert!(matches!(
            recovery_primary(&error).class(),
            ErrorClass::Io(_)
        ));
        assert_eq!(0, fjall::test_faults::active_worker_count());
        drop(fault);
    }

    let reopened = Database::recover(config(folder.path())?)?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&reopened));
    let keyspace = reopened.open_keyspace("application")?;
    let generation = fjall::test_faults::flush_progress(&keyspace)
        .expect("recovery should register application progress")
        .requested;
    fjall::test_faults::wait_for_flush_generation(&keyspace, generation)?;
    let snapshot = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("completed recovered plan remains inspectable");
    assert_eq!(1, snapshot.completed_prefix);
    assert_eq!(0, snapshot.remaining_application_items);
    drop(reopened);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}

#[test]
fn recovery_wake_failure_rolls_back_the_complete_fixed_pool() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovered_flush(folder.path())?;

    let fault = fjall::test_faults::fail_next_maintenance_wake();
    let (stage, progress, error) = recovery_commit_error(Database::recover(config(folder.path())?));
    assert_eq!(RecoveryCommitStage::RecoveryWakePublication, stage);
    assert_eq!(1, progress.runtime_keyspaces_installed());
    assert_eq!(1, progress.recovered_maintenance_items());
    assert_eq!(2, progress.workers_started());
    assert!(!progress.recovery_wake_published());
    assert_eq!(
        ErrorClass::MaintenanceTerminal,
        recovery_primary(&error).class()
    );
    assert!(recovery_primary(&error)
        .to_string()
        .contains("MaintenanceChannelClosed"));
    assert_eq!(0, fjall::test_faults::active_worker_count());
    drop(fault);

    let reopened = Database::recover(config(folder.path())?)?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&reopened));
    drop(reopened);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}

#[test]
fn create_and_recover_always_start_the_same_fixed_pool() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let created = Database::create(config(folder.path())?)?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&created));
    drop(created);
    assert_eq!(0, fjall::test_faults::active_worker_count());

    let recovered = Database::recover(config(folder.path())?)?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&recovered));
    let plan = fjall::test_faults::recovered_maintenance_snapshot(&recovered)
        .expect("zero-debt recovery should retain its fixed plan");
    assert_eq!(0, plan.total_items);
    assert!(!plan.initial_wake_published);
    drop(recovered);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}

#[test]
fn test_fault_opening_can_pause_the_fixed_pool_without_public_tuning() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let created = fjall::test_faults::create_without_maintenance_workers(config(folder.path())?)?;
    assert_eq!(0, fjall::test_faults::database_worker_count(&created));
    drop(created);

    let recovered =
        fjall::test_faults::recover_without_maintenance_workers(config(folder.path())?)?;
    assert_eq!(0, fjall::test_faults::database_worker_count(&recovered));
    drop(recovered);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}
