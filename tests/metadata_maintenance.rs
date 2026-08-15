// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass};
use std::path::Path;
use test_log::test;

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(support::storage_policy(), path)
}

fn create_without_workers(path: &Path) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path)?)
}

fn create(path: &Path) -> fjall::Result<Database> {
    Database::create(config(path)?)
}

fn retained_source<'a>(error: &'a Error, expected_diagnostic: &str) -> &'a Error {
    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    let source = std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("background terminal should retain its exact Fjall source");
    assert_eq!(ErrorClass::MaintenanceTerminal, source.class());
    assert!(
        format!("{source}").contains(expected_diagnostic),
        "expected {expected_diagnostic} diagnostic in {source}"
    );
    source
}

fn expect_keyspace_error(result: fjall::Result<fjall::Keyspace>, context: &str) -> Error {
    match result {
        Ok(_) => panic!("{context}"),
        Err(error) => error,
    }
}

#[test]
fn requests_coalesce_and_exact_waiters_complete_together() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path())?;

    db.create_keyspace("first")?;
    let first = fjall::test_faults::metadata_progress(&db);
    assert_eq!(1, first.requested);
    assert_eq!(0, first.completed);
    assert!(first.queued);
    assert_eq!(1, fjall::test_faults::maintenance_queue_len(&db));

    let waiter_a = fjall::test_faults::spawn_metadata_waiter(&db, 1);
    let waiter_b = fjall::test_faults::spawn_metadata_waiter(&db, 1);
    assert!(fjall::test_faults::wait_for_metadata_waiters(&db, 2));
    assert!(fjall::test_faults::run_next_maintenance(&db)?);
    waiter_a.join()?;
    waiter_b.join()?;

    db.create_keyspace("second")?;
    db.create_keyspace("third")?;
    let coalesced = fjall::test_faults::metadata_progress(&db);
    assert_eq!(3, coalesced.requested);
    assert_eq!(1, coalesced.completed);
    assert!(coalesced.queued);
    assert!(!coalesced.active);
    assert_eq!(1, fjall::test_faults::maintenance_queue_len(&db));

    assert!(fjall::test_faults::run_next_maintenance(&db)?);
    fjall::test_faults::wait_for_metadata_generation(&db, 3)?;
    let complete = fjall::test_faults::metadata_progress(&db);
    assert_eq!(3, complete.requested);
    assert_eq!(3, complete.completed);
    assert!(!complete.queued);
    assert!(!fjall::test_faults::metadata_topology(&db)?.has_compaction_debt);
    Ok(())
}

#[test]
fn publication_during_active_compaction_requeues_the_same_token() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path())?;
    db.create_keyspace("first")?;
    support::settle_metadata_maintenance(&db)?;
    db.create_keyspace("second")?;

    let pause = fjall::test_faults::arm_metadata_after_compaction_pause();
    let runner_db = db.clone();
    let runner = std::thread::spawn(move || fjall::test_faults::run_next_maintenance(&runner_db));
    assert!(pause.wait_until_reached());

    let compacted = fjall::test_faults::metadata_topology(&db)?;
    assert_eq!(1, compacted.persisted_runs);
    db.create_keyspace("third")?;
    assert_eq!(3, fjall::test_faults::metadata_progress(&db).requested);
    pause.release();
    assert!(runner.join().expect("metadata runner should not panic")?);

    let requeued = fjall::test_faults::metadata_progress(&db);
    assert_eq!(1, requeued.completed);
    assert!(requeued.queued);
    assert!(!requeued.active);
    assert!(fjall::test_faults::metadata_topology(&db)?.has_compaction_debt);

    assert!(fjall::test_faults::run_next_maintenance(&db)?);
    fjall::test_faults::wait_for_metadata_generation(&db, 3)?;
    assert!(!fjall::test_faults::metadata_topology(&db)?.has_compaction_debt);
    Ok(())
}

#[test]
fn failed_requeue_wake_linearizes_before_new_catalog_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();
    let db = create_without_workers(path)?;
    db.create_keyspace("first")?;
    support::settle_metadata_maintenance(&db)?;
    db.create_keyspace("second")?;

    let pause = fjall::test_faults::arm_metadata_after_compaction_pause();
    let runner_db = db.clone();
    let runner = std::thread::spawn(move || fjall::test_faults::run_next_maintenance(&runner_db));
    assert!(pause.wait_until_reached());
    db.create_keyspace("third")?;
    let waiter = fjall::test_faults::spawn_metadata_waiter(&db, 3);
    assert!(waiter.wait_until_registered());

    let requeue_pause = fjall::test_faults::arm_metadata_requeue_wake_pause();
    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    pause.release();
    assert!(requeue_pause.wait_until_reached());

    let creator_db = db.clone();
    let (ready_sender, ready_receiver) = std::sync::mpsc::sync_channel(1);
    let (creator_sender, creator_receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = ready_sender.send(());
        let _ = creator_sender.send(creator_db.create_keyspace("fourth"));
    });
    ready_receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("catalog caller should start before requeue classification");
    assert!(matches!(
        creator_receiver.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    assert!(!path.join("keyspaces").join("4").try_exists()?);

    requeue_pause.release();
    let runner_error = runner
        .join()
        .expect("metadata runner should not panic")
        .expect_err("metadata requeue wake should fail");
    let runner_source = retained_source(&runner_error, "MaintenanceChannelClosed");
    assert_eq!(
        Some(CommitState::Indeterminate),
        runner_source.commit_state()
    );
    let waiter_error = waiter
        .join()
        .expect_err("newer exact generation should resolve with wake terminal");
    let waiter_source = retained_source(&waiter_error, "MaintenanceChannelClosed");
    assert!(std::ptr::eq(runner_source, waiter_source));

    let creator_error = expect_keyspace_error(
        creator_receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("catalog caller should resolve after completion classification"),
        "catalog mutation crossed failed requeue-wake linearization",
    );
    let creator_source = retained_source(&creator_error, "MaintenanceChannelClosed");
    creator.join().expect("catalog caller should not panic");
    assert!(std::ptr::eq(runner_source, creator_source));
    assert!(!path.join("keyspaces").join("4").try_exists()?);

    let progress = fjall::test_faults::metadata_progress(&db);
    assert_eq!(3, progress.requested);
    assert_eq!(1, progress.completed);
    assert!(progress.queued);
    assert!(!progress.active);
    drop(wake_fault);
    Ok(())
}

#[test]
fn fixed_worker_pool_finishes_coalesced_metadata_progress() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(folder.path())?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&db));

    for index in 0..12 {
        db.create_keyspace(&format!("keyspace-{index}"))?;
    }
    let target = fjall::test_faults::metadata_progress(&db).requested;
    fjall::test_faults::wait_for_metadata_generation(&db, target)?;
    let complete = fjall::test_faults::metadata_progress(&db);
    assert_eq!(target, complete.completed);
    assert!(!complete.queued);
    assert!(!complete.active);
    assert!(!fjall::test_faults::metadata_topology(&db)?.has_compaction_debt);
    Ok(())
}

#[test]
fn metadata_worker_panic_resolves_exact_waiters_with_retained_terminal() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(folder.path())?;
    let panic_fault = fjall::test_faults::panic_next_maintenance_task();

    db.create_keyspace("items")?;
    let target = fjall::test_faults::metadata_progress(&db).requested;
    let error = fjall::test_faults::wait_for_metadata_generation(&db, target)
        .expect_err("metadata worker panic should resolve the exact waiter");
    let retained = retained_source(&error, "MaintenanceWorkerPanicked");
    assert_eq!(Some(CommitState::Indeterminate), retained.commit_state());

    let mutation = expect_keyspace_error(
        db.create_keyspace("blocked"),
        "the retained worker terminal should reject later mutation",
    );
    let later = retained_source(&mutation, "MaintenanceWorkerPanicked");
    assert!(std::ptr::eq(retained, later));
    drop(panic_fault);
    Ok(())
}

#[test]
fn shutdown_resolves_metadata_waiter_without_retaining_database_owner() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path())?;
    db.create_keyspace("items")?;
    let target = fjall::test_faults::metadata_progress(&db).requested;
    let waiter = fjall::test_faults::spawn_metadata_waiter(&db, target);
    assert!(waiter.wait_until_registered());

    drop(db);
    let error = waiter
        .join()
        .expect_err("shutdown should resolve accepted metadata work");
    let source = retained_source(&error, "MaintenanceShutdown");
    assert_eq!(Some(CommitState::Indeterminate), source.commit_state());
    Ok(())
}
