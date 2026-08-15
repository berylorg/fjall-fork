// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, Keyspace, StoragePolicy};
use std::{path::Path, sync::mpsc};
use test_log::test;

const NAMES: [&str; 3] = ["first", "second", "third"];

fn policy() -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        merge_sources: 8,
        application_keyspaces: 3,
        journal_files: 8,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(policy(), path)
}

fn create_without_workers(path: &Path) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path)?)
}

fn recover_without_workers(path: &Path) -> fjall::Result<Database> {
    fjall::test_faults::recover_without_maintenance_workers(config(path)?)
}

fn create_recovery_fixture(path: &Path, settle_metadata: bool) -> fjall::Result<()> {
    let db = create_without_workers(path)?;
    for name in NAMES {
        let keyspace = db.create_keyspace(name)?;
        keyspace.insert("key", name)?;
    }
    if settle_metadata {
        support::settle_metadata_maintenance(&db)?;
    }
    fjall::test_faults::rotate_journal(&db)?;
    Ok(())
}

fn reopened_keyspaces(database: &Database) -> fjall::Result<[Keyspace; 3]> {
    Ok([
        database.open_keyspace(NAMES[0])?,
        database.open_keyspace(NAMES[1])?,
        database.open_keyspace(NAMES[2])?,
    ])
}

fn retained_source(error: &Error) -> &Error {
    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("background terminal should retain its exact Fjall source")
}

#[test]
fn catalog_bounded_plan_is_complete_and_unpublished() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovery_fixture(folder.path(), false)?;

    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    let reopened = recover_without_workers(folder.path())?;
    drop(wake_fault);

    let snapshot = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("recovery should install one plan");
    assert_eq!(4, snapshot.total_items);
    assert_eq!(0, snapshot.completed_prefix);
    assert_eq!(1, snapshot.remaining_metadata_items);
    assert_eq!(3, snapshot.remaining_application_items);
    assert!(
        snapshot.remaining_application_items
            < fjall::test_faults::next_keyspace_identity(&reopened)
    );
    assert!(!snapshot.owner_queued);
    assert!(!snapshot.owner_active);
    assert!(!snapshot.initial_wake_published);
    assert_eq!(0, fjall::test_faults::maintenance_queue_len(&reopened));
    assert_eq!(0, fjall::test_faults::maintenance_wake_queue_len(&reopened));

    let metadata = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(1, metadata.requested);
    assert_eq!(0, metadata.completed);
    assert!(metadata.queued);
    for keyspace in reopened_keyspaces(&reopened)? {
        let progress = fjall::test_faults::flush_progress(&keyspace).expect("registered keyspace");
        assert_eq!(1, progress.requested);
        assert_eq!(0, progress.completed);
        assert!(progress.queued);
    }
    Ok(())
}

#[test]
fn initial_publication_emits_the_plan_wake_once() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovery_fixture(folder.path(), true)?;
    let reopened = recover_without_workers(folder.path())?;
    assert_eq!(0, fjall::test_faults::maintenance_wake_queue_len(&reopened));

    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    let published = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("recovery should retain its published plan");
    assert!(published.owner_queued);
    assert!(published.initial_wake_published);
    assert_eq!(1, fjall::test_faults::maintenance_queue_len(&reopened));
    assert_eq!(1, fjall::test_faults::maintenance_wake_queue_len(&reopened));

    assert!(!fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert_eq!(1, fjall::test_faults::maintenance_wake_queue_len(&reopened));
    Ok(())
}

#[test]
fn initial_publication_rejects_an_impossible_occupied_wake_slot() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovery_fixture(folder.path(), true)?;
    let reopened = recover_without_workers(folder.path())?;

    fjall::test_faults::occupy_maintenance_wake_slot(&reopened)?;
    fjall::test_faults::occupy_maintenance_wake_slot(&reopened)?;
    assert_eq!(2, fjall::test_faults::maintenance_wake_queue_len(&reopened));

    let error = fjall::test_faults::publish_initial_recovered_maintenance(&reopened)
        .expect_err("an occupied wake slot must reject strict initial publication");
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(None, error.commit_state());
    let snapshot = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("strict publication failure should retain the idle plan");
    assert!(!snapshot.owner_queued);
    assert!(!snapshot.owner_active);
    assert!(!snapshot.initial_wake_published);
    assert_eq!(0, fjall::test_faults::maintenance_queue_len(&reopened));
    assert_eq!(2, fjall::test_faults::maintenance_wake_queue_len(&reopened));
    Ok(())
}

#[test]
fn recovered_plan_advances_exactly_one_item() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovery_fixture(folder.path(), true)?;
    let reopened = recover_without_workers(folder.path())?;

    let before = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("recovery should install one plan");
    assert_eq!(3, before.total_items);
    assert_eq!(0, before.remaining_metadata_items);
    assert_eq!(3, before.remaining_application_items);
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert!(fjall::test_faults::run_next_maintenance(&reopened)?);

    let after = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("two plan items should remain");
    assert_eq!(1, after.completed_prefix);
    assert_eq!(2, after.remaining_application_items);
    assert!(after.owner_queued);
    assert!(!after.owner_active);

    let completed = reopened_keyspaces(&reopened)?
        .into_iter()
        .filter(|keyspace| {
            let progress =
                fjall::test_faults::flush_progress(keyspace).expect("registered keyspace");
            progress.completed == progress.requested
        })
        .count();
    assert_eq!(1, completed);
    Ok(())
}

#[test]
fn rearm_failure_preserves_cursor_and_resolves_all_plan_observers() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovery_fixture(folder.path(), true)?;
    let reopened = recover_without_workers(folder.path())?;
    let keyspaces = reopened_keyspaces(&reopened)?;
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);

    let (result_sender, result_receiver) = mpsc::channel();
    let mut waiters = Vec::with_capacity(keyspaces.len());
    for keyspace in &keyspaces {
        let keyspace = keyspace.clone();
        let generation = fjall::test_faults::flush_progress(&keyspace)
            .expect("registered recovered progress")
            .requested;
        let sender = result_sender.clone();
        waiters.push(std::thread::spawn(move || {
            sender
                .send(fjall::test_faults::wait_for_flush_generation(
                    &keyspace, generation,
                ))
                .expect("wait-result receiver should remain live");
        }));
    }
    drop(result_sender);
    for keyspace in &keyspaces {
        assert!(fjall::test_faults::wait_for_flush_waiters(keyspace, 1));
    }

    let rearm_pause = fjall::test_faults::arm_recovered_maintenance_rearm_pause();
    let runner_database = reopened.clone();
    let runner =
        std::thread::spawn(move || fjall::test_faults::run_next_maintenance(&runner_database));
    assert!(rearm_pause.wait_until_reached());
    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    rearm_pause.release();

    let runner_error = runner
        .join()
        .expect("maintenance runner should not panic")
        .expect_err("recovered-plan rearm should fail");
    let runner_source = retained_source(&runner_error);
    assert_eq!(ErrorClass::MaintenanceTerminal, runner_source.class());
    assert_eq!(
        Some(CommitState::Indeterminate),
        runner_source.commit_state()
    );
    assert!(format!("{runner_source}").contains("MaintenanceChannelClosed"));

    for waiter in waiters {
        waiter.join().expect("progress waiter should not panic");
    }
    for _ in &keyspaces {
        let error = result_receiver
            .recv()
            .expect("every exact progress observer should resolve")
            .expect_err("the retained rearm terminal should win atomically");
        let source = retained_source(&error);
        assert!(std::ptr::eq(runner_source, source));
    }

    let health_error = reopened
        .health()
        .expect_err("database should retain terminal");
    let health_source = retained_source(&health_error);
    assert!(std::ptr::eq(runner_source, health_source));

    let snapshot = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("failed rearm should retain the plan");
    assert_eq!(1, snapshot.completed_prefix);
    assert_eq!(2, snapshot.remaining_application_items);
    assert!(snapshot.owner_queued);
    assert!(!snapshot.owner_active);

    let completed = keyspaces
        .iter()
        .filter(|keyspace| {
            let progress =
                fjall::test_faults::flush_progress(keyspace).expect("registered keyspace");
            progress.completed == progress.requested
        })
        .count();
    assert_eq!(1, completed);
    drop(wake_fault);
    Ok(())
}
