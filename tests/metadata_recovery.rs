// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{Config, Database, StoragePolicy};
use std::{path::Path, sync::mpsc::TryRecvError};
use test_log::test;

fn policy(max_merge_sources: u32) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        merge_sources: max_merge_sources,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn config(path: &Path, max_merge_sources: u32) -> fjall::Result<Config> {
    Config::new(policy(max_merge_sources), path)
}

fn create_without_workers(path: &Path, max_merge_sources: u32) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path, max_merge_sources)?)
}

fn recover_without_workers(path: &Path, max_merge_sources: u32) -> fjall::Result<Database> {
    fjall::test_faults::recover_without_maintenance_workers(config(path, max_merge_sources)?)
}

#[test]
fn reopen_with_one_persisted_run_does_not_invent_work() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), 3)?;
        db.create_keyspace("one")?;
        let topology = fjall::test_faults::metadata_topology(&db)?;
        assert_eq!(1, topology.persisted_runs);
        assert!(!topology.has_compaction_debt);
    }

    let reopened = recover_without_workers(folder.path(), 3)?;
    let progress = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(0, progress.requested);
    assert_eq!(0, progress.completed);
    assert!(!progress.queued);
    let plan = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("recovery should install one empty plan");
    assert_eq!(0, plan.total_items);
    assert_eq!(0, plan.completed_prefix);
    assert_eq!(0, plan.remaining_metadata_items);
    assert_eq!(0, plan.remaining_application_items);
    assert!(!plan.owner_queued);
    assert!(!plan.owner_active);
    assert!(!plan.initial_wake_published);
    assert_eq!(0, fjall::test_faults::maintenance_queue_len(&reopened));
    assert_eq!(0, fjall::test_faults::maintenance_wake_queue_len(&reopened));
    let keyspace = reopened.open_keyspace("one")?;
    let flush = fjall::test_faults::flush_progress(&keyspace).expect("keyspace remains registered");
    assert_eq!(0, flush.requested);
    assert_eq!(0, flush.completed);
    assert!(!flush.queued);
    assert!(!fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert_eq!(0, fjall::test_faults::maintenance_queue_len(&reopened));
    assert_eq!(0, fjall::test_faults::maintenance_wake_queue_len(&reopened));
    assert_eq!(
        1,
        fjall::test_faults::metadata_topology(&reopened)?.persisted_runs
    );
    Ok(())
}

#[test]
fn reopen_rearms_multiple_persisted_runs_as_one_generation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), 8)?;
        db.create_keyspace("one")?;
        db.create_keyspace("two")?;
        assert_eq!(
            2,
            fjall::test_faults::metadata_topology(&db)?.persisted_runs
        );
    }

    let reopened = recover_without_workers(folder.path(), 8)?;
    let progress = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(1, progress.requested);
    assert_eq!(0, progress.completed);
    assert!(progress.queued);
    assert_eq!(0, fjall::test_faults::maintenance_queue_len(&reopened));

    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert!(fjall::test_faults::run_next_maintenance(&reopened)?);
    fjall::test_faults::wait_for_metadata_generation(&reopened, 1)?;
    let topology = fjall::test_faults::metadata_topology(&reopened)?;
    assert_eq!(1, topology.persisted_runs);
    assert!(!topology.has_compaction_debt);
    Ok(())
}

#[test]
fn recovered_metadata_debt_rearms_the_same_plan_item() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), 8)?;
        db.create_keyspace("one")?;
        db.create_keyspace("two")?;
    }

    let reopened = recover_without_workers(folder.path(), 8)?;
    let initial = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("recovery should install one metadata-only plan");
    assert_eq!(1, initial.total_items);
    assert_eq!(1, initial.remaining_metadata_items);
    assert_eq!(0, initial.remaining_application_items);
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert!(fjall::test_faults::consume_maintenance_wake(&reopened)?);

    let pause = fjall::test_faults::arm_metadata_after_compaction_pause();
    let runner_database = reopened.clone();
    let runner =
        std::thread::spawn(move || fjall::test_faults::run_next_maintenance(&runner_database));
    assert!(pause.wait_until_reached());

    reopened.create_keyspace("three")?;
    let active = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(2, active.requested);
    assert_eq!(0, active.completed);
    assert!(active.active);
    assert!(fjall::test_faults::metadata_topology(&reopened)?.has_compaction_debt);

    pause.release();
    assert!(runner.join().expect("metadata runner should not panic")?);
    let rearmed = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("metadata debt should retain the current recovered item");
    assert_eq!(0, rearmed.completed_prefix);
    assert_eq!(1, rearmed.remaining_metadata_items);
    assert!(rearmed.owner_queued);
    assert!(!rearmed.owner_active);
    let progress = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(2, progress.requested);
    assert_eq!(0, progress.completed);
    assert!(progress.queued);
    assert!(!progress.active);
    assert_eq!(1, fjall::test_faults::maintenance_wake_queue_len(&reopened));

    assert!(fjall::test_faults::consume_maintenance_wake(&reopened)?);
    assert!(fjall::test_faults::run_next_maintenance(&reopened)?);
    let complete = fjall::test_faults::recovered_maintenance_snapshot(&reopened)
        .expect("the completed recovered plan should remain inspectable");
    assert_eq!(1, complete.completed_prefix);
    assert_eq!(0, complete.remaining_metadata_items);
    let progress = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(2, progress.completed);
    assert!(!progress.queued);
    assert!(!progress.active);
    assert_eq!(0, fjall::test_faults::maintenance_wake_queue_len(&reopened));
    Ok(())
}

#[test]
fn exact_three_source_recovery_rearm_unblocks_next_catalog_candidate() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), 3)?;
        db.create_keyspace("one")?;
        db.create_keyspace("two")?;
    }

    let reopened = recover_without_workers(folder.path(), 3)?;
    let recovery = fjall::test_faults::metadata_progress(&reopened);
    assert_eq!(1, recovery.requested);
    assert!(recovery.queued);
    let creator_db = reopened.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = sender.send(creator_db.create_keyspace("three"));
    });

    assert!(fjall::test_faults::wait_for_metadata_waiters(&reopened, 1));
    assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert!(fjall::test_faults::run_next_maintenance(&reopened)?);
    let _third = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("recovery metadata progress should unblock catalog publication")?;
    assert_eq!(4, fjall::test_faults::next_keyspace_identity(&reopened));
    creator.join().expect("creator should not panic");
    Ok(())
}

#[test]
fn recovery_plan_build_does_not_publish_initial_wake() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), 8)?;
        db.create_keyspace("one")?;
        db.create_keyspace("two")?;
    }

    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    let reopened = recover_without_workers(folder.path(), 8)?;
    drop(wake_fault);

    assert!(reopened.keyspace_exists("one")?);
    assert!(reopened.keyspace_exists("two")?);
    assert_eq!(3, fjall::test_faults::next_keyspace_identity(&reopened));
    assert!(!fjall::test_faults::run_next_maintenance(&reopened)?);
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &reopened
    )?);
    assert!(fjall::test_faults::run_next_maintenance(&reopened)?);
    Ok(())
}
