// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, StoragePolicy, StorageResource};
use std::{
    path::Path,
    sync::mpsc::{self, TryRecvError},
    time::Duration,
};
use test_log::test;

const BLOCK_BYTES: u32 = 256 * 1_024 * 1_024;

fn policy(max_journal_files: u64) -> StoragePolicy {
    policy_with_encoded_block_limit(max_journal_files, BLOCK_BYTES)
}

fn policy_with_encoded_block_limit(
    max_journal_files: u64,
    max_encoded_block_bytes: u32,
) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: max_encoded_block_bytes,
        block_decoded_bytes: BLOCK_BYTES,
        value_encoded_bytes: BLOCK_BYTES,
        value_decoded_bytes: BLOCK_BYTES,
        merge_sources: 64,
        application_keyspaces: 64,
        journal_files: max_journal_files,
        cache_bytes: 4 * 1_024 * 1_024,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn config(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Config> {
    Config::new(storage_policy, path)
}

fn create_without_workers(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path, storage_policy)?)
}

fn create(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::create(config(path, storage_policy)?)
}

fn recover(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::recover(config(path, storage_policy)?)
}

fn expect_error<T>(result: fjall::Result<T>, context: &str) -> Error {
    match result {
        Ok(_) => panic!("{context}"),
        Err(error) => error,
    }
}

fn assert_journal_limit(error: &Error, requested: u64, limit: u64) {
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource: StorageResource::JournalFiles,
            requested,
            limit,
        },
        error.class()
    );
}

fn fjall_source(error: &Error) -> &Error {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("the compound error must retain its Fjall source")
}

#[test]
fn minimum_writable_policy_opens_with_one_active_journal() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("admitted");
    let db = create(&path, policy(2))?;
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert!(path.join("0.jnl").try_exists()?);
    Ok(())
}

#[test]
fn prospective_slot_precedes_candidate_file_creation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path(), policy(2))?;
    let pause = fjall::test_faults::arm_journal_rotation_admission_pause();
    let rotation_db = db.clone();
    let rotation = std::thread::spawn(move || fjall::test_faults::rotate_journal(&rotation_db));

    assert!(pause.wait_until_reached());
    assert!(!folder.path().join("1.jnl").try_exists()?);
    pause.release();

    rotation.join().expect("rotation thread should not panic")?;
    assert_eq!(2, fjall::test_faults::journal_count(&db));
    assert!(folder.path().join("1.jnl").try_exists()?);
    Ok(())
}

#[test]
fn candidate_failures_remove_the_file_and_release_the_slot() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path(), policy(2))?;

    let _initialization_fault = fjall::test_faults::fail_next_journal_file_initialization();
    let initialization_error = expect_error(
        fjall::test_faults::rotate_journal(&db),
        "candidate initialization should fail",
    );
    assert!(matches!(initialization_error.class(), ErrorClass::Io(_)));
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert!(!folder.path().join("1.jnl").try_exists()?);

    let _directory_fault = fjall::test_faults::fail_next_journal_directory_sync();
    let directory_error = expect_error(
        fjall::test_faults::rotate_journal(&db),
        "candidate directory synchronization should fail",
    );
    assert!(matches!(directory_error.class(), ErrorClass::Io(_)));
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert!(!folder.path().join("1.jnl").try_exists()?);
    db.health()?;

    fjall::test_faults::rotate_journal(&db)?;
    assert_eq!(2, fjall::test_faults::journal_count(&db));
    assert!(folder.path().join("1.jnl").try_exists()?);
    Ok(())
}

#[test]
fn failed_candidate_cleanup_retains_the_unresolved_file_slot() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path(), policy(2))?;
    let _directory_fault = fjall::test_faults::fail_next_journal_directory_sync();
    let _cleanup_fault = fjall::test_faults::fail_next_journal_file_removal();

    let error = expect_error(
        fjall::test_faults::rotate_journal(&db),
        "candidate cleanup should fail after directory synchronization fails",
    );
    assert_eq!(ErrorClass::Integrity, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(2, fjall::test_faults::journal_count(&db));
    assert!(folder.path().join("1.jnl").try_exists()?);

    let denial = expect_error(
        fjall::test_faults::rotate_journal(&db),
        "the unresolved candidate must retain its prospective file slot",
    );
    assert_journal_limit(&denial, 3, 2);
    assert!(!folder.path().join("2.jnl").try_exists()?);
    Ok(())
}

#[test]
fn healthy_no_progress_denial_is_transient_and_eviction_releases_one_slot() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path(), policy(2))?;
    let tree = db.create_keyspace("items")?;
    tree.insert("old", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    assert_eq!(2, fjall::test_faults::journal_count(&db));

    let position = fjall::test_faults::active_journal_position(&db)?;
    let error = tree
        .insert("blocked", "value")
        .expect_err("zero workers cannot advance sealed-journal eviction");
    assert_journal_limit(&error, 3, 2);
    assert_eq!(position, fjall::test_faults::active_journal_position(&db)?);
    assert!(!folder.path().join("2.jnl").try_exists()?);
    db.health()?;

    fjall::test_faults::seal_and_flush_keyspace(&tree)?;

    let _removal_fault = fjall::test_faults::fail_next_journal_file_removal();
    let removal_error = fjall::test_faults::maintain_journals(&db)
        .expect_err("failed removal must retain the sealed journal and its slot");
    assert!(matches!(removal_error.class(), ErrorClass::Io(_)));
    assert_eq!(2, fjall::test_faults::journal_count(&db));
    assert!(folder.path().join("0.jnl").try_exists()?);

    assert!(fjall::test_faults::maintain_journals(&db)?);
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert!(!folder.path().join("0.jnl").try_exists()?);
    tree.insert("later", "progress")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(13, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    Ok(())
}

#[test]
fn committed_clear_invalidates_every_prior_sealed_watermark() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path(), policy(3))?;
    let tree = db.create_keyspace("items")?;

    tree.insert("first", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    tree.insert("second", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    assert_eq!(3, fjall::test_faults::journal_count(&db));

    tree.clear()?;
    assert_eq!(3, fjall::test_faults::journal_count(&db));

    // Clear is itself the progress operation: its committed empty tree supersedes every older
    // watermark, so the next mutation can evict both sealed journals even with no workers.
    tree.insert("later", "progress")?;
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert!(!folder.path().join("0.jnl").try_exists()?);
    assert!(!folder.path().join("1.jnl").try_exists()?);
    assert!(folder.path().join("2.jnl").try_exists()?);
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(13, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    db.health()?;
    Ok(())
}

#[test]
fn full_capacity_waits_for_real_eviction_then_allows_the_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(folder.path(), policy(2))?;
    let tree = db.create_keyspace("items")?;
    tree.insert("old", "value")?;
    fjall::test_faults::rotate_journal(&db)?;

    let pause = fjall::test_faults::arm_flush_publication_pause();
    let (result_tx, result_rx) = mpsc::channel();
    let waiting_tree = tree.clone();
    let waiter = std::thread::spawn(move || {
        let _ = result_tx.send(waiting_tree.insert("later", "progress"));
    });

    assert!(pause.wait_until_reached());
    assert!(matches!(result_rx.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(2, fjall::test_faults::journal_count(&db));
    pause.release();

    result_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("waiting mutation should finish after eviction")?;
    waiter.join().expect("waiting mutation should not panic");
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    db.health()?;
    Ok(())
}

#[test]
fn failed_rotation_wake_resolves_journal_backpressure_without_lock_reentry() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(folder.path(), policy(2))?;
    let tree = db.create_keyspace("items")?;
    tree.insert("old", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    assert_eq!(2, fjall::test_faults::journal_count(&db));

    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    let (result_tx, result_rx) = mpsc::channel();
    let waiting_tree = tree.clone();
    let waiter = std::thread::spawn(move || {
        let _ = result_tx.send(waiting_tree.insert("later", "progress"));
    });

    let error = result_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("wake failure should resolve journal backpressure")
        .expect_err("failed maintenance wake should become terminal");
    waiter.join().expect("waiting mutation should not panic");

    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    let source = fjall_source(&error);
    assert_eq!(ErrorClass::MaintenanceTerminal, source.class());
    let health = db
        .health()
        .expect_err("health should retain the wake failure");
    assert_eq!(ErrorClass::MaintenanceTerminal, health.class());
    assert_eq!(Some(CommitState::Indeterminate), health.commit_state());
    let health_source = fjall_source(&health);
    assert!(std::ptr::eq(source, health_source));
    assert_eq!(8, fjall::test_faults::write_buffer_payload_bytes(&db));
    drop(wake_fault);
    Ok(())
}

#[test]
fn concurrent_rotation_attempts_create_only_one_prospectively_admitted_file() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create_without_workers(folder.path(), policy(2))?;
    let (result_tx, result_rx) = mpsc::channel();
    let start = std::sync::Arc::new(std::sync::Barrier::new(3));
    let mut workers = Vec::new();

    for _ in 0..2 {
        let rotation_db = db.clone();
        let result_tx = result_tx.clone();
        let start = start.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            let _ = result_tx.send(fjall::test_faults::rotate_journal(&rotation_db));
        }));
    }
    drop(result_tx);
    start.wait();

    let first = result_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("first rotation should finish");
    let second = result_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("second rotation should finish");
    for worker in workers {
        worker.join().expect("rotation worker should not panic");
    }

    let successes = usize::from(first.is_ok()) + usize::from(second.is_ok());
    assert_eq!(1, successes);
    let denial = match (first, second) {
        (Err(error), Ok(())) | (Ok(()), Err(error)) => error,
        _ => panic!("one rotation should succeed and one should be denied"),
    };
    assert_journal_limit(&denial, 3, 2);
    db.health()?;
    assert_eq!(2, fjall::test_faults::journal_count(&db));
    assert!(folder.path().join("0.jnl").try_exists()?);
    assert!(folder.path().join("1.jnl").try_exists()?);
    assert!(!folder.path().join("2.jnl").try_exists()?);

    drop(db);
    let reopened = recover(folder.path(), policy(2))?;
    reopened.health()?;
    assert_eq!(1, fjall::test_faults::journal_count(&reopened));
    assert!(!folder.path().join("0.jnl").try_exists()?);
    assert!(folder.path().join("1.jnl").try_exists()?);
    Ok(())
}
