// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass};
use std::{error::Error as _, path::Path, thread};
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

fn expect_error(result: fjall::Result<Database>, message: &str) -> Error {
    match result {
        Ok(database) => {
            drop(database);
            panic!("{message}");
        }
        Err(error) => error,
    }
}

fn assert_error(error: &Error, class: ErrorClass, commit_state: CommitState) {
    assert_eq!(class, error.class());
    assert_eq!(Some(commit_state), error.commit_state());
}

fn assert_io(error: &Error, commit_state: CommitState) {
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(Some(commit_state), error.commit_state());
}

fn assert_cleanup(error: &Error, commit_state: CommitState) {
    assert_error(error, ErrorClass::Integrity, commit_state);
    let primary = error
        .source()
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("cleanup diagnostics should retain the primary Fjall error");
    assert!(matches!(primary.class(), ErrorClass::Io(_)));
    let diagnostic = error.to_string();
    assert!(diagnostic.contains("CleanupFailed"));
    assert!(diagnostic.contains("kind: Other"));
}

fn assert_no_owned_inventory(root: &Path) -> fjall::Result<()> {
    for entry in ["version", "version.pending", "lock", "0.jnl", "keyspaces"] {
        assert!(
            !root.join(entry).try_exists()?,
            "fresh abort retained owned entry {entry}"
        );
    }
    Ok(())
}

#[test]
fn every_marker_stage_failure_cleans_and_retries() -> fjall::Result<()> {
    use fjall::test_faults::FreshCreationFault::{
        DatabaseDirectorySync, MarkerCreation, MarkerFileSync, MarkerPublication, MarkerWrite,
    };

    for fault in [
        MarkerCreation,
        MarkerWrite,
        MarkerFileSync,
        MarkerPublication,
        DatabaseDirectorySync,
    ] {
        let folder = tempfile::tempdir()?;
        let root = folder.path().join("database");
        let guard = fjall::test_faults::fail_fresh_creation_at(fault, 1);
        let error = expect_error(create(&root), "selected marker stage should fail");
        assert_io(&error, CommitState::NotCommitted);
        assert_eq!(0, fjall::test_faults::active_worker_count());
        assert!(!root.try_exists()?);
        drop(guard);

        let database = create(&root)?;
        assert!(root.join("version").try_exists()?);
        drop(database);
        assert_eq!(0, fjall::test_faults::active_worker_count());
    }
    Ok(())
}

#[test]
fn prerequisite_barrier_failures_remove_missing_root_chain() -> fjall::Result<()> {
    use fjall::test_faults::FreshCreationFault::{
        JournalCreation, KeyspacesCreation, KeyspacesDirectorySync, LockCreation,
        LockDirectorySync, LockFileSync, MetadataTreeCreation, RootDirectoryCreation,
        RootParentDirectorySync,
    };

    for (fault, occurrence) in [
        (RootDirectoryCreation, 2),
        (RootParentDirectorySync, 2),
        (LockCreation, 1),
        (LockFileSync, 1),
        (LockDirectorySync, 1),
        (KeyspacesCreation, 1),
        (KeyspacesDirectorySync, 1),
        (JournalCreation, 1),
        (MetadataTreeCreation, 1),
        (KeyspacesDirectorySync, 2),
    ] {
        let folder = tempfile::tempdir()?;
        let parent = folder.path().join("first");
        let root = parent.join("database");
        let guard = fjall::test_faults::fail_fresh_creation_at(fault, occurrence);
        let error = expect_error(create(&root), "selected prerequisite should fail");
        assert_io(&error, CommitState::NotCommitted);
        assert!(!root.try_exists()?);
        assert!(!parent.try_exists()?);
        drop(guard);
    }
    Ok(())
}

#[test]
fn initial_journal_directory_failure_is_owned_and_cleaned() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    std::fs::write(folder.path().join(".DS_Store"), b"preserve")?;
    let guard = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::JournalDirectorySync,
        1,
    );

    let error = expect_error(
        create(folder.path()),
        "initial journal directory synchronization should fail",
    );
    assert_io(&error, CommitState::NotCommitted);
    assert_no_owned_inventory(folder.path())?;
    assert_eq!(
        b"preserve",
        std::fs::read(folder.path().join(".DS_Store"))?.as_slice()
    );
    drop(guard);

    drop(create(folder.path())?);
    Ok(())
}

#[test]
fn initial_journal_file_failure_is_owned_and_cleaned() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let initialization_fault = fjall::test_faults::fail_next_journal_file_initialization();

    let error = expect_error(
        create(folder.path()),
        "initial journal file synchronization should fail",
    );
    assert_io(&error, CommitState::NotCommitted);
    assert_no_owned_inventory(folder.path())?;
    drop(initialization_fault);

    drop(create(folder.path())?);
    Ok(())
}

#[test]
fn initial_journal_cleanup_failure_retains_compound_provenance() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let directory_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::JournalDirectorySync,
        1,
    );
    let removal_fault = fjall::test_faults::fail_next_journal_file_removal();

    let error = expect_error(
        create(folder.path()),
        "journal synchronization and local cleanup should fail",
    );
    assert_cleanup(&error, CommitState::NotCommitted);
    assert_no_owned_inventory(folder.path())?;
    drop(removal_fault);
    drop(directory_fault);

    drop(create(folder.path())?);
    Ok(())
}

#[test]
fn rolled_back_metadata_tree_is_not_a_committed_database() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let guard =
        lsm_tree::test_faults::arm_once(lsm_tree::test_faults::Fault::ManifestPostCommit, 1);

    let error = expect_error(
        create(folder.path()),
        "metadata durability follow-up should fail",
    );
    assert_error(&error, ErrorClass::Durability, CommitState::NotCommitted);
    assert_no_owned_inventory(folder.path())?;
    drop(guard);

    drop(create(folder.path())?);
    Ok(())
}

#[test]
fn candidate_abort_preserves_preexisting_platform_metadata() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    std::fs::write(folder.path().join("._finder"), b"preserve")?;
    let marker_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::MarkerWrite,
        1,
    );

    let error = expect_error(create(folder.path()), "marker write should fail");
    assert_io(&error, CommitState::NotCommitted);
    assert_no_owned_inventory(folder.path())?;
    assert_eq!(
        b"preserve",
        std::fs::read(folder.path().join("._finder"))?.as_slice()
    );
    assert_eq!(0, fjall::test_faults::active_worker_count());
    drop(marker_fault);
    Ok(())
}

#[test]
fn every_cleanup_stage_retains_compound_provenance_for_an_absent_root() -> fjall::Result<()> {
    use fjall::test_faults::FreshCreationFault::{
        CleanupDirectorySync, CreatedDirectoryRemoval, CreatedParentDirectorySync, JournalRemoval,
        KeyspacesRemoval, LockRemoval, MarkerRemoval, MarkerRetirementDirectorySync,
    };

    for (fault, occurrence) in [
        (MarkerRemoval, 1),
        (MarkerRetirementDirectorySync, 1),
        (KeyspacesRemoval, 1),
        (JournalRemoval, 1),
        (CleanupDirectorySync, 1),
        (LockRemoval, 1),
        (CleanupDirectorySync, 2),
        (CreatedDirectoryRemoval, 1),
        (CreatedParentDirectorySync, 1),
    ] {
        let folder = tempfile::tempdir()?;
        let parent = folder.path().join("first");
        let root = parent.join("database");
        let marker_fault = fjall::test_faults::fail_fresh_creation_at(
            fjall::test_faults::FreshCreationFault::MarkerWrite,
            1,
        );
        let cleanup_fault = fjall::test_faults::fail_fresh_creation_at(fault, occurrence);

        let error = expect_error(create(&root), "selected cleanup stage should fail");
        assert_cleanup(&error, CommitState::NotCommitted);
        assert!(!root.join("version").try_exists()?);
        assert_eq!(0, fjall::test_faults::active_worker_count());

        drop(cleanup_fault);
        drop(marker_fault);
    }
    Ok(())
}

#[test]
fn marker_retirement_barrier_precedes_component_cleanup() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let directory_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::DatabaseDirectorySync,
        1,
    );
    let cleanup_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::MarkerRetirementDirectorySync,
        1,
    );

    let error = expect_error(
        create(folder.path()),
        "final commit and marker retirement barriers should fail",
    );
    assert_cleanup(&error, CommitState::Indeterminate);
    assert!(!folder.path().join("version").try_exists()?);
    assert!(folder.path().join("lock").try_exists()?);
    assert!(folder.path().join("0.jnl").try_exists()?);
    assert!(folder.path().join("keyspaces").join("0").try_exists()?);

    let reopen = expect_error(
        recover(folder.path()),
        "versionless retained components must not route through recovery",
    );
    assert_error(&reopen, ErrorClass::Other, CommitState::NotCommitted);
    assert!(reopen.to_string().contains("Unrecoverable"));
    drop(cleanup_fault);
    drop(directory_fault);
    Ok(())
}

#[test]
fn abort_holds_the_database_lock_until_published_marker_cleanup() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().to_path_buf();
    let directory_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::DatabaseDirectorySync,
        1,
    );
    let cleanup_pause = fjall::test_faults::arm_fresh_before_cleanup_pause();
    let opener = thread::spawn({
        let root = root.clone();
        move || create(&root)
    });

    assert!(
        cleanup_pause.wait_until_reached(),
        "failed fresh creation did not reach cleanup"
    );
    assert!(root.join("version").try_exists()?);
    assert_eq!(0, fjall::test_faults::active_worker_count());

    let concurrent = expect_error(
        recover(&root),
        "recovery must not acquire a candidate while its abort is cleaning the marker",
    );
    assert_error(&concurrent, ErrorClass::Other, CommitState::NotCommitted);
    assert!(concurrent.to_string().contains("Locked"));

    cleanup_pause.release();
    let primary = expect_error(
        opener.join().expect("fresh opener should not panic"),
        "the final root barrier should fail",
    );
    assert_io(&primary, CommitState::NotCommitted);
    assert_no_owned_inventory(&root)?;
    drop(cleanup_pause);
    drop(directory_fault);

    drop(create(&root)?);
    Ok(())
}

#[test]
fn precommit_runtime_is_versionless_and_not_recoverable() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().to_path_buf();
    let pause = fjall::test_faults::arm_fresh_before_commit_pause();
    let opener = thread::spawn({
        let root = root.clone();
        move || create(&root)
    });

    assert!(
        pause.wait_until_reached(),
        "fresh creation did not reach the commit boundary"
    );
    assert!(fjall::test_faults::active_worker_count() > 0);
    assert!(root.join("lock").try_exists()?);
    assert!(root.join("0.jnl").try_exists()?);
    assert!(root.join("keyspaces").join("0").try_exists()?);
    assert!(!root.join("version").try_exists()?);
    assert!(!root.join("version.pending").try_exists()?);

    let error = expect_error(
        recover(&root),
        "versionless candidate inventory must not route to recovery",
    );
    assert_error(&error, ErrorClass::Other, CommitState::NotCommitted);
    assert!(error.to_string().contains("Unrecoverable"));

    pause.release();
    let database = opener.join().expect("fresh opener should not panic")?;
    assert!(root.join("version").try_exists()?);
    drop(database);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}

#[test]
fn cleanup_failure_preserves_both_causes_and_uncommitted_classification() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    std::fs::write(folder.path().join(".DS_Store"), b"preserve")?;
    let marker_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::MarkerWrite,
        1,
    );
    let cleanup_fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::Cleanup,
        1,
    );

    let error = expect_error(
        create(folder.path()),
        "primary and cleanup should both fail",
    );
    assert_cleanup(&error, CommitState::NotCommitted);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    assert!(!folder.path().join("version").try_exists()?);
    assert!(folder.path().join("version.pending").try_exists()?);
    assert!(folder.path().join("keyspaces").join("0").try_exists()?);
    assert_eq!(
        b"preserve",
        std::fs::read(folder.path().join(".DS_Store"))?.as_slice()
    );

    let reopen = expect_error(
        recover(folder.path()),
        "surviving versionless candidate must remain uncommitted",
    );
    assert_error(&reopen, ErrorClass::Other, CommitState::NotCommitted);
    assert!(reopen.to_string().contains("Unrecoverable"));
    drop(cleanup_fault);
    drop(marker_fault);
    Ok(())
}
