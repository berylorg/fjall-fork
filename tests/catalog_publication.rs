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

fn recover_without_workers(path: &Path) -> fjall::Result<Database> {
    fjall::test_faults::recover_without_maintenance_workers(config(path)?)
}

fn keyspace_path(path: &Path, id: u64) -> std::path::PathBuf {
    path.join("keyspaces").join(id.to_string())
}

fn expect_keyspace_error(result: fjall::Result<fjall::Keyspace>, context: &str) -> Error {
    match result {
        Ok(_) => panic!("{context}"),
        Err(error) => error,
    }
}

fn fjall_source(error: &Error) -> &Error {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("compound Fjall error should retain its Fjall source")
}

fn assert_catalog_maintenance(error: &Error) {
    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    assert_eq!(Some(CommitState::Committed), error.commit_state());
    let diagnostics = format!("{error}");
    assert!(diagnostics.contains("CatalogMaintenanceAfterCommit"));
    assert!(diagnostics.contains("MaintenanceChannelClosed"));
    assert!(diagnostics.contains("publication: None"));
}

fn assert_retained_catalog_error(later: &Error, immediate: &Error) {
    assert_eq!(ErrorClass::MaintenanceTerminal, later.class());
    assert_eq!(Some(CommitState::Committed), later.commit_state());
    let retained = fjall_source(later);
    assert_eq!(ErrorClass::MaintenanceTerminal, retained.class());
    assert_eq!(Some(CommitState::Committed), retained.commit_state());
    assert!(std::ptr::eq(
        fjall_source(immediate),
        fjall_source(retained)
    ));
}

#[test]
fn ordinary_catalog_creation_recovers_coherently() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();

    {
        let db = create_without_workers(path)?;
        let keyspace = db.create_keyspace("items")?;
        assert_eq!(1, fjall::test_faults::metadata_progress(&db).requested);
        support::settle_metadata_maintenance(&db)?;
        keyspace.insert("key", "value")?;
        assert!(db.keyspace_exists("items")?);
        assert_eq!(2, fjall::test_faults::next_keyspace_identity(&db));
        assert!(keyspace_path(path, 1).try_exists()?);
    }

    let db = recover_without_workers(path)?;
    let _keyspace = db.open_keyspace("items")?;
    assert!(db.keyspace_exists("items")?);
    assert_eq!(2, fjall::test_faults::next_keyspace_identity(&db));
    Ok(())
}

#[test]
fn durable_create_with_failed_wake_retains_exact_committed_compound() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();
    let db = create_without_workers(path)?;
    let scheduling_pause = fjall::test_faults::arm_metadata_scheduling_pause();
    let creator_db = db.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = sender.send(creator_db.create_keyspace("items"));
    });
    assert!(scheduling_pause.wait_until_reached());
    assert!(keyspace_path(path, 1).try_exists()?);

    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    scheduling_pause.release();
    let error = match receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("catalog creator should resolve after scheduling classification")
    {
        Ok(_) => panic!("durable catalog publication should report failed scheduling"),
        Err(error) => error,
    };
    creator.join().expect("catalog creator should not panic");
    assert_catalog_maintenance(&error);
    assert!(db.keyspace_exists("items")?);
    assert_eq!(1, fjall::test_faults::metadata_progress(&db).requested);

    let later = expect_keyspace_error(
        db.create_keyspace("blocked"),
        "retained scheduling terminal should reject later catalog mutation",
    );
    assert_retained_catalog_error(&later, &error);
    drop(wake_fault);
    Ok(())
}
