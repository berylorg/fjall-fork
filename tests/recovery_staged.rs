// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, StoragePolicy, StorageResource};
use std::{
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
};
use support::raw_journal::{batch, snapshot_tree, write_journal, RawRecord};
use test_log::test;

fn strict_policy() -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        merge_sources: 3,
        application_keyspaces: 64,
        journal_files: 64,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn config(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Config> {
    Config::new(storage_policy, path)
}

fn create_without_workers(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path, storage_policy)?)
}

fn recover_without_workers(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    fjall::test_faults::recover_without_maintenance_workers(config(path, storage_policy)?)
}

fn assert_recovery_class(error: &Error, expected: ErrorClass) {
    assert_eq!(expected, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
}

#[test]
fn database_wide_denial_is_mutation_free_then_permissive_recovery_finishes() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();

    {
        let db = create_without_workers(path, support::storage_policy())?;
        let keyspace = db.create_keyspace("default")?;
        for value in ["first", "second", "third"] {
            keyspace.insert("a", value)?;
            fjall::test_faults::seal_and_flush_keyspace(&keyspace)?;
        }
        assert_eq!(3, fjall::test_faults::keyspace_table_count(&keyspace));
    }

    create_empty_journal(path.join("1.jnl"))?;
    {
        let db = recover_without_workers(path, support::storage_policy())?;
        let keyspace = db.open_keyspace("default")?;
        keyspace.insert("b", "second")?;
    }

    create_empty_journal(path.join("2.jnl"))?;
    let mut sealed_with_tail = OpenOptions::new().append(true).open(path.join("1.jnl"))?;
    sealed_with_tail.write_all(b"incomplete journal tail")?;
    sealed_with_tail.sync_all()?;
    drop(sealed_with_tail);

    let orphan = path.join("keyspaces").join("999");
    std::fs::create_dir(&orphan)?;
    std::fs::write(orphan.join("unpublished"), b"must survive denied recovery")?;
    let before = snapshot_tree(path)?;

    let error = match recover_without_workers(path, strict_policy()) {
        Ok(_) => panic!("strict recovery unexpectedly succeeded"),
        Err(error) => error,
    };
    assert_recovery_class(
        &error,
        ErrorClass::PolicyDenied {
            resource: StorageResource::MergeSources,
            requested: 4,
            limit: 3,
        },
    );
    assert_eq!(before, snapshot_tree(path)?);

    let db = recover_without_workers(path, support::storage_policy())?;
    let keyspace = db.open_keyspace("default")?;
    assert_eq!(3, fjall::test_faults::keyspace_table_count(&keyspace));
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(7, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    assert!(!orphan.try_exists()?);
    Ok(())
}

#[test]
fn clear_last_sealed_replay_evicts_superseded_journals() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();
    {
        let db = create_without_workers(path, support::storage_policy())?;
        let keyspace = db.create_keyspace("default")?;
        keyspace.insert("obsolete", "value")?;
    }

    create_empty_journal(path.join("1.jnl"))?;
    {
        let db = recover_without_workers(path, support::storage_policy())?;
        let keyspace = db.open_keyspace("default")?;
        keyspace.clear()?;
    }

    create_empty_journal(path.join("2.jnl"))?;
    let db = recover_without_workers(path, support::storage_policy())?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(0, charge.payload_bytes());
    assert_eq!(0, charge.record_slots());
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert!(!path.join("0.jnl").try_exists()?);
    assert!(!path.join("1.jnl").try_exists()?);
    assert!(path.join("2.jnl").try_exists()?);
    Ok(())
}

#[test]
fn oversized_version_marker_is_rejected_without_reading_its_body() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let _db = create_without_workers(folder.path(), support::storage_policy())?;
    }

    let marker_path = folder.path().join("version");
    let mut marker = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(marker_path)?;
    marker.write_all(b"FJL\x03")?;
    marker.set_len(64 * 1_024 * 1_024)?;
    marker.sync_all()?;
    drop(marker);

    let error = match recover_without_workers(folder.path(), support::storage_policy()) {
        Ok(_) => panic!("oversized marker unexpectedly opened"),
        Err(error) => error,
    };
    assert_recovery_class(&error, ErrorClass::Corruption);
    assert!(error.to_string().contains("InvalidVersion(None)"));
    Ok(())
}

#[test]
fn metadata_keyspace_journal_target_is_unrecoverable() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), support::storage_policy())?;
        let _keyspace = db.create_keyspace("default")?;
    }
    write_journal(
        folder.path().join("0.jnl"),
        &batch(77, &[RawRecord::value(0, b"key", b"value")]),
    )?;

    let error = match recover_without_workers(folder.path(), support::storage_policy()) {
        Ok(_) => panic!("metadata journal target unexpectedly opened"),
        Err(error) => error,
    };
    assert_recovery_class(&error, ErrorClass::Other);
    assert!(error.to_string().contains("Unrecoverable"));
    Ok(())
}

fn create_empty_journal(path: PathBuf) -> std::io::Result<()> {
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.sync_all()
}
