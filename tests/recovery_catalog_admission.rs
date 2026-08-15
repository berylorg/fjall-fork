// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, ErrorClass, StoragePolicy, StorageResource};
use std::path::Path;
use support::raw_journal::snapshot_tree;
use test_log::test;

const EXACT_LIMIT: u64 = 3;
const PERMISSIVE_LIMIT: u64 = EXACT_LIMIT + 1;

fn policy(max_application_keyspaces: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        application_keyspaces: max_application_keyspaces,
        journal_files: 64,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn config(path: &Path, max_application_keyspaces: u64) -> fjall::Result<Config> {
    Config::new(policy(max_application_keyspaces), path)
}

fn create_without_workers(path: &Path, max_application_keyspaces: u64) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path, max_application_keyspaces)?)
}

fn recover_without_workers(path: &Path, max_application_keyspaces: u64) -> fjall::Result<Database> {
    fjall::test_faults::recover_without_maintenance_workers(config(
        path,
        max_application_keyspaces,
    )?)
}

#[test]
fn empty_catalog_recovers_under_a_zero_keyspace_limit() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let db = create_without_workers(folder.path(), 0)?;
        assert_eq!(1, fjall::test_faults::next_keyspace_identity(&db));
    }

    let db = recover_without_workers(folder.path(), 0)?;
    assert_eq!(1, fjall::test_faults::next_keyspace_identity(&db));
    Ok(())
}

#[test]
fn exact_application_keyspace_limit_recovers_the_complete_catalog() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let names = ["alpha", "beta", "gamma"];
    {
        let db = create_without_workers(folder.path(), EXACT_LIMIT)?;
        for name in names {
            let keyspace = db.create_keyspace(name)?;
            keyspace.insert("key", name)?;
        }
        assert_eq!(4, fjall::test_faults::next_keyspace_identity(&db));
    }

    let db = recover_without_workers(folder.path(), EXACT_LIMIT)?;
    assert_eq!(4, fjall::test_faults::next_keyspace_identity(&db));
    for name in names {
        let _keyspace = db.open_keyspace(name)?;
        assert!(db.keyspace_exists(name)?);
    }
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(23, charge.payload_bytes());
    assert_eq!(3, charge.record_slots());
    Ok(())
}

#[test]
fn next_keyspace_identity_overflow_is_unrecoverable_and_mutation_free() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let _db = create_without_workers(folder.path(), 0)?;
    }
    std::fs::create_dir(folder.path().join("keyspaces").join(u64::MAX.to_string()))?;
    let before = snapshot_tree(folder.path())?;

    let error = match recover_without_workers(folder.path(), 0) {
        Ok(_) => panic!("keyspace identity overflow unexpectedly recovered"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(before, snapshot_tree(folder.path())?);
    Ok(())
}

#[test]
fn one_over_recovered_catalog_is_typed_mutation_free_and_reopenable() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let names = ["alpha", "beta", "gamma", "delta"];
    {
        let db = create_without_workers(folder.path(), PERMISSIVE_LIMIT)?;
        for name in names {
            let keyspace = db.create_keyspace(name)?;
            keyspace.insert("key", name)?;
        }
    }
    let before = snapshot_tree(folder.path())?;

    let error = match recover_without_workers(folder.path(), EXACT_LIMIT) {
        Ok(_) => panic!("one-over recovered catalog unexpectedly opened"),
        Err(error) => error,
    };
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource: StorageResource::ApplicationKeyspaces,
            requested: PERMISSIVE_LIMIT,
            limit: EXACT_LIMIT,
        },
        error.class(),
    );
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(before, snapshot_tree(folder.path())?);

    let db = recover_without_workers(folder.path(), PERMISSIVE_LIMIT)?;
    assert_eq!(5, fjall::test_faults::next_keyspace_identity(&db));
    for name in names {
        let _keyspace = db.open_keyspace(name)?;
    }
    let charge = fjall::test_faults::physical_memtable_charge(&db);
    assert_eq!(31, charge.payload_bytes());
    assert_eq!(4, charge.record_slots());
    Ok(())
}
