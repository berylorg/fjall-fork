// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{test_faults, Config, Database, Keyspace};
use test_log::test;

fn fixture() -> fjall::Result<(tempfile::TempDir, Database, Keyspace)> {
    let folder = tempfile::tempdir()?;
    let config = Config::new(support::storage_policy(), folder.path())?;
    let db = test_faults::create_without_maintenance_workers(config)?;
    let tree = db.create_keyspace("items")?;
    Ok((folder, db, tree))
}

fn assert_charge(charge: test_faults::MemtableChargeProbe, payload_bytes: u64, record_slots: u64) {
    assert_eq!(payload_bytes, charge.payload_bytes());
    assert_eq!(record_slots, charge.record_slots());
}

#[test]
fn successful_flush_retires_exact_logical_charge() -> fjall::Result<()> {
    let (_folder, db, tree) = fixture()?;
    tree.insert("seed", "value")?;
    assert_charge(test_faults::logical_memtable_charge(&db), 9, 1);

    test_faults::seal_and_flush_keyspace(&tree)?;

    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    assert_eq!(0, test_faults::sealed_memtable_count(&tree));
    assert_eq!(1, test_faults::keyspace_table_count(&tree));
    db.health()
}

#[test]
fn successful_clear_retires_all_latest_installed_charge() -> fjall::Result<()> {
    let (_folder, db, tree) = fixture()?;
    tree.insert("first", "old")?;
    tree.insert("second", "new")?;
    assert_charge(test_faults::logical_memtable_charge(&db), 17, 2);

    tree.clear()?;

    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    db.health()
}

#[test]
fn flush_then_new_write_tracks_only_the_new_logical_charge() -> fjall::Result<()> {
    let (_folder, db, tree) = fixture()?;
    tree.insert("retired", "value")?;
    test_faults::seal_and_flush_keyspace(&tree)?;
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);

    tree.insert("live", "next")?;

    assert_charge(test_faults::logical_memtable_charge(&db), 8, 1);
    assert_eq!(1, test_faults::keyspace_table_count(&tree));
    db.health()
}
