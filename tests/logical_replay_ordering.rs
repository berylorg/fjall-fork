// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{test_faults, Config, Database, Keyspace};
use std::{path::Path, sync::mpsc, time::Duration};
use test_log::test;

fn create(path: &Path) -> fjall::Result<Database> {
    test_faults::create_without_maintenance_workers(Config::new(support::storage_policy(), path)?)
}

fn recover(path: &Path) -> fjall::Result<Database> {
    test_faults::recover_without_maintenance_workers(Config::new(support::storage_policy(), path)?)
}

fn fixture() -> fjall::Result<(tempfile::TempDir, Database, Keyspace)> {
    let folder = tempfile::tempdir()?;
    let db = create(folder.path())?;
    let tree = db.create_keyspace("items")?;
    Ok((folder, db, tree))
}

fn assert_charge(charge: test_faults::MemtableChargeProbe, payload_bytes: u64, record_slots: u64) {
    assert_eq!(payload_bytes, charge.payload_bytes());
    assert_eq!(record_slots, charge.record_slots());
}

fn receive_result(
    receiver: &mpsc::Receiver<fjall::Result<()>>,
    operation: &str,
) -> fjall::Result<()> {
    receiver
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| panic!("timed out waiting for {operation}"))
}

#[test]
fn recovered_replay_applies_later_clear_after_earlier_write() -> fjall::Result<()> {
    let (folder, db, tree) = fixture()?;
    tree.insert("replayed", "value")?;
    assert_charge(test_faults::logical_memtable_charge(&db), 13, 1);
    tree.clear()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    drop(tree);
    drop(db);

    let recovered = recover(folder.path())?;
    let _tree = recovered.open_keyspace("items")?;
    assert_charge(test_faults::logical_memtable_charge(&recovered), 0, 0);
    recovered.health()
}

#[test]
fn write_that_owns_journal_boundary_precedes_concurrent_clear() -> fjall::Result<()> {
    let (_folder, db, tree) = fixture()?;
    let pause = test_faults::arm_journal_mutation_pause();
    let (write_tx, write_rx) = mpsc::channel();
    let writer_tree = tree.clone();
    let writer = std::thread::spawn(move || {
        let _ = write_tx.send(writer_tree.insert("ordered", "value"));
    });
    assert!(pause.wait_until_reached());

    let (clear_tx, clear_rx) = mpsc::channel();
    let clearer_tree = tree.clone();
    let clearer = std::thread::spawn(move || {
        let _ = clear_tx.send(clearer_tree.clear());
    });
    pause.release();

    receive_result(&write_rx, "write")?;
    receive_result(&clear_rx, "clear")?;
    writer.join().expect("writer should not panic");
    clearer.join().expect("clearer should not panic");
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    db.health()
}

#[test]
fn clear_that_owns_journal_boundary_precedes_concurrent_write() -> fjall::Result<()> {
    let (_folder, db, tree) = fixture()?;
    tree.insert("before", "old")?;
    let pause = test_faults::arm_journal_mutation_pause();
    let (clear_tx, clear_rx) = mpsc::channel();
    let clearer_tree = tree.clone();
    let clearer = std::thread::spawn(move || {
        let _ = clear_tx.send(clearer_tree.clear());
    });
    assert!(pause.wait_until_reached());

    let (write_tx, write_rx) = mpsc::channel();
    let writer_tree = tree.clone();
    let writer = std::thread::spawn(move || {
        let _ = write_tx.send(writer_tree.insert("ordered", "value"));
    });
    pause.release();

    receive_result(&clear_rx, "clear")?;
    receive_result(&write_rx, "write")?;
    clearer.join().expect("clearer should not panic");
    writer.join().expect("writer should not panic");
    assert_charge(test_faults::logical_memtable_charge(&db), 12, 1);
    db.health()
}
