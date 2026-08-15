// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{Config, Database, StoragePolicy};
use std::{path::Path, sync::mpsc::TryRecvError};
use test_log::test;

fn policy(max_merge_sources: u32, max_keyspaces: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        merge_sources: max_merge_sources,
        application_keyspaces: max_keyspaces,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn create_without_workers(path: &Path, max_merge_sources: u32) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(Config::new(
        policy(max_merge_sources, 1_024),
        path,
    )?)
}

fn keyspace_path(path: &Path, id: u64) -> std::path::PathBuf {
    path.join("keyspaces").join(id.to_string())
}

#[test]
fn admitted_catalog_permit_precedes_id_and_pending_directory_creation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();
    let db = create_without_workers(path, 3)?;
    let permit_pause = fjall::test_faults::arm_catalog_publication_permit_pause();
    let creator_db = db.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = sender.send(creator_db.create_keyspace("first"));
    });

    assert!(permit_pause.wait_until_reached());
    assert_eq!(1, fjall::test_faults::next_keyspace_identity(&db));
    assert!(!keyspace_path(path, 1).try_exists()?);
    assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
    permit_pause.release();

    let _first = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("creator should resume after permit boundary")?;
    creator.join().expect("creator should not panic");
    assert_eq!(2, fjall::test_faults::next_keyspace_identity(&db));
    support::settle_metadata_maintenance(&db)?;
    Ok(())
}

#[test]
fn exact_three_source_limit_waits_before_pending_directory_creation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();
    let db = create_without_workers(path, 3)?;
    db.create_keyspace("first")?;
    support::settle_metadata_maintenance(&db)?;
    db.create_keyspace("second")?;

    let topology = fjall::test_faults::metadata_topology(&db)?;
    assert_eq!(2, topology.persisted_runs);
    assert_eq!(4, topology.publication_source_requirement);
    let creator_db = db.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = sender.send(creator_db.create_keyspace("third"));
    });

    assert!(fjall::test_faults::wait_for_metadata_waiters(&db, 1));
    assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
    assert!(!keyspace_path(path, 3).try_exists()?);
    assert_eq!(3, fjall::test_faults::next_keyspace_identity(&db));
    assert!(fjall::test_faults::run_next_maintenance(&db)?);

    let _third = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("creator should resume after metadata compaction")?;
    creator.join().expect("creator should not panic");
    assert!(keyspace_path(path, 3).try_exists()?);
    assert_eq!(4, fjall::test_faults::next_keyspace_identity(&db));
    support::settle_metadata_maintenance(&db)?;
    Ok(())
}

#[test]
fn l0_manifest_ceiling_blocks_the_two_hundred_fifty_sixth_run() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();
    let db = create_without_workers(path, 1_024)?;

    for index in 0..u16::from(u8::MAX) {
        db.create_keyspace(&format!("keyspace-{index}"))?;
    }
    let full = fjall::test_faults::metadata_topology(&db)?;
    assert_eq!(u64::from(u8::MAX), full.l0_runs);
    assert_eq!(u64::from(u8::MAX), full.tables);
    assert_eq!(u64::from(u8::MAX) + 1, full.publication_l0_run_requirement);

    let creator_db = db.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = sender.send(creator_db.create_keyspace("keyspace-255"));
    });
    assert!(fjall::test_faults::wait_for_metadata_waiters(&db, 1));
    assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
    assert!(!keyspace_path(path, 256).try_exists()?);

    assert!(fjall::test_faults::run_next_maintenance(&db)?);
    let _keyspace = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("creator should resume after L0 compaction")?;
    creator.join().expect("creator should not panic");
    assert_eq!(257, fjall::test_faults::next_keyspace_identity(&db));
    support::settle_metadata_maintenance(&db)?;
    Ok(())
}
