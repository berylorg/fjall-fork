// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass};
use lsm_tree::test_faults::{arm_once, Fault};
use test_log::test;

const ROTATION_VALUE_BYTES: usize = 65 * 1_024 * 1_024;

fn retained_source(error: &Error) -> &Error {
    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("background terminal should retain its exact Fjall source")
}

#[test]
fn autonomous_worker_failure_is_retained_and_releases_worker_lifetime() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::create(Config::new(support::storage_policy(), folder.path())?)?;
    let tree = db.create_keyspace("items")?;
    support::settle_metadata_maintenance(&db)?;

    let fault = arm_once(Fault::TableOutputPersist, 1);
    let pause = fjall::test_faults::arm_flush_start_pause(1);
    tree.insert("key", vec![b'x'; ROTATION_VALUE_BYTES])?;
    assert!(pause.wait_until_reached());
    let target = fjall::test_faults::flush_progress(&tree)
        .expect("autonomous rotation should register flush progress")
        .requested;
    let charged = fjall::test_faults::write_buffer_payload_bytes(&db);
    assert!(charged > 0);
    pause.release();

    let error = fjall::test_faults::wait_for_flush_generation(&tree, target)
        .expect_err("injected output failure should terminalize maintenance");
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    let source = retained_source(&error);
    assert_eq!(ErrorClass::Io(std::io::ErrorKind::Other), source.class());
    assert_eq!(Some(CommitState::NotCommitted), source.commit_state());

    let health_error = db.health().expect_err("terminal should remain retained");
    let health_source = retained_source(&health_error);
    assert!(std::ptr::eq(source, health_source));
    assert!(db.keyspace_exists("items")?);
    assert_eq!(charged, fjall::test_faults::write_buffer_payload_bytes(&db));
    assert_eq!(1, fjall::test_faults::sealed_memtable_count(&tree));

    drop(fault);
    drop(tree);
    drop(db);
    assert_eq!(0, fjall::test_faults::active_worker_count());
    Ok(())
}
