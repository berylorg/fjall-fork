// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{Config, Database};
use std::{path::Path, sync::mpsc, thread, time::Duration};
use test_log::test;

const ROTATION_VALUE_BYTES: usize = 65 * 1_024 * 1_024;

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(support::storage_policy(), path)
}

fn create_recovered_flush(path: &Path) -> fjall::Result<()> {
    let db = fjall::test_faults::create_without_maintenance_workers(config(path)?)?;
    let keyspace = db.create_keyspace("application")?;
    support::settle_metadata_maintenance(&db)?;
    keyspace.insert("key", "value")?;
    fjall::test_faults::rotate_journal(&db)?;
    Ok(())
}

fn assert_no_result<T>(receiver: &mpsc::Receiver<T>) {
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
}

fn receive<T>(receiver: &mpsc::Receiver<T>) -> T {
    receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("maintenance result should arrive")
}

#[test]
fn recovered_flush_completes_after_retirement_and_journal_maintenance() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovered_flush(folder.path())?;

    let publication_pause = fjall::test_faults::arm_flush_after_publication_pause();
    let db = Database::recover(config(folder.path())?)?;
    let keyspace = db.open_keyspace("application")?;
    assert!(publication_pause.wait_until_reached());

    let progress = fjall::test_faults::flush_progress(&keyspace)
        .expect("recovery should register flush progress");
    assert_eq!(0, progress.completed);
    assert!(progress.active);
    assert_eq!(
        fjall::test_faults::MemtableChargeProbe::default(),
        fjall::test_faults::logical_memtable_charge(&db)
    );
    assert_eq!(2, fjall::test_faults::journal_count(&db));

    publication_pause.release();
    fjall::test_faults::wait_for_flush_generation(&keyspace, progress.requested)?;
    assert_eq!(1, fjall::test_faults::journal_count(&db));
    assert_eq!(1, fjall::test_faults::keyspace_table_count(&keyspace));
    Ok(())
}

#[test]
fn simultaneous_waiters_join_one_recovered_flush_generation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovered_flush(folder.path())?;
    let db = fjall::test_faults::recover_without_maintenance_workers(config(folder.path())?)?;
    let keyspace = db.open_keyspace("application")?;
    let target = fjall::test_faults::flush_progress(&keyspace)
        .expect("recovery should register flush progress")
        .requested;

    let (sender, receiver) = mpsc::channel();
    let first = keyspace.clone();
    let first_sender = sender.clone();
    let first_waiter = thread::spawn(move || {
        first_sender
            .send(fjall::test_faults::wait_for_flush_generation(
                &first, target,
            ))
            .expect("result receiver should remain live");
    });
    let second = keyspace.clone();
    let second_waiter = thread::spawn(move || {
        sender
            .send(fjall::test_faults::wait_for_flush_generation(
                &second, target,
            ))
            .expect("result receiver should remain live");
    });
    assert!(fjall::test_faults::wait_for_flush_waiters(&keyspace, 2));

    let pause = fjall::test_faults::arm_flush_after_journal_maintenance_pause();
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &db
    )?);
    let runner_db = db.clone();
    let (runner_sender, runner_receiver) = mpsc::channel();
    let runner = thread::spawn(move || {
        runner_sender
            .send(fjall::test_faults::run_next_maintenance(&runner_db))
            .expect("runner receiver should remain live");
    });

    assert!(pause.wait_until_reached());
    assert_no_result(&receiver);
    let progress =
        fjall::test_faults::flush_progress(&keyspace).expect("progress should remain registered");
    assert_eq!(1, progress.requested);
    assert_eq!(0, progress.completed);
    assert_eq!(2, progress.waiters);
    assert!(progress.active);

    pause.release();
    assert!(receive(&runner_receiver)?);
    receive(&receiver)?;
    receive(&receiver)?;
    runner.join().expect("maintenance runner should not panic");
    first_waiter.join().expect("first waiter should not panic");
    second_waiter
        .join()
        .expect("second waiter should not panic");

    let progress =
        fjall::test_faults::flush_progress(&keyspace).expect("progress should remain registered");
    assert_eq!(progress.requested, progress.completed);
    assert_eq!(0, progress.waiters);
    assert!(!progress.active);
    Ok(())
}

#[test]
fn fixed_pool_claims_two_independent_live_flushes() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::create(config(folder.path())?)?;
    let first = db.create_keyspace("first")?;
    let second = db.create_keyspace("second")?;
    support::settle_metadata_maintenance(&db)?;
    assert_eq!(2, fjall::test_faults::database_worker_count(&db));

    let pause = fjall::test_faults::arm_flush_start_pause(2);
    first.insert("key", vec![b'a'; ROTATION_VALUE_BYTES])?;
    second.insert("key", vec![b'b'; ROTATION_VALUE_BYTES])?;
    assert!(pause.wait_until_reached());

    let first_progress =
        fjall::test_faults::flush_progress(&first).expect("first flush should be registered");
    let second_progress =
        fjall::test_faults::flush_progress(&second).expect("second flush should be registered");
    assert!(first_progress.active);
    assert!(second_progress.active);
    assert_eq!(0, fjall::test_faults::maintenance_queue_len(&db));
    assert!(
        fjall::test_faults::write_buffer_payload_bytes(&db)
            > u64::try_from(2 * 64 * 1_024 * 1_024).expect("constant fits")
    );

    pause.release();
    fjall::test_faults::wait_for_flush_generation(&first, first_progress.requested)?;
    fjall::test_faults::wait_for_flush_generation(&second, second_progress.requested)?;
    assert_eq!(0, fjall::test_faults::sealed_memtable_count(&first));
    assert_eq!(0, fjall::test_faults::sealed_memtable_count(&second));
    assert_eq!(1, fjall::test_faults::keyspace_table_count(&first));
    assert_eq!(1, fjall::test_faults::keyspace_table_count(&second));
    db.health()?;
    Ok(())
}
