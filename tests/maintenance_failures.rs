// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, Keyspace};
use lsm_tree::test_faults::{arm_once, trigger, Fault};
use std::path::Path;
use test_log::test;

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

fn recover_paused(path: &Path) -> fjall::Result<(Database, Keyspace)> {
    let db = fjall::test_faults::recover_without_maintenance_workers(config(path)?)?;
    let keyspace = db.open_keyspace("application")?;
    let plan = fjall::test_faults::recovered_maintenance_snapshot(&db)
        .expect("recovery should install a maintenance plan");
    assert_eq!(1, plan.remaining_application_items);
    assert!(fjall::test_faults::publish_initial_recovered_maintenance(
        &db
    )?);
    Ok((db, keyspace))
}

fn retained_source(error: &Error) -> &Error {
    assert_eq!(ErrorClass::MaintenanceTerminal, error.class());
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("background terminal should retain its exact Fjall source")
}

fn source_chain(error: &Error) -> String {
    let mut output = format!("{error}");
    let mut source = std::error::Error::source(error);
    while let Some(next) = source {
        output.push_str("\ncaused by: ");
        output.push_str(&next.to_string());
        source = next.source();
    }
    output
}

fn assert_fault_consumed(fault: Fault) {
    assert!(
        trigger(fault).is_ok(),
        "expected the dependency fault to be consumed"
    );
}

#[derive(Clone, Copy)]
enum FlushFailure {
    PreCommit,
    DurabilityAfterCommit,
    MaintenanceAfterCommit,
    CompoundCleanup,
}

fn assert_flush_failure(outcome: FlushFailure) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovered_flush(folder.path())?;
    let (db, keyspace) = recover_paused(folder.path())?;
    let before = fjall::test_faults::logical_memtable_charge(&db);

    let (fault_point, fault) = match outcome {
        FlushFailure::PreCommit | FlushFailure::CompoundCleanup => (
            Fault::ManifestPreCommit,
            arm_once(Fault::ManifestPreCommit, 1),
        ),
        FlushFailure::DurabilityAfterCommit => (
            Fault::ManifestPostCommit,
            arm_once(Fault::ManifestPostCommit, 1),
        ),
        FlushFailure::MaintenanceAfterCommit => (
            Fault::ManifestMaintenance,
            arm_once(Fault::ManifestMaintenance, 1),
        ),
    };
    let cleanup_fault =
        matches!(outcome, FlushFailure::CompoundCleanup).then(|| arm_once(Fault::OutputCleanup, 2));

    let error = fjall::test_faults::run_next_maintenance(&db)
        .expect_err("injected flush failure should terminalize maintenance");
    let source = retained_source(&error);
    match outcome {
        FlushFailure::PreCommit => {
            assert_eq!(ErrorClass::Io(std::io::ErrorKind::Other), source.class());
            assert_eq!(Some(CommitState::NotCommitted), source.commit_state());
            assert_eq!(before, fjall::test_faults::logical_memtable_charge(&db));
            assert_eq!(1, fjall::test_faults::sealed_memtable_count(&keyspace));
            assert_eq!(0, fjall::test_faults::keyspace_table_count(&keyspace));
        }
        FlushFailure::DurabilityAfterCommit => {
            assert_eq!(ErrorClass::Durability, source.class());
            assert_eq!(Some(CommitState::Committed), source.commit_state());
            assert!(source_chain(source).contains("FlushDurabilityAfterCommit"));
        }
        FlushFailure::MaintenanceAfterCommit => {
            assert_eq!(ErrorClass::Durability, source.class());
            assert_eq!(Some(CommitState::Committed), source.commit_state());
            assert!(source_chain(source).contains("FlushMaintenanceAfterCommit"));
        }
        FlushFailure::CompoundCleanup => {
            assert_eq!(ErrorClass::Integrity, source.class());
            assert_eq!(Some(CommitState::NotCommitted), source.commit_state());
            assert!(source_chain(source).contains("CleanupFailed"));
            assert_eq!(before, fjall::test_faults::logical_memtable_charge(&db));
            assert_eq!(1, fjall::test_faults::sealed_memtable_count(&keyspace));
        }
    }

    if matches!(
        outcome,
        FlushFailure::DurabilityAfterCommit | FlushFailure::MaintenanceAfterCommit
    ) {
        assert_eq!(
            fjall::test_faults::MemtableChargeProbe::default(),
            fjall::test_faults::logical_memtable_charge(&db)
        );
        assert_eq!(0, fjall::test_faults::sealed_memtable_count(&keyspace));
        assert_eq!(1, fjall::test_faults::journal_count(&db));
        assert_eq!(1, fjall::test_faults::keyspace_table_count(&keyspace));
    }

    let health_error = db.health().expect_err("terminal should remain retained");
    let health = retained_source(&health_error);
    assert!(std::ptr::eq(source, health));
    assert_fault_consumed(fault_point);
    if let Some(cleanup_fault) = cleanup_fault {
        assert_fault_consumed(Fault::OutputCleanup);
        drop(cleanup_fault);
    }
    drop(fault);
    Ok(())
}

#[test]
fn fixed_recovered_flush_preserves_complete_failure_provenance() -> fjall::Result<()> {
    for outcome in [
        FlushFailure::PreCommit,
        FlushFailure::DurabilityAfterCommit,
        FlushFailure::MaintenanceAfterCommit,
        FlushFailure::CompoundCleanup,
    ] {
        assert_flush_failure(outcome)?;
    }
    Ok(())
}

#[test]
fn committed_flush_with_failed_compaction_handoff_retains_the_terminal() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    create_recovered_flush(folder.path())?;
    let (db, keyspace) = recover_paused(folder.path())?;

    let wake_fault = fjall::test_faults::fail_next_maintenance_wake();
    let error = fjall::test_faults::run_next_maintenance(&db)
        .expect_err("failed automatic compaction handoff should be retained");
    let source = retained_source(&error);
    assert_eq!(ErrorClass::MaintenanceTerminal, source.class());
    assert_eq!(Some(CommitState::Indeterminate), source.commit_state());
    assert!(source_chain(source).contains("MaintenanceChannelClosed"));
    assert_eq!(
        fjall::test_faults::MemtableChargeProbe::default(),
        fjall::test_faults::logical_memtable_charge(&db)
    );
    assert_eq!(0, fjall::test_faults::sealed_memtable_count(&keyspace));
    assert_eq!(1, fjall::test_faults::keyspace_table_count(&keyspace));

    let compaction = fjall::test_faults::compaction_progress(&keyspace)
        .expect("successful flush should register compaction progress");
    assert_eq!(1, compaction.requested);
    assert!(compaction.queued);
    let health_error = db.health().expect_err("terminal should remain retained");
    let health = retained_source(&health_error);
    assert!(std::ptr::eq(source, health));
    drop(wake_fault);
    Ok(())
}

fn fixed_compaction_candidate(path: &Path) -> fjall::Result<(Database, Keyspace)> {
    create_recovered_flush(path)?;
    for round in 0..5 {
        let (db, keyspace) = recover_paused(path)?;
        let target = fjall::test_faults::flush_progress(&keyspace)
            .expect("recovery should register flush progress")
            .requested;
        while fjall::test_faults::flush_progress(&keyspace)
            .expect("flush progress should remain registered")
            .completed
            < target
        {
            assert!(fjall::test_faults::run_next_maintenance(&db)?);
        }
        assert_eq!(
            usize::try_from(round + 1).expect("small round count fits"),
            fjall::test_faults::keyspace_table_count(&keyspace)
        );
        if round == 4 {
            return Ok((db, keyspace));
        }

        keyspace.insert(format!("key-{round}"), format!("value-{round}"))?;
        fjall::test_faults::rotate_journal(&db)?;
    }
    unreachable!("fixed round count returns from the final iteration")
}

#[test]
fn fixed_application_compaction_preserves_precommit_scan_failure() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let (mut db, mut keyspace) = fixed_compaction_candidate(folder.path())?;
    assert!(
        fjall::test_faults::run_next_maintenance(&db)?,
        "the first fixed compaction should install the initial L1 state"
    );

    for round in 0..5 {
        keyspace.insert("key", format!("replacement-{round}"))?;
        fjall::test_faults::rotate_journal(&db)?;
        drop(keyspace);
        drop(db);

        (db, keyspace) = recover_paused(folder.path())?;
        let target = fjall::test_faults::flush_progress(&keyspace)
            .expect("recovery should register flush progress")
            .requested;
        while fjall::test_faults::flush_progress(&keyspace)
            .expect("flush progress should remain registered")
            .completed
            < target
        {
            assert!(fjall::test_faults::run_next_maintenance(&db)?);
        }
    }

    let progress = fjall::test_faults::compaction_progress(&keyspace)
        .expect("fixed leveled compaction should be registered");
    assert!(progress.requested > progress.completed);
    assert!(progress.queued);
    let table_count = fjall::test_faults::keyspace_table_count(&keyspace);

    let fault = arm_once(Fault::CompactionScanItem, 1);
    let error = fjall::test_faults::run_next_maintenance(&db)
        .expect_err("injected fixed compaction scan failure should be retained");
    let source = retained_source(&error);
    assert_eq!(ErrorClass::Io(std::io::ErrorKind::Other), source.class());
    assert_eq!(Some(CommitState::NotCommitted), source.commit_state());
    assert_eq!(
        table_count,
        fjall::test_faults::keyspace_table_count(&keyspace)
    );
    let health_error = db.health().expect_err("terminal should remain retained");
    let health = retained_source(&health_error);
    assert!(std::ptr::eq(source, health));
    assert_fault_consumed(Fault::CompactionScanItem);
    drop(fault);
    Ok(())
}
