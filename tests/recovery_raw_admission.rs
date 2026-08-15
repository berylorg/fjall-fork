#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, StorageResource};
use support::raw_journal::{batch, batch_with, policy, snapshot_tree, write_journal, RawRecord};
use test_log::test;

fn config(path: &std::path::Path, storage_policy: fjall::StoragePolicy) -> fjall::Result<Config> {
    Config::new(storage_policy, path)
}

fn create_without_workers(
    path: &std::path::Path,
    storage_policy: fjall::StoragePolicy,
) -> fjall::Result<Database> {
    fjall::test_faults::create_without_maintenance_workers(config(path, storage_policy)?)
}

fn recover_without_workers(
    path: &std::path::Path,
    storage_policy: fjall::StoragePolicy,
) -> fjall::Result<Database> {
    fjall::test_faults::recover_without_maintenance_workers(config(path, storage_policy)?)
}

fn initialize_root(path: &std::path::Path) -> fjall::Result<()> {
    let db = create_without_workers(path, policy(32, 1_024, 1_024, 1_024, 32))?;
    let _keyspace = db.create_keyspace("default")?;
    drop(db);
    Ok(())
}

fn open_error(path: &std::path::Path, storage_policy: fjall::StoragePolicy) -> fjall::Error {
    match recover_without_workers(path, storage_policy) {
        Ok(_) => panic!("recovery unexpectedly succeeded"),
        Err(error) => error,
    }
}

fn assert_open_error(error: &Error, expected: ErrorClass) {
    assert_eq!(expected, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
}

fn assert_policy_denial(error: &Error, resource: StorageResource, requested: u64, limit: u64) {
    assert_open_error(
        error,
        ErrorClass::PolicyDenied {
            resource,
            requested,
            limit,
        },
    );
}

#[test]
fn decoded_record_denial_is_mutation_free_and_permissive_reopenable() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let journal = batch(100, &[RawRecord::value(1, b"k", b"value")]);
    write_journal(folder.path().join("0.jnl"), &journal)?;
    let before = snapshot_tree(folder.path())?;

    let error = open_error(folder.path(), policy(32, 1_024, 5, 1_024, 32));
    assert_policy_denial(&error, StorageResource::DecodedJournalRecordBytes, 6, 5);
    assert_eq!(before, snapshot_tree(folder.path())?);

    let db = recover_without_workers(folder.path(), policy(32, 1_024, 6, 1_024, 32))?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(6, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    Ok(())
}

#[test]
fn batch_count_and_encoded_record_limits_are_exact_and_mutation_free() -> fjall::Result<()> {
    let batch_folder = tempfile::tempdir()?;
    initialize_root(batch_folder.path())?;
    write_journal(
        batch_folder.path().join("0.jnl"),
        &batch(
            100,
            &[
                RawRecord::value(1, b"a", b"1"),
                RawRecord::value(1, b"b", b"2"),
            ],
        ),
    )?;
    let before = snapshot_tree(batch_folder.path())?;
    let error = open_error(batch_folder.path(), policy(1, 64, 8, 8, 2));
    assert_policy_denial(&error, StorageResource::AtomicBatchRecords, 2, 1);
    assert_eq!(before, snapshot_tree(batch_folder.path())?);
    drop(recover_without_workers(
        batch_folder.path(),
        policy(2, 64, 8, 8, 2),
    )?);

    let encoded_folder = tempfile::tempdir()?;
    initialize_root(encoded_folder.path())?;
    write_journal(
        encoded_folder.path().join("0.jnl"),
        &batch(100, &[RawRecord::value(1, b"k", b"1234")]),
    )?;
    let before = snapshot_tree(encoded_folder.path())?;
    let error = open_error(encoded_folder.path(), policy(1, 25, 8, 8, 1));
    assert_policy_denial(&error, StorageResource::EncodedJournalRecordBytes, 26, 25);
    assert_eq!(before, snapshot_tree(encoded_folder.path())?);
    drop(recover_without_workers(
        encoded_folder.path(),
        policy(1, 26, 8, 8, 1),
    )?);
    Ok(())
}

#[test]
fn malformed_overlimit_batch_repairs_before_resource_classification() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let accepted = batch(100, &[RawRecord::value(1, b"a", b"ok")]);
    let malformed = batch_with(
        101,
        1,
        &[RawRecord::value(1, b"b", &[7; 32])],
        Some(0),
        *b"FJL\x03",
    );
    let mut journal = accepted.clone();
    journal.extend(malformed);
    let journal_path = folder.path().join("0.jnl");
    write_journal(&journal_path, &journal)?;

    let db = recover_without_workers(folder.path(), policy(32, 1_024, 8, 1_024, 32))?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(3, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    assert_eq!(
        u64::try_from(accepted.len()).unwrap_or(u64::MAX),
        journal_path.metadata()?.len()
    );
    Ok(())
}

#[test]
fn malformed_raw_tail_shapes_repair_to_the_previous_complete_batch() -> fjall::Result<()> {
    let accepted = batch(100, &[RawRecord::value(1, b"a", b"ok")]);
    let mut torn_end = batch(101, &[RawRecord::value(1, b"b", b"value")]);
    torn_end.truncate(torn_end.len().saturating_sub(2));
    let invalid_value_type = batch(
        101,
        &[RawRecord::Item(support::raw_journal::RawItem {
            value_type: 99,
            compression: support::raw_journal::NONE,
            keyspace_id: 1,
            key: b"b".to_vec(),
            decoded_value_len: 1,
            encoded_value: b"x".to_vec(),
        })],
    );
    let cases = [
        vec![1],
        vec![1, 1, 0, 0, 0],
        vec![1, 1, 0, 0, 0, 101, 0, 0, 0, 0, 0, 0, 0, 2],
        torn_end,
        batch_with(
            101,
            2,
            &[RawRecord::value(1, b"b", b"value")],
            None,
            *b"FJL\x03",
        ),
        invalid_value_type,
        batch(101, &[RawRecord::encoded_value(1, b"b", 99, 1, b"x")]),
        batch(
            101,
            &[RawRecord::encoded_value(
                1,
                b"b",
                support::raw_journal::NONE,
                2,
                b"x",
            )],
        ),
        batch_with(
            101,
            1,
            &[RawRecord::value(1, b"b", b"value")],
            Some(0),
            *b"FJL\x03",
        ),
        batch_with(
            101,
            1,
            &[RawRecord::value(1, b"b", b"value")],
            None,
            *b"BAD!",
        ),
        vec![0xFF],
    ];

    for tail in cases {
        let folder = tempfile::tempdir()?;
        initialize_root(folder.path())?;
        let mut journal = accepted.clone();
        journal.extend(tail);
        let path = folder.path().join("0.jnl");
        write_journal(&path, &journal)?;

        let db = recover_without_workers(folder.path(), policy(4, 128, 128, 128, 4))?;
        let _keyspace = db.open_keyspace("default")?;
        let charge = fjall::test_faults::physical_memtable_charge(&db);
        assert_eq!(3, charge.payload_bytes());
        assert_eq!(1, charge.record_slots());
        assert_eq!(
            u64::try_from(accepted.len()).unwrap_or(u64::MAX),
            path.metadata()?.len()
        );
    }
    Ok(())
}

#[cfg(feature = "lz4")]
#[test]
fn compressed_tail_validation_precedes_planning_state_and_batch_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let accepted = batch(100, &[RawRecord::value(1, b"a", b"old")]);
    let invalid_compressed =
        RawRecord::encoded_value(1, b"b", support::raw_journal::LZ4, 8, &[0x10]);
    let bad_batch = batch(
        200,
        &[
            invalid_compressed,
            RawRecord::value(1, b"b", b"replacement"),
            RawRecord::clear(1),
        ],
    );
    let mut sealed = accepted.clone();
    sealed.extend(bad_batch);
    let sealed_path = folder.path().join("0.jnl");
    write_journal(&sealed_path, &sealed)?;
    write_journal(
        folder.path().join("1.jnl"),
        &batch(150, &[RawRecord::value(1, b"c", b"later")]),
    )?;
    let before = snapshot_tree(folder.path())?;

    let error = open_error(folder.path(), policy(3, 64, 8, 64, 8));
    assert_policy_denial(&error, StorageResource::DecodedJournalRecordBytes, 9, 8);
    assert_eq!(before, snapshot_tree(folder.path())?);

    let db = recover_without_workers(folder.path(), policy(3, 64, 64, 64, 8))?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(10, charge.payload_bytes());
    assert_eq!(2, charge.record_slots());
    assert_eq!(
        u64::try_from(accepted.len()).unwrap_or(u64::MAX),
        sealed_path.metadata()?.len()
    );
    Ok(())
}

#[test]
fn complete_sequence_domain_violations_are_unrecoverable_and_mutation_free() -> fjall::Result<()> {
    let cases = [
        vec![
            batch(100, &[RawRecord::value(1, b"a", b"1")]),
            batch(100, &[RawRecord::value(1, b"b", b"2")]),
        ],
        vec![
            batch(101, &[RawRecord::value(1, b"a", b"1")]),
            batch(100, &[RawRecord::value(1, b"b", b"2")]),
        ],
        vec![batch(
            0x8000_0000_0000_0000,
            &[RawRecord::value(1, b"a", b"1")],
        )],
    ];

    for batches in cases {
        let folder = tempfile::tempdir()?;
        initialize_root(folder.path())?;
        let journal = batches.into_iter().flatten().collect::<Vec<_>>();
        write_journal(folder.path().join("0.jnl"), &journal)?;
        let before = snapshot_tree(folder.path())?;
        let error = open_error(folder.path(), policy(32, 1_024, 1_024, 1_024, 32));
        assert_open_error(&error, ErrorClass::Other);
        assert!(error.to_string().contains("Unrecoverable"));
        assert_eq!(before, snapshot_tree(folder.path())?);
    }

    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    write_journal(
        folder.path().join("0.jnl"),
        &batch(
            0x8000_0000_0000_0000,
            &[RawRecord::value(1, b"a", b"over-limit")],
        ),
    )?;
    let before = snapshot_tree(folder.path())?;
    let error = open_error(folder.path(), policy(1, 64, 0, 0, 0));
    assert_open_error(&error, ErrorClass::Other);
    assert!(error.to_string().contains("Unrecoverable"));
    assert_eq!(before, snapshot_tree(folder.path())?);
    Ok(())
}

#[test]
fn cross_journal_sequence_violations_are_unrecoverable_and_mutation_free() -> fjall::Result<()> {
    for (sealed_seqno, active_seqno) in [(100, 100), (101, 100)] {
        let folder = tempfile::tempdir()?;
        initialize_root(folder.path())?;
        write_journal(
            folder.path().join("0.jnl"),
            &batch(sealed_seqno, &[RawRecord::value(1, b"a", b"1")]),
        )?;
        write_journal(
            folder.path().join("1.jnl"),
            &batch(active_seqno, &[RawRecord::value(1, b"b", b"2")]),
        )?;
        let before = snapshot_tree(folder.path())?;
        let error = open_error(folder.path(), policy(32, 1_024, 1_024, 1_024, 32));
        assert_open_error(&error, ErrorClass::Other);
        assert!(error.to_string().contains("Unrecoverable"));
        assert_eq!(before, snapshot_tree(folder.path())?);
    }
    Ok(())
}

#[test]
fn equal_user_keys_across_journals_remain_distinct_sequence_records() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    write_journal(
        folder.path().join("0.jnl"),
        &batch(100, &[RawRecord::value(1, b"a", b"1")]),
    )?;
    write_journal(
        folder.path().join("1.jnl"),
        &batch(101, &[RawRecord::value(1, b"a", b"2")]),
    )?;
    let before = snapshot_tree(folder.path())?;

    let error = open_error(folder.path(), policy(1, 64, 8, 4, 1));
    assert_policy_denial(&error, StorageResource::MemtableRecords, 2, 1);
    assert_eq!(before, snapshot_tree(folder.path())?);

    let db = recover_without_workers(folder.path(), policy(1, 64, 8, 4, 2))?;
    let _keyspace = db.open_keyspace("default")?;
    let physical = fjall::test_faults::physical_memtable_charge(&db);
    assert_eq!(4, physical.payload_bytes());
    assert_eq!(2, physical.record_slots());
    Ok(())
}

#[test]
fn absent_catalog_records_advance_identity_without_consuming_replay_charge() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    write_journal(
        folder.path().join("0.jnl"),
        &batch(100, &[RawRecord::value(9, b"ignored", b"value")]),
    )?;

    let db = recover_without_workers(folder.path(), policy(1, 64, 64, 0, 0))?;
    let _keyspace = db.open_keyspace("default")?;
    assert_eq!(10, fjall::test_faults::next_keyspace_identity(&db));
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(0, charge.payload_bytes());
    assert_eq!(0, charge.record_slots());
    drop(_keyspace);
    drop(db);

    let db = recover_without_workers(folder.path(), policy(1, 64, 64, 1_024, 32))?;
    let _replacement = db.create_keyspace("replacement")?;
    assert_eq!(11, fjall::test_faults::next_keyspace_identity(&db));
    Ok(())
}

#[test]
fn same_batch_replacement_admits_simultaneous_peak_and_retains_only_last_charge(
) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let mut journal = batch(
        100,
        &[
            RawRecord::value(1, b"a", b"111"),
            RawRecord::value(1, b"a", b"2222"),
        ],
    );
    journal.extend(batch(101, &[RawRecord::value(1, b"b", b"333")]));
    write_journal(folder.path().join("0.jnl"), &journal)?;
    let before = snapshot_tree(folder.path())?;

    let payload_error = open_error(folder.path(), policy(2, 64, 8, 8, 2));
    assert_policy_denial(&payload_error, StorageResource::MemtablePayloadBytes, 9, 8);
    assert_eq!(before, snapshot_tree(folder.path())?);

    let slot_error = open_error(folder.path(), policy(2, 64, 8, 64, 1));
    assert_policy_denial(&slot_error, StorageResource::MemtableRecords, 2, 1);
    assert_eq!(before, snapshot_tree(folder.path())?);

    let db = recover_without_workers(folder.path(), policy(2, 64, 8, 9, 2))?;
    let _keyspace = db.open_keyspace("default")?;
    let logical = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(9, logical.payload_bytes());
    assert_eq!(2, logical.record_slots());
    assert_eq!(logical, fjall::test_faults::physical_memtable_charge(&db));
    Ok(())
}

#[test]
fn same_batch_value_replaced_by_tombstone_installs_only_the_tombstone() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let mut journal = batch(
        100,
        &[
            RawRecord::value(1, b"a", b"1234"),
            RawRecord::tombstone(1, b"a"),
        ],
    );
    journal.extend(batch(101, &[RawRecord::value(1, b"b", b"1234")]));
    write_journal(folder.path().join("0.jnl"), &journal)?;

    let db = recover_without_workers(folder.path(), policy(2, 64, 8, 6, 2))?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(6, charge.payload_bytes());
    assert_eq!(2, charge.record_slots());
    Ok(())
}

#[test]
fn replay_clear_resets_catalog_charge_before_later_history() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let mut journal = batch(
        100,
        &[
            RawRecord::value(1, b"a", b"111"),
            RawRecord::value(1, b"b", b"222"),
        ],
    );
    journal.extend(batch(101, &[RawRecord::clear(1)]));
    journal.extend(batch(102, &[RawRecord::value(1, b"c", b"3333333")]));
    write_journal(folder.path().join("0.jnl"), &journal)?;

    let db = recover_without_workers(folder.path(), policy(2, 64, 8, 8, 2))?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(8, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    Ok(())
}

#[test]
fn same_batch_clear_applies_after_items_regardless_of_record_order() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let mut journal = batch(
        100,
        &[
            RawRecord::clear(1),
            RawRecord::value(1, b"a", b"1"),
            RawRecord::value(1, b"a", b"2"),
        ],
    );
    journal.extend(batch(101, &[RawRecord::value(1, b"c", b"3")]));
    write_journal(folder.path().join("0.jnl"), &journal)?;

    let db = recover_without_workers(folder.path(), policy(3, 64, 8, 4, 2))?;
    let _keyspace = db.open_keyspace("default")?;
    let charge = fjall::test_faults::logical_memtable_charge(&db);
    assert_eq!(2, charge.payload_bytes());
    assert_eq!(1, charge.record_slots());
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn replay_revalidates_admitted_checksum_before_prepared_tree_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let journal_path = folder.path().join("0.jnl");
    write_journal(
        &journal_path,
        &batch(100, &[RawRecord::value(1, b"a", b"value")]),
    )?;
    let before = snapshot_tree(folder.path())?;

    let pause = fjall::test_faults::arm_recovery_after_admission_pause();
    let root = folder.path().to_path_buf();
    let recovery = std::thread::spawn(move || {
        recover_without_workers(&root, policy(1, 64, 16, 16, 2)).map(drop)
    });
    assert!(pause.wait_until_reached());
    let _checksum_fault = fjall::test_faults::fail_next_recovery_revalidation_checksum();
    pause.release();

    let result = recovery
        .join()
        .map_err(|_| std::io::Error::other("recovery thread panicked"))?;
    let error = match result {
        Ok(()) => panic!("checksum revalidation unexpectedly succeeded"),
        Err(error) => error,
    };
    assert_open_error(&error, ErrorClass::Other);
    assert!(error.to_string().contains("Unrecoverable"));
    assert_eq!(before, snapshot_tree(folder.path())?);
    Ok(())
}

#[cfg(all(feature = "lz4", feature = "test-faults"))]
fn recovery_workspace_peak(
    repetitions: usize,
) -> fjall::Result<fjall::test_faults::RecoveryWorkspaceHighWater> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    let mut journal = Vec::new();
    let mut seqno = 100_u64;
    for _ in 0..repetitions {
        for decoded_len in [8_usize, 256, 2_048] {
            let value = vec![7_u8; decoded_len];
            let encoded = lz4_flex::compress(&value);
            journal.extend(batch(
                seqno,
                &[
                    RawRecord::encoded_value(
                        1,
                        b"k",
                        support::raw_journal::LZ4,
                        u32::try_from(decoded_len).unwrap_or(u32::MAX),
                        &encoded,
                    ),
                    RawRecord::clear(1),
                ],
            ));
            seqno = seqno.checked_add(1).expect("fixture sequence should fit");
        }
    }
    write_journal(folder.path().join("0.jnl"), &journal)?;

    fjall::test_faults::reset_recovery_workspace_high_water();
    let db = recover_without_workers(folder.path(), policy(2, 4_096, 4_096, 4_096, 2))?;
    drop(db);
    Ok(fjall::test_faults::recovery_workspace_high_water())
}

#[cfg(all(feature = "lz4", feature = "test-faults"))]
#[test]
fn recovery_workspaces_plateau_across_repeated_histories() -> fjall::Result<()> {
    let short = recovery_workspace_peak(1)?;
    let long = recovery_workspace_peak(32)?;
    assert_eq!(short, long);
    assert_eq!(8 * 1_024, long.raw_chunk_bytes);
    assert_eq!(2, long.batch_index_records);
    assert_eq!(1, long.key_bytes);
    assert!(long.decoded_value_bytes >= 2_048);
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn deliberate_fingerprint_collisions_reread_exact_distinct_keys() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize_root(folder.path())?;
    {
        let db = recover_without_workers(folder.path(), policy(32, 1_024, 1_024, 1_024, 32))?;
        let _second = db.create_keyspace("second")?;
    }
    let journal = batch(
        100,
        &[
            RawRecord::value(1, b"a", b"1"),
            RawRecord::value(1, b"a", b"22"),
            RawRecord::value(1, b"b", b"2"),
            RawRecord::value(2, b"a", b"3"),
        ],
    );
    write_journal(folder.path().join("0.jnl"), &journal)?;

    let _collisions = fjall::test_faults::force_recovery_key_fingerprint_collisions();
    let db = recover_without_workers(folder.path(), policy(4, 64, 8, 9, 4))?;
    let _keyspace = db.open_keyspace("default")?;
    let _second = db.open_keyspace("second")?;
    let charge = fjall::test_faults::physical_memtable_charge(&db);
    assert_eq!(7, charge.payload_bytes());
    assert_eq!(3, charge.record_slots());
    Ok(())
}
