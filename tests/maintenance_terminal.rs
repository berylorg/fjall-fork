// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, PersistMode, StorageResource};
use test_log::test;

const ENCODED_BLOCK_LIMIT: u64 = 8 * 1_024;
const ROTATION_VALUE_BYTES: usize = 65 * 1_024 * 1_024;

fn runtime_denial_policy() -> fjall::StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: u32::try_from(ENCODED_BLOCK_LIMIT).expect("constant fits"),
        block_decoded_bytes: 128 * 1_024 * 1_024,
        value_encoded_bytes: 128 * 1_024 * 1_024,
        value_decoded_bytes: 128 * 1_024 * 1_024,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn assert_encoded_block_denial(error: &Error) {
    assert!(matches!(
        error.class(),
        ErrorClass::PolicyDenied {
            resource: StorageResource::EncodedBlockBytes,
            requested,
            limit: ENCODED_BLOCK_LIMIT,
        } if requested > ENCODED_BLOCK_LIMIT
    ));
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
}

fn incompressible_key(len: usize) -> Vec<u8> {
    let mut state = 0x9E37_79B9_u32;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

#[test]
fn autonomous_flush_denial_becomes_a_read_available_terminal() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::create(Config::new(runtime_denial_policy(), folder.path())?)?;
    let tree = db.create_keyspace("items")?;
    support::settle_metadata_maintenance(&db)?;

    let pause = fjall::test_faults::arm_flush_start_pause(1);
    tree.insert(
        incompressible_key(32 * 1_024),
        vec![b'x'; ROTATION_VALUE_BYTES],
    )?;
    assert!(pause.wait_until_reached());
    let target = fjall::test_faults::flush_progress(&tree)
        .expect("autonomous rotation should register flush progress")
        .requested;
    let charged = fjall::test_faults::write_buffer_payload_bytes(&db);
    assert!(charged > 0);
    pause.release();

    let flush_error = fjall::test_faults::wait_for_flush_generation(&tree, target)
        .expect_err("fixed output should exceed the encoded-block ceiling");
    assert_encoded_block_denial(&flush_error);
    assert_encoded_block_denial(&db.health().expect_err("terminal should be retained"));
    assert_eq!(charged, fjall::test_faults::write_buffer_payload_bytes(&db));
    assert_eq!(1, fjall::test_faults::sealed_memtable_count(&tree));
    assert_eq!(0, fjall::test_faults::keyspace_table_count(&tree));

    let snapshot = db.snapshot()?;
    assert_eq!(
        fjall::test_faults::visible_sequence_number(&db),
        fjall::test_faults::snapshot_sequence_number(&snapshot)
    );
    assert!(db.keyspace_exists("items")?);
    db.open_keyspace("items")?;

    let next_sequence = fjall::test_faults::next_sequence_number(&db);
    let persist_error = db
        .persist(PersistMode::SyncAll)
        .expect_err("persistence should observe the terminal");
    assert_encoded_block_denial(&persist_error);
    let mutation_error = tree
        .insert("later", "mutation")
        .expect_err("later mutation should fail before journal publication");
    assert_encoded_block_denial(&mutation_error);
    assert_eq!(next_sequence, fjall::test_faults::next_sequence_number(&db));
    Ok(())
}
