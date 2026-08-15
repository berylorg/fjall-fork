#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    test_faults, Config, Database, Error, ErrorClass, PersistMode, StoragePolicy, StorageResource,
};
use test_log::test;

const BLOCK_BYTES: u32 = 4 * 1_024 * 1_024;

fn policy(payload_bytes: u64, record_slots: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: BLOCK_BYTES,
        block_decoded_bytes: BLOCK_BYTES,
        value_encoded_bytes: BLOCK_BYTES,
        value_decoded_bytes: BLOCK_BYTES,
        merge_sources: 64,
        application_keyspaces: 64,
        journal_files: 64,
        cache_bytes: 1_024 * 1_024,
        memtable_payload_bytes: payload_bytes,
        memtable_records: record_slots,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn create(folder: &tempfile::TempDir, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::create(Config::new(storage_policy, folder.path())?)
}

fn recover(folder: &tempfile::TempDir, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::recover(Config::new(storage_policy, folder.path())?)
}

fn assert_limit(error: Error, resource: StorageResource, requested: u64, limit: u64) {
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource,
            requested,
            limit,
        },
        error.class()
    );
}

fn assert_charge(charge: test_faults::MemtableChargeProbe, payload_bytes: u64, record_slots: u64) {
    assert_eq!(payload_bytes, charge.payload_bytes());
    assert_eq!(record_slots, charge.record_slots());
}

#[test]
fn exact_payload_is_admitted_and_one_over_is_denied_before_publication() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy(6, 2);
    let db = create(&folder, storage_policy)?;
    let tree = db.create_keyspace("items")?;

    tree.insert("a", "12345")?;
    assert_charge(test_faults::logical_memtable_charge(&db), 6, 1);
    let sequence = test_faults::visible_sequence_number(&db);
    let physical = test_faults::physical_memtable_charge(&db);
    let error = tree
        .remove("b")
        .expect_err("one-over physical payload should be denied");
    assert_limit(error, StorageResource::MemtablePayloadBytes, 7, 6);
    assert_eq!(sequence, test_faults::visible_sequence_number(&db));
    assert_eq!(physical, test_faults::physical_memtable_charge(&db));
    db.health()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 6, 1);

    tree.clear()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    drop(tree);
    drop(db);

    let reopened = recover(&folder, storage_policy)?;
    let tree = reopened.open_keyspace("items")?;
    assert_charge(test_faults::logical_memtable_charge(&reopened), 0, 0);
    tree.insert("c", "12345")?;
    assert_charge(test_faults::logical_memtable_charge(&reopened), 6, 1);
    Ok(())
}

#[test]
fn record_slots_are_shared_across_all_application_keyspaces() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(64, 1))?;
    let left = db.create_keyspace("left")?;
    let right = db.create_keyspace("right")?;

    left.insert("a", "v")?;
    let before = test_faults::logical_memtable_charge(&db);
    let error = right
        .insert("b", "v")
        .expect_err("the database-wide slot owner should deny a second record");
    assert_limit(error, StorageResource::MemtableRecords, 2, 1);
    assert_eq!(before, test_faults::logical_memtable_charge(&db));
    assert_charge(before, 2, 1);
    db.health()?;
    Ok(())
}

#[test]
fn failed_batch_releases_every_prospective_reservation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(5, 2))?;
    let tree = db.create_keyspace("items")?;

    let mut batch = support::write_batch(&db, 2, 2, 5, PersistMode::Buffer)?;
    batch.insert(&tree, support::owned(b"a"), support::owned(b"123"))?;
    batch.insert(&tree, support::owned(b"b"), support::owned(b"12"))?;
    let error = batch
        .commit()
        .expect_err("the second prospective record should exceed the payload ceiling");
    assert_limit(error, StorageResource::MemtablePayloadBytes, 7, 5);
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    assert_charge(test_faults::physical_memtable_charge(&db), 0, 0);
    db.health()?;

    tree.insert("c", "1234")?;
    assert_charge(test_faults::logical_memtable_charge(&db), 5, 1);
    Ok(())
}

#[test]
fn same_sequence_replacement_updates_logical_charge_from_exact_outcomes() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(6, 2))?;
    let tree = db.create_keyspace("items")?;

    let mut batch = support::write_batch(&db, 2, 2, 4, PersistMode::Buffer)?;
    batch.insert(&tree, support::owned(b"k"), support::owned(b"1"))?;
    batch.insert(&tree, support::owned(b"k"), support::owned(b"222"))?;
    batch.commit()?;

    assert_charge(test_faults::logical_memtable_charge(&db), 4, 1);
    tree.clear()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    Ok(())
}
