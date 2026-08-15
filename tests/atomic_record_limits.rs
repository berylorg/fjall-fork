#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    test_faults, CommitState, Config, Database, Error, ErrorClass, PersistMode, StoragePolicy,
    StorageResource,
};

const BLOCK_BYTES: u32 = 4 * 1_024 * 1_024;

fn policy(records: u32, key_bytes: u64, value_bytes: u64, decoded_bytes: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: BLOCK_BYTES,
        block_decoded_bytes: BLOCK_BYTES,
        value_encoded_bytes: BLOCK_BYTES,
        value_decoded_bytes: BLOCK_BYTES,
        merge_sources: 64,
        application_keyspaces: 8,
        journal_files: 8,
        batch_records: records,
        batch_key_bytes: key_bytes,
        batch_value_bytes: value_bytes,
        journal_encoded_bytes: 1_024,
        journal_decoded_bytes: decoded_bytes,
        cache_bytes: 4 * 1_024 * 1_024,
        memtable_payload_bytes: 64 * 1_024 * 1_024,
        memtable_records: 10_000,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn create(folder: &tempfile::TempDir, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::create(Config::new(storage_policy, folder.path())?)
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
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
}

fn expect_error<T>(result: fjall::Result<T>, context: &str) -> Error {
    match result {
        Ok(_) => panic!("{context}"),
        Err(error) => error,
    }
}

fn assert_charge(charge: test_faults::MemtableChargeProbe, payload_bytes: u64, record_slots: u64) {
    assert_eq!(payload_bytes, charge.payload_bytes());
    assert_eq!(record_slots, charge.record_slots());
}

#[test]
fn empty_and_arithmetic_extreme_batch_capacities_are_checked_before_allocation() -> fjall::Result<()>
{
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(0, 1_024, 1_024, 16))?;

    let empty_capacity = db.storage_policy().batch_capacity(0, 0, 0)?;
    db.batch(empty_capacity, PersistMode::Buffer)?.commit()?;

    let requested = u64::MAX;
    let error = expect_error(
        db.storage_policy().batch_capacity(requested, 0, 0),
        "an arithmetic-extreme capacity must deny before batch allocation",
    );
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource: StorageResource::AtomicBatchRecords,
            requested,
            limit: 0,
        },
        error.class()
    );
    assert_eq!(None, error.commit_state());
    Ok(())
}

#[test]
fn direct_records_validate_format_then_decoded_extent_without_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(4, 1_024, 1_024, 3))?;
    let tree = db.create_keyspace("items")?;
    let sequence = test_faults::next_sequence_number(&db);

    let error = tree
        .insert(b"", b"oversized")
        .expect_err("empty keys are structurally invalid before resource classification");
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    let oversized_key = vec![0_u8; usize::from(u16::MAX) + 1];
    let error = tree
        .insert(&oversized_key, b"")
        .expect_err("format-invalid keys precede the tighter decoded ceiling");
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    let error = tree
        .insert(b"k", b"abc")
        .expect_err("one-over decoded input must be denied");
    assert_limit(error, StorageResource::DecodedJournalRecordBytes, 4, 3);
    assert_eq!(sequence, test_faults::next_sequence_number(&db));
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    db.health()?;

    tree.insert(b"k", b"ab")?;
    assert_charge(test_faults::logical_memtable_charge(&db), 3, 1);
    Ok(())
}

#[test]
fn batch_count_and_decoded_denials_leave_retained_state_unchanged() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(2, 8, 8, 4))?;
    let left = db.create_keyspace("left")?;
    let right = db.create_keyspace("right")?;

    let exact_capacity = db.storage_policy().batch_capacity(2, 8, 8)?;
    let exact = db.batch(exact_capacity, PersistMode::Buffer)?;
    assert!(exact.is_empty());
    let incompatible_capacity = policy(3, 8, 8, 4).batch_capacity(3, 8, 8)?;
    let error = expect_error(
        db.batch(incompatible_capacity, PersistMode::Buffer),
        "one-over preallocation must deny before allocation",
    );
    assert_limit(error, StorageResource::AtomicBatchRecords, 3, 2);

    let capacity = db.storage_policy().batch_capacity(2, 8, 8)?;
    let mut batch = db.batch(capacity, PersistMode::Buffer)?;
    batch.insert(&left, support::owned(b"a"), support::owned(b"123"))?;
    let error = batch
        .insert(&left, support::owned(b"bb"), support::owned(b"123"))
        .expect_err("decoded denial must not append an item");
    assert_limit(error, StorageResource::DecodedJournalRecordBytes, 5, 4);
    assert_eq!(1, batch.len());

    batch.remove(&right, support::owned(b"z"))?;
    let error = batch
        .remove(&right, support::owned(b"y"))
        .expect_err("one-over record count must not append an item");
    assert_limit(error, StorageResource::AtomicBatchRecords, 3, 2);
    assert_eq!(2, batch.len());

    batch.commit()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 5, 2);
    Ok(())
}

#[test]
fn aggregate_key_and_value_limits_deny_before_batch_growth() -> fjall::Result<()> {
    let key_folder = tempfile::tempdir()?;
    let key_db = create(&key_folder, policy(2, 3, 8, 8))?;
    let keyspace = key_db.create_keyspace("items")?;
    let key_capacity = key_db.storage_policy().batch_capacity(2, 3, 8)?;
    let mut key_limited = key_db.batch(key_capacity, PersistMode::Buffer)?;
    key_limited.insert(&keyspace, support::owned(b"abc"), support::owned(b""))?;
    let error = key_limited
        .insert(&keyspace, support::owned(b"d"), support::owned(b""))
        .expect_err("aggregate key bytes should deny before append");
    assert_limit(error, StorageResource::AtomicBatchEncodedKeyBytes, 4, 3);
    assert_eq!(1, key_limited.len());
    assert_charge(test_faults::logical_memtable_charge(&key_db), 0, 0);

    let value_folder = tempfile::tempdir()?;
    let value_db = create(&value_folder, policy(2, 2, 3, 8))?;
    let keyspace = value_db.create_keyspace("items")?;
    let value_capacity = value_db.storage_policy().batch_capacity(2, 2, 3)?;
    let mut value_limited = value_db.batch(value_capacity, PersistMode::Buffer)?;
    value_limited.insert(&keyspace, support::owned(b"a"), support::owned(b"xyz"))?;
    let error = value_limited
        .insert(&keyspace, support::owned(b"b"), support::owned(b"q"))
        .expect_err("aggregate value bytes should deny before append");
    assert_limit(error, StorageResource::AtomicBatchEncodedValueBytes, 4, 3);
    assert_eq!(1, value_limited.len());
    assert_charge(test_faults::logical_memtable_charge(&value_db), 0, 0);
    Ok(())
}

#[test]
fn repeated_key_inserts_remain_distinct_atomic_records() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(1, 16, 16, 16))?;
    let tree = db.create_keyspace("items")?;
    let capacity = db.storage_policy().batch_capacity(1, 16, 16)?;
    let mut batch = db.batch(capacity, PersistMode::Buffer)?;

    batch.insert(&tree, support::owned(b"key"), support::owned(b"first"))?;
    let error = batch
        .insert(&tree, support::owned(b"key"), support::owned(b"second"))
        .expect_err("an owned-batch replacement is a second durable record");
    assert_limit(error, StorageResource::AtomicBatchRecords, 2, 1);
    assert_eq!(1, batch.len());
    batch.commit()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 8, 1);
    Ok(())
}
