mod support;

use fjall::{
    CommitState, Config, Database, Error, ErrorClass, PersistMode, StoragePolicy, StorageResource,
};

fn policy(records: u32, key_bytes: u64, value_bytes: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        batch_records: records,
        batch_key_bytes: key_bytes,
        batch_value_bytes: value_bytes,
        journal_encoded_bytes: 1_024,
        journal_decoded_bytes: 1_024,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn create(folder: &tempfile::TempDir, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::create(Config::new(storage_policy, folder.path())?)
}

fn assert_limit(
    error: Error,
    resource: StorageResource,
    requested: u64,
    limit: u64,
    commit_state: Option<CommitState>,
) {
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource,
            requested,
            limit,
        },
        error.class()
    );
    assert_eq!(commit_state, error.commit_state());
}

fn expect_error<T>(result: fjall::Result<T>, message: &str) -> Error {
    match result {
        Ok(_) => panic!("{message}"),
        Err(error) => error,
    }
}

#[test]
fn policy_is_the_only_capacity_constructor_and_checks_each_dimension() -> fjall::Result<()> {
    let storage_policy = policy(2, 4, 5);
    let _exact = storage_policy.batch_capacity(2, 4, 5)?;

    let records = storage_policy
        .batch_capacity(3, 4, 5)
        .expect_err("one-over records must be denied by the policy");
    assert_limit(records, StorageResource::AtomicBatchRecords, 3, 2, None);

    let keys = storage_policy
        .batch_capacity(2, 5, 5)
        .expect_err("one-over key bytes must be denied by the policy");
    assert_limit(
        keys,
        StorageResource::AtomicBatchEncodedKeyBytes,
        5,
        4,
        None,
    );

    let values = storage_policy
        .batch_capacity(2, 4, 6)
        .expect_err("one-over value bytes must be denied by the policy");
    assert_limit(
        values,
        StorageResource::AtomicBatchEncodedValueBytes,
        6,
        5,
        None,
    );
    Ok(())
}

#[test]
fn database_revalidates_foreign_capacity_before_batch_construction() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(&folder, policy(2, 4, 5))?;
    let permissive = policy(3, 8, 9);

    let records = permissive.batch_capacity(3, 4, 5)?;
    let error = expect_error(
        database.batch(records, PersistMode::Buffer),
        "a one-over foreign record capacity must be rejected",
    );
    assert_limit(
        error,
        StorageResource::AtomicBatchRecords,
        3,
        2,
        Some(CommitState::NotCommitted),
    );

    let keys = permissive.batch_capacity(2, 5, 5)?;
    let error = expect_error(
        database.batch(keys, PersistMode::Buffer),
        "a one-over foreign key capacity must be rejected",
    );
    assert_limit(
        error,
        StorageResource::AtomicBatchEncodedKeyBytes,
        5,
        4,
        Some(CommitState::NotCommitted),
    );

    let values = permissive.batch_capacity(2, 4, 6)?;
    let error = expect_error(
        database.batch(values, PersistMode::Buffer),
        "a one-over foreign value capacity must be rejected",
    );
    assert_limit(
        error,
        StorageResource::AtomicBatchEncodedValueBytes,
        6,
        5,
        Some(CommitState::NotCommitted),
    );
    Ok(())
}

#[test]
fn operation_capacity_denies_before_item_growth_and_keeps_prior_items() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(&folder, policy(8, 64, 64))?;
    let keyspace = database.create_keyspace("items")?;
    let capacity = database.storage_policy().batch_capacity(2, 4, 4)?;
    let mut batch = database.batch(capacity, PersistMode::Buffer)?;

    batch.insert(&keyspace, support::owned(b"abc"), support::owned(b"xy"))?;

    let key_error = batch
        .insert(&keyspace, support::owned(b"de"), support::owned(b"z"))
        .expect_err("the operation key capacity must reject before append");
    assert_limit(
        key_error,
        StorageResource::AtomicBatchEncodedKeyBytes,
        5,
        4,
        Some(CommitState::NotCommitted),
    );
    assert_eq!(1, batch.len());

    let value_error = batch
        .insert(&keyspace, support::owned(b"d"), support::owned(b"xyz"))
        .expect_err("the operation value capacity must reject before append");
    assert_limit(
        value_error,
        StorageResource::AtomicBatchEncodedValueBytes,
        5,
        4,
        Some(CommitState::NotCommitted),
    );
    assert_eq!(1, batch.len());

    batch.insert(&keyspace, support::owned(b"d"), support::owned(b"z"))?;
    let count_error = batch
        .remove(&keyspace, support::owned(b"e"))
        .expect_err("the operation record capacity must reject before append");
    assert_limit(
        count_error,
        StorageResource::AtomicBatchRecords,
        3,
        2,
        Some(CommitState::NotCommitted),
    );
    assert_eq!(2, batch.len());
    batch.commit()?;
    Ok(())
}

#[test]
fn empty_and_dropped_batches_commit_nothing() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy(4, 32, 32);
    let database = create(&folder, storage_policy)?;
    let keyspace = database.create_keyspace("items")?;

    let empty = storage_policy.batch_capacity(0, 0, 0)?;
    database.batch(empty, PersistMode::SyncAll)?.commit()?;

    let capacity = storage_policy.batch_capacity(1, 3, 5)?;
    let mut dropped = database.batch(capacity, PersistMode::SyncAll)?;
    dropped.insert(&keyspace, support::owned(b"key"), support::owned(b"value"))?;
    drop(dropped);

    let snapshot = database.snapshot()?;
    assert!(snapshot.point(&keyspace, b"key")?.is_none());
    database.persist(PersistMode::SyncAll)?;
    drop(snapshot);
    drop(keyspace);
    drop(database);

    let recovered = Database::recover(Config::new(storage_policy, folder.path())?)?;
    let keyspace = recovered.open_keyspace("items")?;
    assert!(recovered.snapshot()?.point(&keyspace, b"key")?.is_none());
    Ok(())
}

#[test]
fn buffer_batch_then_explicit_syncall_recovers_atomically() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy(2, 16, 16);
    let database = create(&folder, storage_policy)?;
    let left = database.create_keyspace("left")?;
    let right = database.create_keyspace("right")?;
    let capacity = storage_policy.batch_capacity(2, 2, 6)?;
    let mut batch = database.batch(capacity, PersistMode::Buffer)?;
    batch.insert(&left, support::owned(b"a"), support::owned(b"one"))?;
    batch.insert(&right, support::owned(b"b"), support::owned(b"two"))?;
    batch.commit()?;

    let snapshot = database.snapshot()?;
    assert_eq!(
        b"one",
        snapshot
            .point(&left, b"a")?
            .expect("left record should be visible")
            .acquire()?
            .value()
    );
    assert_eq!(
        b"two",
        snapshot
            .point(&right, b"b")?
            .expect("right record should be visible")
            .acquire()?
            .value()
    );
    drop(snapshot);

    database.persist(PersistMode::SyncAll)?;
    drop(left);
    drop(right);
    drop(database);

    let recovered = Database::recover(Config::new(storage_policy, folder.path())?)?;
    let left = recovered.open_keyspace("left")?;
    let right = recovered.open_keyspace("right")?;
    let snapshot = recovered.snapshot()?;
    assert_eq!(
        b"one",
        snapshot
            .point(&left, b"a")?
            .expect("left record should recover")
            .acquire()?
            .value()
    );
    assert_eq!(
        b"two",
        snapshot
            .point(&right, b"b")?
            .expect("right record should recover")
            .acquire()?
            .value()
    );
    Ok(())
}
