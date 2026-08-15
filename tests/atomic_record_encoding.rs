#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    test_faults, CommitState, Config, Database, Error, ErrorClass, JournalAppendFootprint,
    PersistMode, StoragePolicy, StorageResource,
};

const ITEM_FIXED_BYTES: u64 = 21;
const BLOCK_BYTES: u32 = 4 * 1_024 * 1_024;

fn policy(records: u32, encoded_bytes: u64, decoded_bytes: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: BLOCK_BYTES,
        block_decoded_bytes: BLOCK_BYTES,
        value_encoded_bytes: BLOCK_BYTES,
        value_decoded_bytes: BLOCK_BYTES,
        merge_sources: 64,
        application_keyspaces: 8,
        journal_files: 8,
        batch_records: records,
        journal_encoded_bytes: encoded_bytes,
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
fn small_record_encoded_denial_precedes_reservation_and_journal_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(2, 25, 5))?;
    let tree = db.create_keyspace("items")?;
    let position = test_faults::active_journal_position(&db)?;
    let physical = test_faults::physical_memtable_charge(&db);

    let error = tree
        .insert(b"k", b"abcd")
        .expect_err("a 26-byte encoded record must exceed a 25-byte ceiling");
    assert_limit(error, StorageResource::EncodedJournalRecordBytes, 26, 25);
    assert_eq!(position, test_faults::active_journal_position(&db)?);
    assert_eq!(physical, test_faults::physical_memtable_charge(&db));
    db.health()?;

    tree.insert(b"k", b"abc")?;
    assert!(test_faults::active_journal_position(&db)? > position);
    assert_charge(test_faults::logical_memtable_charge(&db), 4, 1);
    Ok(())
}

#[test]
fn whole_batch_is_preflighted_before_any_record_is_written() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(2, 25, 8))?;
    let tree = db.create_keyspace("items")?;
    let position = test_faults::active_journal_position(&db)?;
    let physical = test_faults::physical_memtable_charge(&db);
    let mut batch = support::write_batch(&db, 2, 2, 6, PersistMode::Buffer)?;
    batch.insert(&tree, support::owned(b"a"), support::owned(b"b"))?;
    batch.insert(&tree, support::owned(b"b"), support::owned(b"abcde"))?;

    let error = batch
        .commit()
        .expect_err("the second record must deny the complete batch before Start");
    assert_limit(error, StorageResource::EncodedJournalRecordBytes, 27, 25);
    assert_eq!(position, test_faults::active_journal_position(&db)?);
    assert_eq!(physical, test_faults::physical_memtable_charge(&db));
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    db.health()?;
    tree.insert(b"a", b"b")?;
    Ok(())
}

#[test]
fn clear_obeys_record_count_and_fixed_encoded_extent() -> fjall::Result<()> {
    let count_folder = tempfile::tempdir()?;
    let count_db = create(&count_folder, policy(0, 64, 64))?;
    let count_tree = count_db.create_keyspace("items")?;
    let error = count_tree
        .clear()
        .expect_err("Clear is one atomic journal record");
    assert_limit(error, StorageResource::AtomicBatchRecords, 1, 0);
    count_db.health()?;

    let encoded_folder = tempfile::tempdir()?;
    let encoded_db = create(&encoded_folder, policy(1, 8, 64))?;
    let encoded_tree = encoded_db.create_keyspace("items")?;
    let position = test_faults::active_journal_position(&encoded_db)?;
    let error = encoded_tree
        .clear()
        .expect_err("Clear's fixed nine-byte record must be admitted");
    assert_limit(error, StorageResource::EncodedJournalRecordBytes, 9, 8);
    assert_eq!(position, test_faults::active_journal_position(&encoded_db)?);
    encoded_db.health()?;
    Ok(())
}

#[test]
fn plain_and_clear_retain_only_their_admitted_record_workspaces() -> fjall::Result<()> {
    let plain_folder = tempfile::tempdir()?;
    let plain_limit = ITEM_FIXED_BYTES + 2;
    let plain_db = create(&plain_folder, policy(1, plain_limit, 2))?;
    let plain_tree = plain_db.create_keyspace("items")?;
    plain_tree.insert(b"k", b"v")?;
    let (plain_len, plain_capacity) = test_faults::active_journal_record_workspace(&plain_db);
    assert_eq!(0, plain_len);
    assert!(plain_capacity <= plain_limit as usize);

    let clear_folder = tempfile::tempdir()?;
    let clear_limit = 9;
    let clear_db = create(&clear_folder, policy(1, clear_limit, 64))?;
    let clear_tree = clear_db.create_keyspace("items")?;
    clear_tree.clear()?;
    let (clear_len, clear_capacity) = test_faults::active_journal_record_workspace(&clear_db);
    assert_eq!(0, clear_len);
    assert!(clear_capacity <= clear_limit as usize);
    Ok(())
}

#[test]
fn recovered_active_journal_preserves_atomic_record_limits() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy(1, 23, 8);

    {
        let db = create(&folder, storage_policy)?;
        let tree = db.create_keyspace("items")?;
        tree.insert(b"k", b"v")?;
    }

    let db = recover(&folder, storage_policy)?;
    let tree = db.open_keyspace("items")?;
    let position = test_faults::active_journal_position(&db)?;
    let before = test_faults::logical_memtable_charge(&db);
    let error = tree
        .insert(b"k", b"vv")
        .expect_err("the recovered active writer must retain its 23-byte record ceiling");
    assert_limit(error, StorageResource::EncodedJournalRecordBytes, 24, 23);
    assert_eq!(position, test_faults::active_journal_position(&db)?);
    assert_eq!(before, test_faults::logical_memtable_charge(&db));
    db.health()?;
    tree.insert(b"k", b"w")?;
    Ok(())
}

#[test]
fn batch_journal_failure_is_not_discarded_or_published() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy(2, 64, 16);
    let db = create(&folder, storage_policy)?;
    let tree = db.create_keyspace("items")?;
    let position = test_faults::active_journal_position(&db)?;
    let physical = test_faults::physical_memtable_charge(&db);
    let mut batch = support::write_batch(&db, 1, 1, 1, PersistMode::Buffer)?;
    batch.insert(&tree, support::owned(b"k"), support::owned(b"v"))?;

    let fault = test_faults::fail_next_journal_write();
    let error = batch
        .commit()
        .expect_err("the injected journal failure must escape batch commit");
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    drop(fault);
    assert_eq!(position, test_faults::active_journal_position(&db)?);
    assert_eq!(physical, test_faults::physical_memtable_charge(&db));
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    let health = db
        .health()
        .expect_err("the database must remain poisoned after the journal failure");
    assert_eq!(ErrorClass::Poisoned, health.class());
    assert_eq!(Some(CommitState::Indeterminate), health.commit_state());
    drop(tree);
    drop(db);

    let db = recover(&folder, storage_policy)?;
    let _tree = db.open_keyspace("items")?;
    db.health()?;
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    Ok(())
}

#[cfg(feature = "lz4")]
fn incompressible_bytes(len: usize) -> Vec<u8> {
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

#[cfg(feature = "lz4")]
#[test]
fn fixed_lz4_exact_and_one_over_use_the_complete_encoded_record() -> fjall::Result<()> {
    let value = vec![b'a'; 8 * 1_024];
    let encoded_value = lz4_flex::block::compress(&value);
    let exact = ITEM_FIXED_BYTES + 1 + encoded_value.len() as u64;

    let exact_folder = tempfile::tempdir()?;
    let exact_db = create(&exact_folder, policy(1, exact, value.len() as u64 + 1))?;
    let exact_tree = exact_db.create_keyspace("items")?;
    exact_tree.insert(b"k", &value)?;
    assert_charge(
        test_faults::logical_memtable_charge(&exact_db),
        value.len() as u64 + 1,
        1,
    );

    let denied_folder = tempfile::tempdir()?;
    let denied_db = create(&denied_folder, policy(1, exact - 1, value.len() as u64 + 1))?;
    let denied_tree = denied_db.create_keyspace("items")?;
    let position = test_faults::active_journal_position(&denied_db)?;
    let physical = test_faults::physical_memtable_charge(&denied_db);
    let error = denied_tree
        .insert(b"k", &value)
        .expect_err("one byte below the fixed LZ4 item extent must deny");
    assert_limit(
        error,
        StorageResource::EncodedJournalRecordBytes,
        exact,
        exact - 1,
    );
    assert_eq!(position, test_faults::active_journal_position(&denied_db)?);
    assert_eq!(physical, test_faults::physical_memtable_charge(&denied_db));
    denied_db.health()?;
    denied_tree.insert(b"k", b"ok")?;
    Ok(())
}

#[cfg(feature = "lz4")]
#[test]
fn incompressible_lz4_record_uses_one_checked_workspace() -> fjall::Result<()> {
    let value = incompressible_bytes(8 * 1_024);
    let encoded_value = lz4_flex::block::compress(&value);
    let exact = ITEM_FIXED_BYTES + 1 + encoded_value.len() as u64;
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(1, exact, value.len() as u64 + 1))?;
    let tree = db.create_keyspace("items")?;

    tree.insert(b"k", &value)?;
    assert_charge(
        test_faults::logical_memtable_charge(&db),
        value.len() as u64 + 1,
        1,
    );
    let (logical_len, retained_capacity) = test_faults::active_journal_record_workspace(&db);
    assert_eq!(0, logical_len);
    assert!(retained_capacity <= exact as usize);
    Ok(())
}

#[cfg(feature = "lz4")]
#[test]
fn expanding_lz4_output_falls_back_to_plain_and_footprint_bounds_append() -> fjall::Result<()> {
    let value = incompressible_bytes(8 * 1_024);
    assert!(lz4_flex::block::compress(&value).len() > value.len());

    let plain_record_bytes = ITEM_FIXED_BYTES + 1 + value.len() as u64;
    let folder = tempfile::tempdir()?;
    let db = create(
        &folder,
        policy(1, plain_record_bytes, value.len() as u64 + 1),
    )?;
    let tree = db.create_keyspace("items")?;
    let before = test_faults::active_journal_position(&db)?;
    let footprint = JournalAppendFootprint::try_from_batch_totals(1, 1, value.len() as u64)?;

    tree.insert(b"k", &value)?;
    db.persist(PersistMode::Buffer)?;

    let after = test_faults::active_journal_position(&db)?;
    let bytes = std::fs::read(folder.path().join("0.jnl"))?;
    assert_eq!(
        0, bytes[15],
        "the journal item must retain plain compression"
    );
    assert!(after - before <= footprint.max_encoded_bytes());
    assert_eq!(footprint.max_encoded_bytes(), after - before);
    Ok(())
}

#[cfg(all(feature = "lz4", target_pointer_width = "64"))]
#[test]
fn lz4_representability_uses_the_exact_extent_not_the_decoded_worst_case() {
    let decoded_len = 3_904_515_706_usize;
    assert!(
        u32::try_from(lz4_flex::block::get_maximum_output_size(decoded_len)).is_err(),
        "this decoded length must have an unrepresentable LZ4 worst case"
    );

    assert!(test_faults::lz4_encoded_extent_is_representable(u64::from(
        u32::MAX
    )));
    assert!(!test_faults::lz4_encoded_extent_is_representable(
        u64::from(u32::MAX) + 1
    ));
}

#[cfg(feature = "lz4")]
#[test]
fn denied_lz4_record_retains_only_the_policy_bounded_workspace() -> fjall::Result<()> {
    let value = incompressible_bytes(256 * 1_024);
    let encoded_value = lz4_flex::block::compress(&value);
    let exact = ITEM_FIXED_BYTES + 1 + encoded_value.len() as u64;
    let encoded_limit = 64;
    let folder = tempfile::tempdir()?;
    let db = create(&folder, policy(1, encoded_limit, value.len() as u64 + 1))?;
    let tree = db.create_keyspace("items")?;

    let error = tree
        .insert(b"k", &value)
        .expect_err("the encoded record must exceed the bounded output workspace");
    assert_limit(
        error,
        StorageResource::EncodedJournalRecordBytes,
        exact,
        encoded_limit,
    );

    let (logical_len, retained_capacity) = test_faults::active_journal_record_workspace(&db);
    assert_eq!(0, logical_len);
    assert!(retained_capacity <= encoded_limit as usize);
    assert!(retained_capacity < value.len());
    assert_charge(test_faults::logical_memtable_charge(&db), 0, 0);
    db.health()?;
    tree.insert(b"k", b"ok")?;
    Ok(())
}
