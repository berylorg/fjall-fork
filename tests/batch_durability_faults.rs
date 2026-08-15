#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    test_faults, CommitState, Config, Database, ErrorClass, Keyspace, PersistMode, StoragePolicy,
};

fn policy() -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        batch_records: 8,
        batch_key_bytes: 64,
        batch_value_bytes: 64,
        journal_encoded_bytes: 1_024,
        journal_decoded_bytes: 1_024,
        memtable_payload_bytes: 1_024,
        memtable_records: 32,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn create(folder: &tempfile::TempDir, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::create(Config::new(storage_policy, folder.path())?)
}

fn recover(folder: &tempfile::TempDir, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::recover(Config::new(storage_policy, folder.path())?)
}

fn two_record_batch(
    database: &Database,
    keyspace: &Keyspace,
    durability: PersistMode,
) -> fjall::Result<fjall::WriteBatch> {
    let capacity = database.storage_policy().batch_capacity(2, 2, 6)?;
    let mut batch = database.batch(capacity, durability)?;
    batch.insert(keyspace, support::owned(b"a"), support::owned(b"one"))?;
    batch.insert(keyspace, support::owned(b"b"), support::owned(b"two"))?;
    Ok(batch)
}

fn assert_visible(
    database: &Database,
    keyspace: &Keyspace,
    key: &[u8],
    expected: Option<&[u8]>,
) -> fjall::Result<()> {
    let snapshot = database.snapshot()?;
    let actual = match snapshot.point(keyspace, key)? {
        Some(point) => Some(point.acquire()?.value().to_vec()),
        None => None,
    };
    assert_eq!(expected.map(<[u8]>::to_vec), actual);
    Ok(())
}

fn assert_pair_absent(database: &Database, keyspace: &Keyspace) -> fjall::Result<()> {
    assert_visible(database, keyspace, b"a", None)?;
    assert_visible(database, keyspace, b"b", None)
}

fn assert_pair_present(database: &Database, keyspace: &Keyspace) -> fjall::Result<()> {
    assert_visible(database, keyspace, b"a", Some(b"one"))?;
    assert_visible(database, keyspace, b"b", Some(b"two"))
}

#[test]
fn batch_adopts_exact_backing_and_never_grows_declared_item_storage() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(&folder, policy())?;
    let keyspace = database.create_keyspace("items")?;
    let capacity = database.storage_policy().batch_capacity(2, 16, 16)?;
    let mut batch = database.batch(capacity, PersistMode::Buffer)?;
    let (_, initial_slots) = test_faults::batch_item_storage(&batch);
    assert!(initial_slots >= 2);

    let key = Vec::from(&b"owned-key"[..]).into_boxed_slice();
    let value = Vec::from(&b"owned-value"[..]).into_boxed_slice();
    let key_address = key.as_ptr() as usize;
    let value_address = value.as_ptr() as usize;
    batch.insert(&keyspace, key, value)?;

    let retained = test_faults::batch_backing(&batch, 0).expect("the item should be retained");
    assert_eq!(key_address, retained.key_address);
    assert_eq!(value_address, retained.value_address);
    assert_eq!(b"owned-key".len(), retained.key_len);
    assert_eq!(b"owned-value".len(), retained.value_len);
    assert_eq!((1, initial_slots), test_faults::batch_item_storage(&batch));
    drop(batch);
    assert_visible(&database, &keyspace, b"owned-key", None)?;
    Ok(())
}

#[test]
fn retained_batch_revalidates_stale_keyspace_inside_journal_boundary() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(&folder, policy())?;
    let keyspace = database.create_keyspace("items")?;
    let journal_position = test_faults::active_journal_position(&database)?;
    let physical = test_faults::physical_memtable_charge(&database);
    let capacity = database.storage_policy().batch_capacity(1, 3, 5)?;
    let mut batch = database.batch(capacity, PersistMode::Buffer)?;
    batch.insert(&keyspace, support::owned(b"key"), support::owned(b"value"))?;

    test_faults::detach_live_keyspace(&database, &keyspace)?;
    let error = batch
        .commit()
        .expect_err("inside-journal identity revalidation must reject the stale handle");
    assert_eq!(ErrorClass::KeyspaceIdentity, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(
        journal_position,
        test_faults::active_journal_position(&database)?
    );
    assert_eq!(physical, test_faults::physical_memtable_charge(&database));
    database.health()?;
    Ok(())
}

fn run_journal_cut(
    point: test_faults::BatchJournalFaultPoint,
    should_recover: bool,
) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy();
    let database = create(&folder, storage_policy)?;
    let keyspace = database.create_keyspace("items")?;
    let batch = two_record_batch(&database, &keyspace, PersistMode::Buffer)?;
    let fault = test_faults::fail_batch_journal_write_at(point);
    let error = batch
        .commit()
        .expect_err("the selected journal cut must fail the batch");
    assert_eq!(ErrorClass::Io(std::io::ErrorKind::WriteZero), error.class());
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    assert_pair_absent(&database, &keyspace)?;
    let health = database
        .health()
        .expect_err("a journal write failure must poison live mutation state");
    assert_eq!(ErrorClass::Poisoned, health.class());
    drop(fault);
    drop(keyspace);
    drop(database);

    let recovered = recover(&folder, storage_policy)?;
    let keyspace = recovered.open_keyspace("items")?;
    if should_recover {
        assert_pair_present(&recovered, &keyspace)?;
    } else {
        assert_pair_absent(&recovered, &keyspace)?;
    }
    recovered.health()
}

#[test]
fn incomplete_journal_prefixes_repair_without_partial_batch_recovery() -> fjall::Result<()> {
    run_journal_cut(test_faults::BatchJournalFaultPoint::AfterStart, false)?;
    run_journal_cut(
        test_faults::BatchJournalFaultPoint::AfterRecords(
            std::num::NonZeroU32::new(1).expect("one is nonzero"),
        ),
        false,
    )
}

#[test]
fn complete_journal_cut_is_indeterminate_live_but_whole_on_reopen() -> fjall::Result<()> {
    run_journal_cut(test_faults::BatchJournalFaultPoint::AfterEnd, true)
}

#[test]
fn mandatory_batch_persist_failure_preserves_io_and_recovers_whole_batch() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy();
    let database = create(&folder, storage_policy)?;
    let keyspace = database.create_keyspace("items")?;
    let batch = two_record_batch(&database, &keyspace, PersistMode::Buffer)?;
    let fault = test_faults::fail_next_journal_persist();
    let error = batch
        .commit()
        .expect_err("even Buffer batch construction must run its mandatory persist step");
    assert_eq!(
        ErrorClass::Io(std::io::ErrorKind::PermissionDenied),
        error.class()
    );
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    assert_pair_absent(&database, &keyspace)?;
    drop(fault);
    drop(keyspace);
    drop(database);

    let recovered = recover(&folder, storage_policy)?;
    let keyspace = recovered.open_keyspace("items")?;
    assert_pair_present(&recovered, &keyspace)?;
    Ok(())
}

fn run_previsible_publication_cut(applied_records: u32) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy();
    let database = create(&folder, storage_policy)?;
    let keyspace = database.create_keyspace("items")?;
    let batch = two_record_batch(&database, &keyspace, PersistMode::Buffer)?;
    let fault = test_faults::fail_batch_publication_after(applied_records);
    let error = batch
        .commit()
        .expect_err("the selected memory-publication cut must surface");
    assert_eq!(ErrorClass::Durability, error.class());
    assert_eq!(Some(CommitState::Committed), error.commit_state());
    assert_pair_absent(&database, &keyspace)?;
    let health = database
        .health()
        .expect_err("a failed memory publication must poison live mutation state");
    assert_eq!(ErrorClass::Poisoned, health.class());
    drop(fault);
    drop(keyspace);
    drop(database);

    let recovered = recover(&folder, storage_policy)?;
    let keyspace = recovered.open_keyspace("items")?;
    assert_pair_present(&recovered, &keyspace)?;
    Ok(())
}

#[test]
fn journal_authority_survives_before_during_and_previsible_publication_cuts() -> fjall::Result<()> {
    run_previsible_publication_cut(0)?;
    run_previsible_publication_cut(1)?;
    run_previsible_publication_cut(2)
}

#[test]
fn postvisible_publication_failure_keeps_live_and_recovered_batch_whole() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy();
    let database = create(&folder, storage_policy)?;
    let keyspace = database.create_keyspace("items")?;
    let batch = two_record_batch(&database, &keyspace, PersistMode::Buffer)?;
    let fault = test_faults::fail_batch_after_visible_publication();
    let error = batch
        .commit()
        .expect_err("the post-visible publication cut must surface");
    assert_eq!(ErrorClass::Durability, error.class());
    assert_eq!(Some(CommitState::Committed), error.commit_state());
    assert_pair_present(&database, &keyspace)?;
    let health = database
        .health()
        .expect_err("post-visible publication failure must poison later mutations");
    assert_eq!(ErrorClass::Poisoned, health.class());
    drop(fault);
    drop(keyspace);
    drop(database);

    let recovered = recover(&folder, storage_policy)?;
    let keyspace = recovered.open_keyspace("items")?;
    assert_pair_present(&recovered, &keyspace)?;
    Ok(())
}

#[test]
fn explicit_database_persist_failure_preserves_io_and_committed_records() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy();
    let database = create(&folder, storage_policy)?;
    let keyspace = database.create_keyspace("items")?;
    two_record_batch(&database, &keyspace, PersistMode::Buffer)?.commit()?;
    assert_pair_present(&database, &keyspace)?;

    let fault = test_faults::fail_next_journal_persist();
    let error = database
        .persist(PersistMode::SyncAll)
        .expect_err("the explicit durability barrier fault must surface");
    assert_eq!(
        ErrorClass::Io(std::io::ErrorKind::PermissionDenied),
        error.class()
    );
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    assert_pair_present(&database, &keyspace)?;
    drop(fault);
    drop(keyspace);
    drop(database);

    let recovered = recover(&folder, storage_policy)?;
    let keyspace = recovered.open_keyspace("items")?;
    assert_pair_present(&recovered, &keyspace)?;
    Ok(())
}
