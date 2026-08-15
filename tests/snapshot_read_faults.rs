#![cfg(feature = "test-faults")]

mod support;

use fjall::{test_faults, Config, Database, ErrorClass, OwnedRange, PersistMode};
use std::ops::Bound;
use test_log::test;

fn boxed(bytes: &[u8]) -> Box<[u8]> {
    bytes.to_vec().into_boxed_slice()
}

fn fixture() -> fjall::Result<(tempfile::TempDir, Database, fjall::Keyspace)> {
    let folder = tempfile::tempdir()?;
    let database = test_faults::create_without_maintenance_workers(Config::new(
        support::storage_policy(),
        folder.path(),
    )?)?;
    let items = database.create_keyspace("items")?;
    items.insert(b"a", b"one")?;
    items.insert(b"b", b"two")?;
    Ok((folder, database, items))
}

fn complete_range() -> fjall::Result<OwnedRange> {
    OwnedRange::new(Bound::Included(boxed(b"a")), Bound::Included(boxed(b"z")))
}

fn assert_read_io(error: &fjall::Error) {
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(None, error.commit_state());
}

#[test]
fn selection_failure_terminalizes_both_cursor_directions() -> fjall::Result<()> {
    let (_folder, database, items) = fixture()?;
    let snapshot = database.snapshot()?;
    let mut cursor = snapshot.cursor(&items, complete_range()?)?;
    let _fault = test_faults::fail_next_cursor_selection();

    let first = match cursor.next() {
        Ok(_) => panic!("the injected selection failure must surface"),
        Err(error) => error,
    };
    assert_read_io(&first);
    let reverse = match cursor.next_back() {
        Ok(_) => panic!("the reverse direction must remain terminal"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, reverse.class());
    let forward = match cursor.next() {
        Ok(_) => panic!("the forward direction must remain terminal"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, forward.class());
    database.health()
}

#[test]
fn acquisition_failure_consumes_authority_and_terminalizes_cursor() -> fjall::Result<()> {
    let (_folder, database, items) = fixture()?;
    let snapshot = database.snapshot()?;
    let mut cursor = snapshot.exhaustive(&items)?;
    let current = cursor
        .next()?
        .expect("the acquisition fixture should expose a record");
    let _fault = test_faults::fail_read_acquisition_at(1);

    let acquisition = match current.acquire() {
        Ok(_) => panic!("the injected acquisition failure must surface"),
        Err(error) => error,
    };
    assert_read_io(&acquisition);
    let reverse = match cursor.next_back() {
        Ok(_) => panic!("acquisition failure must terminalize reverse advancement"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, reverse.class());
    let forward = match cursor.next() {
        Ok(_) => panic!("acquisition failure must terminalize forward advancement"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, forward.class());
    database.health()
}

#[test]
fn point_acquisition_failure_consumes_the_exact_selection() -> fjall::Result<()> {
    let (_folder, database, items) = fixture()?;
    let snapshot = database.snapshot()?;
    let point = snapshot
        .point(&items, b"a")?
        .expect("the point fixture should expose a record");
    let _fault = test_faults::fail_read_acquisition_at(1);

    let acquisition = match point.acquire() {
        Ok(_) => panic!("the injected point acquisition failure must surface"),
        Err(error) => error,
    };
    assert_read_io(&acquisition);
    database.health()
}

#[test]
fn forgotten_pair_keeps_the_cursor_permanently_loaned() -> fjall::Result<()> {
    let (_folder, database, items) = fixture()?;
    let snapshot = database.snapshot()?;
    let mut cursor = snapshot.exhaustive(&items)?;
    let current = cursor
        .next()?
        .expect("the forgotten-pair fixture should expose a record");
    let pair = current.acquire()?;
    std::mem::forget(pair);

    let reverse = match cursor.next_back() {
        Ok(_) => panic!("a forgotten pair must retain the reverse cursor loan"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, reverse.class());
    let forward = match cursor.next() {
        Ok(_) => panic!("a forgotten pair must retain the forward cursor loan"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, forward.class());
    Ok(())
}

#[test]
fn every_snapshot_selection_rejects_a_same_generation_stale_keyspace() -> fjall::Result<()> {
    let (_folder, database, items) = fixture()?;
    let snapshot = database.snapshot()?;
    test_faults::detach_live_keyspace(&database, &items)?;

    let point = match snapshot.point(&items, b"a") {
        Ok(_) => panic!("point selection must reject the detached keyspace"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, point.class());

    let finite = match snapshot.cursor(&items, complete_range()?) {
        Ok(_) => panic!("finite cursor construction must reject the detached keyspace"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, finite.class());

    let exhaustive = match snapshot.exhaustive(&items) {
        Ok(_) => panic!("exhaustive cursor construction must reject the detached keyspace"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, exhaustive.class());
    Ok(())
}

#[test]
fn metadata_exposes_exact_and_over_caller_limits_for_inline_and_separated_values(
) -> fjall::Result<()> {
    const INLINE_CALLER_VALUE_LIMIT: u32 = 4;
    const SEPARATED_STORAGE_VALUE_LIMIT: u32 = 1_024;

    let folder = tempfile::tempdir()?;
    let mut write_dimensions = support::StoragePolicyDimensions::STANDARD;
    write_dimensions.value_encoded_bytes = 2 * SEPARATED_STORAGE_VALUE_LIMIT;
    write_dimensions.value_decoded_bytes = 2 * SEPARATED_STORAGE_VALUE_LIMIT;
    let database = Database::create(Config::new(
        support::storage_policy_with(write_dimensions),
        folder.path(),
    )?)?;

    let inline = database.create_keyspace("inline")?;
    inline.insert(b"exact", b"1234")?;
    inline.insert(b"over", b"12345")?;
    test_faults::seal_and_flush_keyspace(&inline)?;
    let separated = database.create_keyspace("separated")?;
    let separated_exact_value = vec![b'e'; SEPARATED_STORAGE_VALUE_LIMIT as usize];
    let separated_over_value = vec![b'o'; SEPARATED_STORAGE_VALUE_LIMIT as usize + 1];
    separated.insert(b"exact", &separated_exact_value)?;
    separated.insert(b"over", &separated_over_value)?;
    test_faults::seal_and_flush_keyspace(&separated)?;
    database.persist(PersistMode::SyncAll)?;
    drop(separated);
    drop(inline);
    drop(database);

    let database = Database::recover(Config::new(
        support::storage_policy_with(write_dimensions),
        folder.path(),
    )?)?;
    let inline = database.open_keyspace("inline")?;
    let separated = database.open_keyspace("separated")?;
    let inline_snapshot = database.snapshot()?;

    let inline_exact = inline_snapshot
        .point(&inline, b"exact")?
        .expect("the exact inline value should be visible");
    assert_eq!(INLINE_CALLER_VALUE_LIMIT, inline_exact.stored_value_len());
    assert_eq!(b"1234", inline_exact.acquire()?.value());

    let inline_over = inline_snapshot
        .point(&inline, b"over")?
        .expect("the over-limit inline value should expose metadata");
    assert!(inline_over.stored_value_len() > INLINE_CALLER_VALUE_LIMIT);
    drop(inline_over);

    let separated_snapshot = database.snapshot()?;

    let separated_exact = separated_snapshot
        .point(&separated, b"exact")?
        .expect("the exact separated value should be visible");
    assert_eq!(
        SEPARATED_STORAGE_VALUE_LIMIT,
        separated_exact.stored_value_len()
    );
    assert_eq!(separated_exact_value, separated_exact.acquire()?.value());

    let separated_over = separated_snapshot
        .point(&separated, b"over")?
        .expect("the over-limit separated value should expose metadata");
    assert_eq!(
        SEPARATED_STORAGE_VALUE_LIMIT + 1,
        separated_over.stored_value_len()
    );
    drop(separated_over);

    let mut cursor = separated_snapshot.cursor(&separated, complete_range()?)?;
    let exact = cursor
        .next()?
        .expect("the separated cursor should select the exact value");
    assert_eq!(b"exact", exact.key());
    drop(exact.acquire()?);
    let over = cursor
        .next()?
        .expect("the separated cursor should select the over-limit value");
    assert_eq!(b"over", over.key());
    assert_eq!(SEPARATED_STORAGE_VALUE_LIMIT + 1, over.stored_value_len());
    drop(over);
    assert!(cursor.next()?.is_none());
    assert!(cursor.next_back()?.is_none());
    database.health()
}
