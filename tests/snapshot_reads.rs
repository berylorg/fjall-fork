mod support;

use fjall::{Config, Database, ErrorClass, OwnedRange, StorageResource};
use std::ops::Bound;
use test_log::test;

fn boxed(bytes: &[u8]) -> Box<[u8]> {
    bytes.to_vec().into_boxed_slice()
}

fn range(start: Bound<Box<[u8]>>, end: Bound<Box<[u8]>>) -> fjall::Result<OwnedRange> {
    OwnedRange::new(start, end)
}

fn create(path: &std::path::Path, policy: fjall::StoragePolicy) -> fjall::Result<Database> {
    Database::create(Config::new(policy, path)?)
}

#[test]
fn point_reads_reuse_one_cross_keyspace_snapshot_across_later_writes() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path(), support::storage_policy())?;
    let left = database.create_keyspace("left")?;
    let right = database.create_keyspace("right")?;
    left.insert(b"key", b"left-old")?;
    right.insert(b"key", b"right-old")?;

    let snapshot = database.snapshot()?;
    let left_writer = left.clone();
    let right_writer = right.clone();
    let writer = std::thread::spawn(move || -> fjall::Result<()> {
        left_writer.insert(b"key", b"left-new")?;
        right_writer.remove(b"key")?;
        right_writer.insert(b"later", b"not-in-snapshot")
    });
    writer
        .join()
        .expect("the snapshot-coherence writer should not panic")?;

    let left_point = snapshot
        .point(&left, b"key")?
        .expect("the snapshot should retain the left record");
    assert_eq!(b"key", left_point.key());
    assert_eq!(8, left_point.stored_value_len());
    let left_pair = left_point.acquire()?;
    assert_eq!(b"key", left_pair.key());
    assert_eq!(b"left-old", left_pair.value());

    let right_point = snapshot
        .point(&right, b"key")?
        .expect("the snapshot should retain the right record");
    assert_eq!(9, right_point.stored_value_len());
    let right_pair = right_point.acquire()?;
    assert_eq!(b"right-old", right_pair.value());
    assert!(snapshot.point(&right, b"later")?.is_none());

    let current = database.snapshot()?;
    let current_left = current
        .point(&left, b"key")?
        .expect("the current snapshot should see the replacement")
        .acquire()?;
    assert_eq!(b"left-new", current_left.value());
    assert!(current.point(&right, b"key")?.is_none());
    assert_eq!(
        b"not-in-snapshot",
        current
            .point(&right, b"later")?
            .expect("the current snapshot should see the later insert")
            .acquire()?
            .value(),
    );
    Ok(())
}

#[test]
fn finite_cursor_preserves_bounds_and_one_record_double_ended_lending() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path(), support::storage_policy())?;
    let items = database.create_keyspace("items")?;
    for key in [b"a", b"b", b"c", b"d"] {
        items.insert(key, [key[0].to_ascii_uppercase()])?;
    }

    let snapshot = database.snapshot()?;
    let mut cursor = snapshot.cursor(
        &items,
        range(Bound::Included(boxed(b"b")), Bound::Excluded(boxed(b"d")))?,
    )?;

    {
        let current = cursor
            .next()?
            .expect("the finite range should contain its lower endpoint");
        assert_eq!(b"b", current.key());
        assert_eq!(1, current.stored_value_len());
        let pair = current.acquire()?;
        assert_eq!(b"B", pair.value());
    }
    {
        let current = cursor
            .next_back()?
            .expect("the finite range should retain its last included record");
        assert_eq!(b"c", current.key());
        let pair = current.acquire()?;
        assert_eq!(b"C", pair.value());
    }
    assert!(cursor.next()?.is_none());
    assert!(cursor.next_back()?.is_none());

    let mut empty = snapshot.cursor(
        &items,
        range(Bound::Excluded(boxed(b"b")), Bound::Included(boxed(b"b")))?,
    )?;
    assert!(empty.next()?.is_none());
    assert!(empty.next_back()?.is_none());
    Ok(())
}

#[test]
fn exhaustive_cursor_visits_every_current_storage_key_without_tombstones() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path(), support::storage_policy())?;
    let items = database.create_keyspace("items")?;
    let malformed_application_key = [0xFF, 0x00, 0xFE];
    items.insert(b"ordinary", b"old")?;
    items.insert(malformed_application_key, b"opaque")?;
    items.insert(b"removed", b"gone")?;
    items.remove(b"removed")?;

    let snapshot = database.snapshot()?;
    items.insert(b"ordinary", b"new")?;
    items.insert(b"later", b"not-visible")?;

    let mut cursor = snapshot.exhaustive(&items)?;
    let mut records = Vec::new();
    while let Some(current) = cursor.next()? {
        let pair = current.acquire()?;
        records.push((pair.key().to_vec(), pair.value().to_vec()));
    }

    assert_eq!(
        vec![
            (b"ordinary".to_vec(), b"old".to_vec()),
            (malformed_application_key.to_vec(), b"opaque".to_vec()),
        ],
        records,
    );
    Ok(())
}

#[test]
fn every_snapshot_selection_rejects_foreign_keyspaces() -> fjall::Result<()> {
    let left_folder = tempfile::tempdir()?;
    let right_folder = tempfile::tempdir()?;
    let left = create(left_folder.path(), support::storage_policy())?;
    let right = create(right_folder.path(), support::storage_policy())?;
    let left_items = left.create_keyspace("items")?;
    let right_items = right.create_keyspace("items")?;
    left_items.insert(b"key", b"value")?;
    right_items.insert(b"key", b"value")?;
    let left_snapshot = left.snapshot()?;

    let point_error = match left_snapshot.point(&right_items, b"key") {
        Ok(_) => panic!("point selection must reject a foreign keyspace"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, point_error.class());

    let cursor_error = match left_snapshot.cursor(
        &right_items,
        range(Bound::Included(boxed(b"a")), Bound::Included(boxed(b"z")))?,
    ) {
        Ok(_) => panic!("finite cursor selection must reject a foreign keyspace"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, cursor_error.class());

    let exhaustive_error = match left_snapshot.exhaustive(&right_items) {
        Ok(_) => panic!("exhaustive selection must reject a foreign keyspace"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, exhaustive_error.class());

    drop(left);
    assert_eq!(
        b"value",
        left_snapshot
            .point(&left_items, b"key")?
            .expect("the snapshot must retain its exact database generation")
            .acquire()?
            .value(),
    );

    Ok(())
}

#[test]
fn owned_ranges_reject_invalid_structure_before_cursor_construction() -> fjall::Result<()> {
    for invalid in [
        range(Bound::Unbounded, Bound::Included(boxed(b"z"))),
        range(Bound::Included(boxed(b"a")), Bound::Unbounded),
        range(
            Bound::Included(Vec::new().into_boxed_slice()),
            Bound::Included(boxed(b"z")),
        ),
        range(
            Bound::Included(boxed(b"a")),
            Bound::Excluded(Vec::new().into_boxed_slice()),
        ),
        range(Bound::Included(boxed(b"z")), Bound::Included(boxed(b"a"))),
    ] {
        let error = match invalid {
            Ok(_) => panic!("the structurally invalid owned range must be rejected"),
            Err(error) => error,
        };
        assert_eq!(ErrorClass::Other, error.class());
        assert_eq!(None, error.commit_state());
    }

    drop(range(
        Bound::Included(boxed(b"same")),
        Bound::Included(boxed(b"same")),
    )?);
    drop(range(
        Bound::Excluded(boxed(b"same")),
        Bound::Included(boxed(b"same")),
    )?);
    Ok(())
}

#[test]
fn cursor_checks_exact_endpoint_policy_before_dependency_construction() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let mut dimensions = support::StoragePolicyDimensions::STANDARD;
    dimensions.endpoint_bytes = 3;
    let database = create(folder.path(), support::storage_policy_with(dimensions))?;
    let items = database.create_keyspace("items")?;
    items.insert(b"mid", b"value")?;
    let snapshot = database.snapshot()?;

    let mut exact = snapshot.cursor(
        &items,
        range(
            Bound::Included(boxed(b"aaa")),
            Bound::Included(boxed(b"zzz")),
        )?,
    )?;
    assert_eq!(
        b"mid",
        exact
            .next()?
            .expect("the exact-ceiling range should be admitted")
            .key(),
    );

    let error = match snapshot.cursor(
        &items,
        range(
            Bound::Included(boxed(b"aaaa")),
            Bound::Included(boxed(b"zzzz")),
        )?,
    ) {
        Ok(_) => panic!("an oversized endpoint must be denied before cursor construction"),
        Err(error) => error,
    };
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource: StorageResource::EncodedRangeEndpointBytes,
            requested: 4,
            limit: 3,
        },
        error.class(),
    );
    assert_eq!(None, error.commit_state());
    Ok(())
}
