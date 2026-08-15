#![cfg(feature = "test-faults")]

mod support;

use fjall::{CommitState, Config, Database, ErrorClass, PersistMode};

#[test]
fn batch_rejects_a_keyspace_from_another_database_before_mutation() -> fjall::Result<()> {
    let left_folder = tempfile::tempdir()?;
    let right_folder = tempfile::tempdir()?;
    let left = Database::create(Config::new(support::storage_policy(), left_folder.path())?)?;
    let right = Database::create(Config::new(support::storage_policy(), right_folder.path())?)?;
    let left_tree = left.create_keyspace("items")?;
    let right_tree = right.create_keyspace("items")?;

    let mut batch = support::write_batch(&left, 1, 7, 5, PersistMode::Buffer)?;
    let error = batch
        .insert(
            &right_tree,
            support::owned(b"foreign"),
            support::owned(b"value"),
        )
        .expect_err("a batch must reject a foreign record before retaining it");

    assert_eq!(ErrorClass::KeyspaceIdentity, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(batch.is_empty());
    assert_eq!(0, fjall::test_faults::write_buffer_payload_bytes(&left));
    assert_eq!(0, fjall::test_faults::write_buffer_payload_bytes(&right));

    left_tree.insert("local", "left")?;
    right_tree.insert("local", "right")?;
    assert!(fjall::test_faults::write_buffer_payload_bytes(&left) > 0);
    assert!(fjall::test_faults::write_buffer_payload_bytes(&right) > 0);
    Ok(())
}
