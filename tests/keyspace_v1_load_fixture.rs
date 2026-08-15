mod support;

use fjall::{CommitState, Config, Database, ErrorClass};
use test_log::test;

#[test]
fn db_load_v1() -> fjall::Result<()> {
    let folder = std::path::absolute("test_fixture/v1_keyspace")?;

    let error = match Database::recover(Config::new(support::storage_policy(), &folder)?) {
        Ok(_) => panic!("the V1 fixture should not open"),
        Err(error) => error,
    };

    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    Ok(())
}

#[test]
fn db_load_v1_corrupt_journal() -> fjall::Result<()> {
    let folder = std::path::absolute("test_fixture/v1_keyspace_corrupt_journal")?;

    let error = match Database::recover(Config::new(support::storage_policy(), &folder)?) {
        Ok(_) => panic!("the corrupt V1 fixture should not open"),
        Err(error) => error,
    };

    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    Ok(())
}
