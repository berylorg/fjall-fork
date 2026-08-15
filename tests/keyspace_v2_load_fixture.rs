mod support;

use fjall::{CommitState, Config, Database, ErrorClass};
use test_log::test;

#[test]
fn db_load_v2() -> fjall::Result<()> {
    let folder = std::path::absolute("test_fixture/v2_keyspace")?;

    let error = match Database::recover(Config::new(support::storage_policy(), &folder)?) {
        Ok(_) => panic!("the V2 fixture should not open"),
        Err(error) => error,
    };

    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    Ok(())
}

#[test]
fn db_load_v2_corrupt_journal() -> fjall::Result<()> {
    let folder = std::path::absolute("test_fixture/v2_keyspace_corrupt_journal")?;

    let error = match Database::recover(Config::new(support::storage_policy(), &folder)?) {
        Ok(_) => panic!("the corrupt V2 journal should not open"),
        Err(error) => error,
    };

    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    Ok(())
}
