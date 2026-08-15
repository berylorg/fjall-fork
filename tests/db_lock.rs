mod support;

use fjall::{CommitState, Config, Database, ErrorClass};
use test_log::test;

#[test]
fn db_lock() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    let db = Database::create(Config::new(support::storage_policy(), folder.path())?)?;
    let tree = db.create_keyspace("default")?;

    tree.insert("asd", "def")?;
    tree.insert("efg", "hgf")?;
    tree.insert("hij", "wer")?;

    drop(db);

    let error = match Database::recover(Config::new(support::storage_policy(), folder.path())?) {
        Ok(_) => panic!("a second opener should observe the live database lock"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(error.to_string().contains("Locked"));

    Ok(())
}
