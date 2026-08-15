// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, PersistMode};
use std::path::{Path, PathBuf};
use test_log::test;

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(support::storage_policy(), path)
}

fn create(path: &Path) -> fjall::Result<Database> {
    Database::create(config(path)?)
}

fn recover(path: &Path) -> fjall::Result<Database> {
    Database::recover(config(path)?)
}

fn expect_error<T>(result: fjall::Result<T>, message: &str) -> Error {
    match result {
        Ok(_) => panic!("{message}"),
        Err(error) => error,
    }
}

#[test]
fn config_rejects_relative_path_without_filesystem_access() -> fjall::Result<()> {
    let relative = PathBuf::from(format!("fjall-relative-lifecycle-{}", nanoid::nanoid!()));
    assert!(!relative.try_exists()?);

    let error = match Config::new(support::storage_policy(), &relative) {
        Ok(_) => panic!("relative database path must be rejected"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Configuration, error.class());
    assert_eq!(None, error.commit_state());
    assert!(!relative.try_exists()?);

    Ok(())
}

#[test]
fn create_and_recover_are_exact_lifecycle_modes() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let fresh = folder.path().join("fresh");

    let error = expect_error(
        recover(&fresh),
        "recovery must not initialize a missing target",
    );
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(!fresh.try_exists()?);

    let database = create(&fresh)?;
    let error = expect_error(
        create(&fresh),
        "fresh creation must reject a versioned database",
    );
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    drop(database);

    let recovered = recover(&fresh)?;
    drop(recovered);

    let error = expect_error(
        create(&fresh),
        "fresh creation must still reject an existing unlocked database",
    );
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());

    Ok(())
}

#[test]
fn admitted_fresh_and_foreign_roots_are_not_reclassified() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let admitted_fresh = folder.path().join("admitted-fresh");
    std::fs::create_dir(&admitted_fresh)?;
    std::fs::write(admitted_fresh.join(".DS_Store"), b"preserve")?;

    let error = expect_error(
        recover(&admitted_fresh),
        "recovery must reject an admitted-fresh target",
    );
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(
        b"preserve",
        std::fs::read(admitted_fresh.join(".DS_Store"))?.as_slice()
    );

    let foreign = folder.path().join("foreign");
    std::fs::create_dir(&foreign)?;
    std::fs::write(foreign.join("foreign-entry"), b"preserve")?;

    let create_error = expect_error(
        create(&foreign),
        "creation must reject foreign versionless inventory",
    );
    assert_eq!(ErrorClass::Other, create_error.class());
    assert_eq!(Some(CommitState::NotCommitted), create_error.commit_state());
    let recover_error = expect_error(
        recover(&foreign),
        "recovery must reject foreign versionless inventory",
    );
    assert_eq!(ErrorClass::Other, recover_error.class());
    assert_eq!(
        Some(CommitState::NotCommitted),
        recover_error.commit_state()
    );
    assert_eq!(
        ["foreign-entry"],
        std::fs::read_dir(&foreign)?
            .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
            .collect::<std::io::Result<Vec<_>>>()?
            .as_slice()
    );

    Ok(())
}

#[test]
fn malformed_version_marker_is_rejected_without_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let marker = folder.path().join("version");
    std::fs::write(&marker, b"bad")?;

    let error = expect_error(
        recover(folder.path()),
        "recovery must reject a malformed version marker",
    );
    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(b"bad", std::fs::read(&marker)?.as_slice());
    assert_eq!(1, std::fs::read_dir(folder.path())?.count());

    Ok(())
}

#[test]
fn keyspace_lifecycle_is_split_and_fallible() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path())?;

    assert!(!database.keyspace_exists("items")?);
    let missing = expect_error(
        database.open_keyspace("items"),
        "opening a missing keyspace should fail",
    );
    assert_eq!(ErrorClass::Other, missing.class());
    assert_eq!(None, missing.commit_state());

    let created = database.create_keyspace("items")?;
    assert!(database.keyspace_exists("items")?);
    let opened = database.open_keyspace("items")?;
    assert!(created == opened);
    let duplicate = expect_error(
        database.create_keyspace("items"),
        "duplicate creation should fail",
    );
    assert_eq!(ErrorClass::Other, duplicate.class());
    assert_eq!(Some(CommitState::NotCommitted), duplicate.commit_state());

    let too_long = "x".repeat(256);
    for invalid in ["", too_long.as_str()] {
        let create_error = expect_error(
            database.create_keyspace(invalid),
            "invalid keyspace creation should fail",
        );
        assert_eq!(ErrorClass::Other, create_error.class());
        assert_eq!(Some(CommitState::NotCommitted), create_error.commit_state());

        let open_error = expect_error(
            database.open_keyspace(invalid),
            "invalid keyspace open should fail",
        );
        assert_eq!(ErrorClass::Other, open_error.class());
        assert_eq!(None, open_error.commit_state());

        let exists_error = database
            .keyspace_exists(invalid)
            .expect_err("invalid keyspace existence check should fail");
        assert_eq!(ErrorClass::Other, exists_error.class());
        assert_eq!(None, exists_error.commit_state());
    }

    Ok(())
}

#[test]
fn keyspace_equality_and_mutation_reject_foreign_identity() -> fjall::Result<()> {
    let left_folder = tempfile::tempdir()?;
    let right_folder = tempfile::tempdir()?;
    let left = create(left_folder.path())?;
    let right = create(right_folder.path())?;
    let left_items = left.create_keyspace("items")?;
    let right_items = right.create_keyspace("items")?;

    assert!(left_items != right_items);
    let mut batch = support::write_batch(&left, 1, 7, 5, PersistMode::Buffer)?;
    let foreign = batch
        .insert(
            &right_items,
            support::owned(b"foreign"),
            support::owned(b"value"),
        )
        .expect_err("a foreign keyspace must be rejected");
    assert_eq!(ErrorClass::KeyspaceIdentity, foreign.class());

    Ok(())
}

#[test]
fn dropping_database_invalidates_retained_keyspace_before_recovery() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path())?;
    let stale = database.create_keyspace("items")?;
    drop(database);

    let stale_error = match stale.insert(b"old", b"value") {
        Ok(()) => panic!("a retained keyspace must not mutate after its database is dropped"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::KeyspaceIdentity, stale_error.class());
    assert_eq!(Some(CommitState::NotCommitted), stale_error.commit_state());
    drop(stale);

    let recovered = recover(folder.path())?;
    let _current = recovered.open_keyspace("items")?;

    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn recovery_owns_a_fresh_cold_cache() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path())?;
    let stale = database.create_keyspace("items")?;
    let original_cache = fjall::test_faults::cache_identity(&database);
    let original_generation = fjall::test_faults::database_identity(&database);
    let original_memtable_owner = fjall::test_faults::memtable_residency(&database);
    drop(database);
    drop(stale);
    assert_eq!(0, original_memtable_owner.current_charge().record_slots());

    let (recovered, initial_cache_size) =
        fjall::test_faults::recover_with_initial_cache_size(config(folder.path())?)?;
    let recovered_cache = fjall::test_faults::cache_identity(&recovered);
    let recovered_generation = fjall::test_faults::database_identity(&recovered);
    assert!(original_cache != recovered_cache);
    assert!(original_generation != recovered_generation);
    assert_eq!(0, initial_cache_size);
    let recovered_items = recovered.open_keyspace("items")?;
    recovered_items.insert(b"new-generation", b"value")?;
    assert_eq!(0, original_memtable_owner.current_charge().record_slots());
    assert!(
        fjall::test_faults::physical_memtable_charge(&recovered).record_slots() > 0,
        "the recovered generation must own its admitted memtable records",
    );
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn lock_identity_error_cleans_the_fresh_candidate() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().join("database");
    let fault = fjall::test_faults::fail_fresh_creation_at(
        fjall::test_faults::FreshCreationFault::LockIdentityBinding,
        1,
    );

    let error = expect_error(
        create(&root),
        "lock identity failure must abort fresh creation",
    );
    assert!(matches!(error.class(), ErrorClass::Io(_)));
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(!root.try_exists()?);
    drop(fault);

    drop(create(&root)?);
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn keyspace_administration_is_serialized() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let database = create(folder.path())?;
    let pause = fjall::test_faults::arm_catalog_publication_permit_pause();

    let creator_database = database.clone();
    let (creator_sender, creator_receiver) = std::sync::mpsc::sync_channel(1);
    let creator = std::thread::spawn(move || {
        let _ = creator_sender.send(creator_database.create_keyspace("items"));
    });
    assert!(pause.wait_until_reached());

    let observer_database = database.clone();
    let (started_sender, started_receiver) = std::sync::mpsc::sync_channel(1);
    let (observer_sender, observer_receiver) = std::sync::mpsc::sync_channel(1);
    let observer = std::thread::spawn(move || {
        let _ = started_sender.send(());
        let _ = observer_sender.send(observer_database.keyspace_exists("items"));
    });
    started_receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("observer should start");
    assert!(matches!(
        observer_receiver.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));

    pause.release();
    let created = creator_receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("creator should resume")?;
    assert!(observer_receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("observer should resume")?);
    assert!(created == database.open_keyspace("items")?);

    creator.join().expect("creator should not panic");
    observer.join().expect("observer should not panic");
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn lock_authority_rejects_an_opened_aba_replacement() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("lock");
    let original_path = folder.path().join("original");
    let replacement_path = folder.path().join("replacement");

    std::fs::File::create(&path)?;
    std::fs::rename(&path, &original_path)?;

    let replacement = std::fs::File::create(&path)?;
    replacement.try_lock().map_err(|error| match error {
        std::fs::TryLockError::Error(error) => error,
        std::fs::TryLockError::WouldBlock => std::io::Error::from(std::io::ErrorKind::WouldBlock),
    })?;
    std::fs::rename(&path, &replacement_path)?;
    std::fs::rename(&original_path, &path)?;

    assert!(!fjall::test_faults::locked_file_matches_current_path(
        replacement,
        &path,
    )?);

    Ok(())
}
