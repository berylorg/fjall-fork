mod support;

use fjall::{
    CommitState, Config, Database, Error, ErrorClass, RecoveryCommitProgress, RecoveryCommitStage,
};
use std::{
    error::Error as _,
    path::{Path, PathBuf},
};
use test_log::test;

fn expect_unrecoverable<T>(result: fjall::Result<T>) {
    let error = match result {
        Ok(_) => panic!("expected unrecoverable persisted state"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(error.to_string().contains("Unrecoverable"));
}

fn expect_recovery_commit<T>(
    result: fjall::Result<T>,
    expected_stage: RecoveryCommitStage,
) -> RecoveryCommitProgress {
    let error = match result {
        Ok(_) => panic!("expected database-wide recovery commit provenance"),
        Err(error) => error,
    };
    assert_eq!(Some(expected_stage), error.recovery_stage());
    assert_eq!(ErrorClass::Integrity, error.class());
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    let progress = error
        .recovery_progress()
        .expect("recovery failure should retain its bounded progress");
    let primary = error
        .source()
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("recovery diagnostics should retain the primary Fjall error");
    assert_eq!(ErrorClass::Other, primary.class());
    assert!(primary.to_string().contains("Unrecoverable"));
    progress
}

fn config(path: &Path) -> fjall::Result<Config> {
    Config::new(support::storage_policy(), path)
}

fn create(path: &Path) -> fjall::Result<Database> {
    Database::create(config(path)?)
}

fn recover(path: &Path) -> fjall::Result<Database> {
    Database::recover(config(path)?)
}

fn populated_database(path: &Path) -> fjall::Result<PathBuf> {
    let db = create(path)?;
    let keyspace = db.create_keyspace("application")?;
    let keyspace_path = path.join("keyspaces").join("1");
    drop(keyspace);
    drop(db);
    Ok(keyspace_path)
}

#[derive(Clone, Copy)]
enum LinkKind {
    File,
    Directory,
}

#[cfg(unix)]
fn create_link(target: &Path, link: &Path, _kind: LinkKind) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(windows)]
fn create_link(target: &Path, link: &Path, kind: LinkKind) -> std::io::Result<()> {
    match kind {
        LinkKind::File => std::os::windows::fs::symlink_file(target, link),
        LinkKind::Directory => std::os::windows::fs::symlink_dir(target, link),
    }
}

#[cfg(not(any(unix, windows)))]
fn create_link(_target: &Path, _link: &Path, _kind: LinkKind) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "symlink fixtures are unsupported on this target",
    ))
}

fn create_link_or_skip(target: &Path, link: &Path, kind: LinkKind) -> std::io::Result<bool> {
    match create_link(target, link, kind) {
        Ok(()) => Ok(true),
        #[cfg(windows)]
        Err(error) if error.raw_os_error() == Some(1_314) && std::env::var_os("CI").is_none() => {
            eprintln!("skipping local Windows symlink fixture without privilege: {error}");
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

fn assert_link(path: &Path) -> std::io::Result<()> {
    assert!(std::fs::symlink_metadata(path)?.file_type().is_symlink());
    Ok(())
}

#[test]
fn absent_root_creates_while_wrong_type_root_is_rejected_unchanged() -> fjall::Result<()> {
    let holder = tempfile::tempdir()?;
    let missing = holder.path().join("missing");
    drop(create(&missing)?);
    assert!(missing.is_dir());

    let wrong = holder.path().join("wrong");
    std::fs::write(&wrong, b"ordinary file root")?;
    expect_unrecoverable(create(&wrong));
    assert_eq!(b"ordinary file root", std::fs::read(&wrong)?.as_slice());
    Ok(())
}

#[test]
fn metadata_only_versionless_root_creates_preserves_and_reopens() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let ds_store = folder.path().join(".DS_Store");
    let sidecar = folder.path().join("._finder");
    std::fs::write(&ds_store, b"desktop metadata")?;
    std::fs::write(&sidecar, b"finder metadata")?;

    drop(create(folder.path())?);
    assert_eq!(b"desktop metadata", std::fs::read(&ds_store)?.as_slice());
    assert_eq!(b"finder metadata", std::fs::read(&sidecar)?.as_slice());

    drop(recover(folder.path())?);
    assert_eq!(b"desktop metadata", std::fs::read(ds_store)?.as_slice());
    assert_eq!(b"finder metadata", std::fs::read(sidecar)?.as_slice());
    Ok(())
}

#[test]
fn foreign_versionless_inventory_is_rejected_before_creation() -> fjall::Result<()> {
    let holder = tempfile::tempdir()?;

    let file_root = holder.path().join("foreign-file");
    std::fs::create_dir(&file_root)?;
    let foreign_file = file_root.join("notes.txt");
    std::fs::write(&foreign_file, b"operator notes")?;
    expect_unrecoverable(create(&file_root));
    assert_eq!(b"operator notes", std::fs::read(&foreign_file)?.as_slice());
    assert!(!file_root.join("lock").try_exists()?);
    assert!(!file_root.join("keyspaces").try_exists()?);
    assert!(!file_root.join("0.jnl").try_exists()?);
    assert!(!file_root.join("version").try_exists()?);

    let directory_root = holder.path().join("foreign-directory");
    std::fs::create_dir(&directory_root)?;
    let foreign_directory = directory_root.join("unrelated");
    std::fs::create_dir(&foreign_directory)?;
    let canary = foreign_directory.join("canary");
    std::fs::write(&canary, b"foreign directory")?;
    expect_unrecoverable(create(&directory_root));
    assert_eq!(b"foreign directory", std::fs::read(canary)?.as_slice());
    assert!(!directory_root.join("lock").try_exists()?);
    assert!(!directory_root.join("keyspaces").try_exists()?);
    assert!(!directory_root.join("0.jnl").try_exists()?);
    assert!(!directory_root.join("version").try_exists()?);

    std::fs::remove_file(foreign_file)?;
    drop(create(&file_root)?);
    drop(recover(&file_root)?);
    Ok(())
}

#[test]
fn partial_versionless_fjall_inventory_is_rejected_unchanged() -> fjall::Result<()> {
    let holder = tempfile::tempdir()?;

    let lock_root = holder.path().join("lock");
    std::fs::create_dir(&lock_root)?;
    std::fs::write(lock_root.join("lock"), b"partial lock")?;
    expect_unrecoverable(create(&lock_root));
    assert_eq!(
        b"partial lock",
        std::fs::read(lock_root.join("lock"))?.as_slice()
    );
    assert!(!lock_root.join("keyspaces").try_exists()?);
    assert!(!lock_root.join("0.jnl").try_exists()?);
    assert!(!lock_root.join("version").try_exists()?);

    let keyspaces_root = holder.path().join("keyspaces");
    std::fs::create_dir(&keyspaces_root)?;
    let partial_keyspaces = keyspaces_root.join("keyspaces");
    std::fs::create_dir(&partial_keyspaces)?;
    let canary = partial_keyspaces.join("canary");
    std::fs::write(&canary, b"partial keyspaces")?;
    expect_unrecoverable(create(&keyspaces_root));
    assert_eq!(b"partial keyspaces", std::fs::read(canary)?.as_slice());
    assert!(!keyspaces_root.join("lock").try_exists()?);
    assert!(!keyspaces_root.join("0.jnl").try_exists()?);
    assert!(!keyspaces_root.join("version").try_exists()?);

    let journal_root = holder.path().join("journal");
    std::fs::create_dir(&journal_root)?;
    std::fs::write(journal_root.join("0.jnl"), b"partial journal")?;
    expect_unrecoverable(create(&journal_root));
    assert_eq!(
        b"partial journal",
        std::fs::read(journal_root.join("0.jnl"))?.as_slice()
    );
    assert!(!journal_root.join("lock").try_exists()?);
    assert!(!journal_root.join("keyspaces").try_exists()?);
    assert!(!journal_root.join("version").try_exists()?);
    Ok(())
}

#[test]
fn linked_database_root_is_rejected_without_following() -> fjall::Result<()> {
    let holder = tempfile::tempdir()?;
    let external = holder.path().join("external");
    populated_database(&external)?;
    let canary = external.join("canary");
    std::fs::write(&canary, b"external root canary")?;
    let linked = holder.path().join("linked");
    if !create_link_or_skip(&external, &linked, LinkKind::Directory)? {
        return Ok(());
    }

    expect_unrecoverable(create(&linked));
    assert_link(&linked)?;
    assert_eq!(b"external root canary", std::fs::read(canary)?.as_slice());
    Ok(())
}

#[test]
fn missing_and_wrong_type_keyspace_roots_are_rejected() -> fjall::Result<()> {
    let missing = tempfile::tempdir()?;
    populated_database(missing.path())?;
    std::fs::rename(
        missing.path().join("keyspaces"),
        missing.path().join("displaced-keyspaces"),
    )?;
    expect_unrecoverable(recover(missing.path()));
    assert!(missing.path().join("displaced-keyspaces").is_dir());

    let wrong = tempfile::tempdir()?;
    populated_database(wrong.path())?;
    std::fs::rename(
        wrong.path().join("keyspaces"),
        wrong.path().join("displaced-keyspaces"),
    )?;
    std::fs::write(wrong.path().join("keyspaces"), b"wrong type")?;
    expect_unrecoverable(recover(wrong.path()));
    assert_eq!(
        b"wrong type",
        std::fs::read(wrong.path().join("keyspaces"))?.as_slice()
    );
    Ok(())
}

#[test]
fn linked_keyspace_root_is_rejected_without_external_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated_database(folder.path())?;
    let displaced = folder.path().join("displaced-keyspaces");
    std::fs::rename(folder.path().join("keyspaces"), &displaced)?;
    let external = folder.path().join("external-keyspaces");
    std::fs::create_dir(&external)?;
    let canary = external.join("canary");
    std::fs::write(&canary, b"external keyspace canary")?;
    let keyspaces = folder.path().join("keyspaces");
    if !create_link_or_skip(&external, &keyspaces, LinkKind::Directory)? {
        return Ok(());
    }

    expect_unrecoverable(recover(folder.path()));
    assert_link(&keyspaces)?;
    assert_eq!(
        b"external keyspace canary",
        std::fs::read(canary)?.as_slice()
    );
    assert!(displaced.is_dir());
    Ok(())
}

#[test]
fn missing_and_wrong_type_numeric_keyspaces_are_rejected() -> fjall::Result<()> {
    let missing = tempfile::tempdir()?;
    let application = populated_database(missing.path())?;
    let displaced = application.with_file_name("._displaced-application");
    std::fs::rename(&application, &displaced)?;
    expect_unrecoverable(recover(missing.path()));
    assert!(displaced.is_dir());

    let wrong = tempfile::tempdir()?;
    let application = populated_database(wrong.path())?;
    let displaced = application.with_file_name("._displaced-application");
    std::fs::rename(&application, &displaced)?;
    std::fs::write(&application, b"wrong numeric keyspace type")?;
    expect_unrecoverable(recover(wrong.path()));
    assert_eq!(
        b"wrong numeric keyspace type",
        std::fs::read(application)?.as_slice()
    );

    let metadata = tempfile::tempdir()?;
    populated_database(metadata.path())?;
    let metadata_path = metadata.path().join("keyspaces").join("0");
    let displaced = metadata_path.with_file_name("._displaced-metadata");
    std::fs::rename(&metadata_path, &displaced)?;
    std::fs::write(&metadata_path, b"wrong metadata type")?;
    expect_unrecoverable(recover(metadata.path()));
    assert_eq!(
        b"wrong metadata type",
        std::fs::read(metadata_path)?.as_slice()
    );
    Ok(())
}

#[test]
fn linked_numeric_keyspace_and_journal_are_rejected_without_following() -> fjall::Result<()> {
    let keyspace_folder = tempfile::tempdir()?;
    let application = populated_database(keyspace_folder.path())?;
    let displaced = application.with_file_name("._displaced-application");
    std::fs::rename(&application, &displaced)?;
    let external = keyspace_folder.path().join("external-application");
    std::fs::create_dir(&external)?;
    let canary = external.join("canary");
    std::fs::write(&canary, b"external application canary")?;
    if !create_link_or_skip(&external, &application, LinkKind::Directory)? {
        return Ok(());
    }
    expect_unrecoverable(recover(keyspace_folder.path()));
    assert_link(&application)?;
    assert_eq!(
        b"external application canary",
        std::fs::read(canary)?.as_slice()
    );

    let journal_folder = tempfile::tempdir()?;
    populated_database(journal_folder.path())?;
    let journal = journal_folder.path().join("0.jnl");
    let displaced = journal_folder.path().join("._displaced-journal");
    std::fs::rename(&journal, &displaced)?;
    let external = journal_folder.path().join("external-journal");
    std::fs::write(&external, b"external journal canary")?;
    if !create_link_or_skip(&external, &journal, LinkKind::File)? {
        return Ok(());
    }
    let error = match recover(journal_folder.path()) {
        Ok(_) => panic!("linked journal unexpectedly recovered"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(error.to_string().contains("InvalidFileName"));
    assert_link(&journal)?;
    assert_eq!(
        b"external journal canary",
        std::fs::read(external)?.as_slice()
    );
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn replacement_after_discovery_is_rejected_before_commit_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated_database(folder.path())?;
    let orphan = folder.path().join("keyspaces").join("999");
    std::fs::create_dir(&orphan)?;
    std::fs::write(orphan.join("sentinel"), b"discovered orphan")?;

    let pause = fjall::test_faults::arm_recovery_before_commit_pause();
    let path = folder.path().to_path_buf();
    let opening = std::thread::spawn(move || recover(&path).map(drop));
    assert!(pause.wait_until_reached());

    let displaced = orphan.with_file_name("._displaced-999");
    std::fs::rename(&orphan, &displaced)?;
    std::fs::write(&orphan, b"late wrong-type replacement")?;
    let journal_len = std::fs::metadata(folder.path().join("0.jnl"))?.len();

    pause.release();
    let result = opening
        .join()
        .map_err(|_| std::io::Error::other("recovery thread panicked"))?;
    assert_eq!(
        RecoveryCommitProgress::default(),
        expect_recovery_commit(result, RecoveryCommitStage::KeyspaceRevalidation)
    );
    assert_eq!(
        b"late wrong-type replacement",
        std::fs::read(&orphan)?.as_slice()
    );
    assert_eq!(
        b"discovered orphan",
        std::fs::read(displaced.join("sentinel"))?.as_slice()
    );
    assert_eq!(
        journal_len,
        std::fs::metadata(folder.path().join("0.jnl"))?.len()
    );
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn late_active_creation_target_is_not_opened_or_overwritten() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated_database(folder.path())?;
    let journal = folder.path().join("0.jnl");
    std::fs::remove_file(&journal)?;

    let pause = fjall::test_faults::arm_recovery_before_commit_pause();
    let path = folder.path().to_path_buf();
    let opening = std::thread::spawn(move || recover(&path).map(drop));
    assert!(pause.wait_until_reached());
    std::fs::write(&journal, b"late active candidate")?;

    pause.release();
    let result = opening
        .join()
        .map_err(|_| std::io::Error::other("recovery thread panicked"))?;
    assert_eq!(
        RecoveryCommitProgress::default(),
        expect_recovery_commit(result, RecoveryCommitStage::JournalRevalidation)
    );
    assert_eq!(b"late active candidate", std::fs::read(journal)?.as_slice());
    Ok(())
}

#[cfg(feature = "test-faults")]
#[test]
fn late_journal_type_replacement_precedes_tail_repair() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    populated_database(folder.path())?;
    let journal = folder.path().join("0.jnl");

    let pause = fjall::test_faults::arm_recovery_before_commit_pause();
    let path = folder.path().to_path_buf();
    let opening = std::thread::spawn(move || recover(&path).map(drop));
    assert!(pause.wait_until_reached());

    let displaced = folder.path().join("._displaced-journal");
    std::fs::rename(&journal, &displaced)?;
    let original_len = std::fs::metadata(&displaced)?.len();
    std::fs::create_dir(&journal)?;

    pause.release();
    let result = opening
        .join()
        .map_err(|_| std::io::Error::other("recovery thread panicked"))?;
    let error = match result {
        Ok(()) => panic!("expected database-wide recovery commit provenance"),
        Err(error) => error,
    };
    assert_eq!(
        Some(RecoveryCommitStage::JournalRevalidation),
        error.recovery_stage()
    );
    assert_eq!(
        Some(RecoveryCommitProgress::default()),
        error.recovery_progress()
    );
    assert_eq!(ErrorClass::Integrity, error.class());
    assert_eq!(Some(CommitState::Indeterminate), error.commit_state());
    let primary = error
        .source()
        .and_then(|source| source.downcast_ref::<Error>())
        .expect("recovery diagnostics should retain the journal error");
    assert_eq!(ErrorClass::Corruption, primary.class());
    assert!(primary.to_string().contains("InvalidFileName"));
    assert!(journal.is_dir());
    assert_eq!(original_len, std::fs::metadata(displaced)?.len());
    Ok(())
}

#[test]
fn repeated_large_orphan_scans_retain_no_cleanup_inventory() -> fjall::Result<()> {
    const ORPHANS: u64 = 512;

    let folder = tempfile::tempdir()?;
    populated_database(folder.path())?;
    let keyspaces = folder.path().join("keyspaces");
    for id in 1_000..1_000 + ORPHANS {
        std::fs::create_dir(keyspaces.join(id.to_string()))?;
    }
    write_metadata_target_journal(folder.path().join("0.jnl"))?;

    for _ in 0..3 {
        expect_unrecoverable(recover(folder.path()));
        assert!(keyspaces.join("1000").is_dir());
        assert!(keyspaces.join((999 + ORPHANS).to_string()).is_dir());
    }

    std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(folder.path().join("0.jnl"))?
        .sync_all()?;
    drop(recover(folder.path())?);
    assert!(!keyspaces.join("1000").try_exists()?);
    assert!(!keyspaces.join((999 + ORPHANS).to_string()).try_exists()?);
    Ok(())
}

fn write_metadata_target_journal(path: PathBuf) -> std::io::Result<()> {
    let key = b"key";
    let value = b"value";
    let mut item = vec![2, 0, 0];
    item.extend(0_u64.to_le_bytes());
    item.extend(u16::try_from(key.len()).unwrap_or_default().to_le_bytes());
    item.extend(u32::try_from(value.len()).unwrap_or_default().to_le_bytes());
    item.extend(u32::try_from(value.len()).unwrap_or_default().to_le_bytes());
    item.extend(key);
    item.extend(value);

    let mut journal = vec![1];
    journal.extend(1_u32.to_le_bytes());
    journal.extend(77_u64.to_le_bytes());
    journal.extend(&item);
    journal.push(3);
    journal.extend(xxhash_rust::xxh3::xxh3_64(&item).to_le_bytes());
    journal.extend(b"FJL\x03");
    std::fs::write(path, journal)
}
