mod support;

use fjall::{CommitState, Config, Database, Error, ErrorClass, StoragePolicy, StorageResource};
use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
};
use test_log::test;

const BLOCK_BYTES: u32 = 256 * 1_024 * 1_024;

fn policy(max_journal_files: u64) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: BLOCK_BYTES,
        block_decoded_bytes: BLOCK_BYTES,
        value_encoded_bytes: BLOCK_BYTES,
        value_decoded_bytes: BLOCK_BYTES,
        merge_sources: 64,
        application_keyspaces: 64,
        journal_files: max_journal_files,
        cache_bytes: 4 * 1_024 * 1_024,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn create(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::create(Config::new(storage_policy, path)?)
}

fn recover(path: &Path, storage_policy: StoragePolicy) -> fjall::Result<Database> {
    Database::recover(Config::new(storage_policy, path)?)
}

fn initialize(path: &Path) -> fjall::Result<()> {
    drop(create(path, policy(8))?);
    OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(path.join("0.jnl"))?
        .sync_all()?;
    Ok(())
}

fn create_empty_journal(path: impl AsRef<Path>) -> std::io::Result<()> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?
        .sync_all()
}

fn expect_error<T>(result: fjall::Result<T>) -> Error {
    match result {
        Ok(_) => panic!("recovery unexpectedly succeeded"),
        Err(error) => error,
    }
}

fn assert_invalid_journal(error: &Error) {
    assert_eq!(ErrorClass::Corruption, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert!(error.to_string().contains("InvalidFileName"));
}

#[test]
fn empty_exact_and_gapped_journal_inventories_are_admitted() -> fjall::Result<()> {
    let empty = tempfile::tempdir()?;
    initialize(empty.path())?;
    std::fs::remove_file(empty.path().join("0.jnl"))?;
    drop(recover(empty.path(), policy(2))?);
    assert!(empty.path().join("0.jnl").is_file());

    let exact = tempfile::tempdir()?;
    initialize(exact.path())?;
    create_empty_journal(exact.path().join("1.jnl"))?;
    drop(recover(exact.path(), policy(2))?);

    let gapped = tempfile::tempdir()?;
    initialize(gapped.path())?;
    create_empty_journal(gapped.path().join("2.jnl"))?;
    drop(recover(gapped.path(), policy(2))?);

    Ok(())
}

#[test]
fn one_over_journal_inventory_is_typed_mutation_free_and_reopenable() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize(folder.path())?;
    create_empty_journal(folder.path().join("1.jnl"))?;
    create_empty_journal(folder.path().join("2.jnl"))?;
    let before = snapshot_tree(folder.path())?;

    let error = expect_error(recover(folder.path(), policy(2)));
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource: StorageResource::JournalFiles,
            requested: 3,
            limit: 2,
        },
        error.class()
    );
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(before, snapshot_tree(folder.path())?);

    drop(recover(folder.path(), policy(3))?);
    Ok(())
}

#[test]
fn malformed_noncanonical_and_exhausted_journal_names_are_rejected() -> fjall::Result<()> {
    let cases = [
        "00.jnl",
        "not-a-number.jnl",
        "0.JNL",
        "18446744073709551615.jnl",
        "18446744073709551616.jnl",
    ];
    for name in cases {
        let folder = tempfile::tempdir()?;
        initialize(folder.path())?;
        std::fs::remove_file(folder.path().join("0.jnl"))?;
        create_empty_journal(folder.path().join(name))?;
        let before = snapshot_tree(folder.path())?;

        let error = expect_error(recover(folder.path(), policy(8)));
        assert_invalid_journal(&error);
        assert_eq!(before, snapshot_tree(folder.path())?);
    }
    Ok(())
}

#[test]
fn aliases_case_variants_wrong_types_and_unknown_root_entries_are_rejected() -> fjall::Result<()> {
    for entries in [&["1.jnl", "01.jnl"][..], &["unexpected-root-entry"][..]] {
        let folder = tempfile::tempdir()?;
        initialize(folder.path())?;
        for name in entries {
            create_empty_journal(folder.path().join(name))?;
        }
        let error = expect_error(recover(folder.path(), policy(8)));
        assert_invalid_journal(&error);
    }

    let case_variant = tempfile::tempdir()?;
    initialize(case_variant.path())?;
    std::fs::remove_file(case_variant.path().join("0.jnl"))?;
    create_empty_journal(case_variant.path().join("0.JNL"))?;
    let error = expect_error(recover(case_variant.path(), policy(8)));
    assert_invalid_journal(&error);

    let folder = tempfile::tempdir()?;
    initialize(folder.path())?;
    std::fs::create_dir(folder.path().join("1.jnl"))?;
    let error = expect_error(recover(folder.path(), policy(8)));
    assert_invalid_journal(&error);
    Ok(())
}

#[test]
fn apple_metadata_is_preserved_and_excluded_before_suffix_parsing() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    initialize(folder.path())?;
    for name in [".DS_Store", "._finder", "._0.jnl"] {
        create_empty_journal(folder.path().join(name))?;
    }

    drop(recover(folder.path(), policy(8))?);
    for name in [".DS_Store", "._finder", "._0.jnl"] {
        assert!(folder.path().join(name).is_file());
    }
    Ok(())
}

fn snapshot_tree(root: &Path) -> std::io::Result<Vec<(PathBuf, Option<Vec<u8>>)>> {
    let mut snapshot = Vec::new();
    snapshot_directory(root, root, &mut snapshot)?;
    snapshot.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    Ok(snapshot)
}

fn snapshot_directory(
    root: &Path,
    directory: &Path,
    snapshot: &mut Vec<(PathBuf, Option<Vec<u8>>)>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let relative = path
            .strip_prefix(root)
            .map_err(std::io::Error::other)?
            .to_path_buf();
        if entry.file_type()?.is_dir() {
            snapshot.push((relative, None));
            snapshot_directory(root, &path, snapshot)?;
        } else {
            snapshot.push((relative, Some(std::fs::read(path)?)));
        }
    }
    Ok(())
}
