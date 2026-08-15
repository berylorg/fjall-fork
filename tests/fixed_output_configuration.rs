// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{
    CommitState, Config, Database, Error, ErrorClass, PersistMode, StoragePolicy, StorageResource,
};
use std::path::{Path, PathBuf};
use test_log::test;

fn policy(encoded_block_bytes: u32) -> StoragePolicy {
    support::storage_policy_with(support::StoragePolicyDimensions {
        block_encoded_bytes: encoded_block_bytes,
        ..support::StoragePolicyDimensions::STANDARD
    })
}

fn config(path: &Path, encoded_block_bytes: u32) -> fjall::Result<Config> {
    Config::new(policy(encoded_block_bytes), path)
}

fn expect_error<T>(result: fjall::Result<T>, message: &str) -> Error {
    match result {
        Ok(_) => panic!("{message}"),
        Err(error) => error,
    }
}

fn encoded_block_denial(error: &Error, limit: u64) -> u64 {
    match error.class() {
        ErrorClass::PolicyDenied {
            resource: StorageResource::EncodedBlockBytes,
            requested,
            limit: actual_limit,
        } => {
            assert_eq!(limit, actual_limit);
            requested
        }
        other => panic!("expected encoded-block denial, got {other:?}"),
    }
}

fn encoded_limit(requested: u64) -> u32 {
    u32::try_from(requested).expect("fixed output request should fit the public limit width")
}

fn snapshot_tree(root: &Path) -> std::io::Result<Vec<(PathBuf, Option<u64>)>> {
    fn visit(
        root: &Path,
        path: &Path,
        entries: &mut Vec<(PathBuf, Option<u64>)>,
    ) -> std::io::Result<()> {
        if !path.try_exists()? {
            return Ok(());
        }
        let relative = path
            .strip_prefix(root)
            .expect("visited paths remain below the test root")
            .to_path_buf();
        if path.is_dir() {
            entries.push((relative, None));
            let mut children = std::fs::read_dir(path)?
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<Result<Vec<_>, _>>()?;
            children.sort();
            for child in children {
                visit(root, &child, entries)?;
            }
        } else {
            entries.push((relative, Some(std::fs::symlink_metadata(path)?.len())));
        }
        Ok(())
    }

    let mut entries = Vec::new();
    visit(root, root, &mut entries)?;
    Ok(entries)
}

#[test]
fn metadata_fixed_output_accepts_exact_and_rejects_one_under_without_mutation() -> fjall::Result<()>
{
    let folder = tempfile::tempdir()?;
    let rejected_root = folder.path().join("metadata-rejected");
    let requested = encoded_block_denial(
        &expect_error(
            config(&rejected_root, 0),
            "zero encoded-block capacity should reject fixed metadata output",
        ),
        0,
    );
    assert!(requested > 0);
    assert!(!rejected_root.try_exists()?);

    let one_under = requested - 1;
    let error = expect_error(
        config(&rejected_root, encoded_limit(one_under)),
        "one-under metadata capacity should reject configuration",
    );
    assert_eq!(requested, encoded_block_denial(&error, one_under));
    assert_eq!(None, error.commit_state());
    assert!(!rejected_root.try_exists()?);

    let exact_root = folder.path().join("metadata-exact");
    let database = Database::create(config(&exact_root, encoded_limit(requested))?)?;
    assert!(exact_root.join("version").try_exists()?);
    drop(database);
    Ok(())
}

#[cfg(feature = "lz4")]
fn application_output_request(metadata_request: u64) -> fjall::Result<u64> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().join("application-request");
    let database = Database::create(config(&root, encoded_limit(metadata_request))?)?;
    let error = expect_error(
        database.create_keyspace("items"),
        "LZ4 fixed application output should exceed fixed metadata output",
    );
    let requested = encoded_block_denial(&error, metadata_request);
    assert!(requested > metadata_request);
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    Ok(requested)
}

#[cfg(feature = "lz4")]
#[test]
fn application_one_under_preflight_has_no_identity_path_runtime_or_catalog_effect(
) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let probe_root = folder.path().join("metadata-probe");
    let metadata_request = encoded_block_denial(
        &expect_error(
            config(&probe_root, 0),
            "metadata request should be observable",
        ),
        0,
    );
    let application_request = application_output_request(metadata_request)?;
    let one_under = application_request - 1;

    let root = folder.path().join("application-rejected");
    let database = Database::create(config(&root, encoded_limit(one_under))?)?;
    let identity_before = fjall::test_faults::next_keyspace_identity(&database);
    let metadata_before = fjall::test_faults::metadata_progress(&database);
    let filesystem_before = snapshot_tree(&root)?;

    let error = expect_error(
        database.create_keyspace("rejected"),
        "one-under application capacity should reject keyspace creation",
    );
    assert_eq!(application_request, encoded_block_denial(&error, one_under));
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(
        identity_before,
        fjall::test_faults::next_keyspace_identity(&database)
    );
    assert_eq!(
        metadata_before,
        fjall::test_faults::metadata_progress(&database)
    );
    assert_eq!(filesystem_before, snapshot_tree(&root)?);
    assert!(!root
        .join("keyspaces")
        .join(identity_before.to_string())
        .try_exists()?);
    assert!(!database.keyspace_exists("rejected")?);
    assert!(database.open_keyspace("rejected").is_err());

    drop(database);
    let recovered = Database::recover(config(&root, encoded_limit(one_under))?)?;
    assert!(!recovered.keyspace_exists("rejected")?);
    Ok(())
}

#[cfg(feature = "lz4")]
#[test]
fn application_fixed_output_accepts_exact_and_recovers_persisted_state() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let probe_root = folder.path().join("metadata-probe");
    let metadata_request = encoded_block_denial(
        &expect_error(
            config(&probe_root, 0),
            "metadata request should be observable",
        ),
        0,
    );
    let application_request = application_output_request(metadata_request)?;

    let root = folder.path().join("application-exact");
    let database = Database::create(config(&root, encoded_limit(application_request))?)?;
    let items = database.create_keyspace("items")?;
    items.insert(b"persisted", b"fixed-format")?;
    database.persist(PersistMode::SyncAll)?;
    drop(items);
    drop(database);

    let recovered = Database::recover(config(&root, encoded_limit(application_request))?)?;
    assert!(recovered.keyspace_exists("items")?);
    let _items = recovered.open_keyspace("items")?;
    Ok(())
}

#[cfg(not(feature = "lz4"))]
#[test]
fn uncompressed_application_uses_the_metadata_exact_boundary() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let probe_root = folder.path().join("metadata-probe");
    let metadata_request = encoded_block_denial(
        &expect_error(
            config(&probe_root, 0),
            "metadata request should be observable",
        ),
        0,
    );

    let root = folder.path().join("application-exact");
    let database = Database::create(config(&root, encoded_limit(metadata_request))?)?;
    let _items = database.create_keyspace("items")?;
    Ok(())
}

#[test]
fn fixed_separation_threshold_rejects_one_under_before_keyspace_mutation() -> fjall::Result<()> {
    const THRESHOLD: u32 = 1_024;

    let folder = tempfile::tempdir()?;
    let rejected_root = folder.path().join("separation-rejected");
    let mut rejected_dimensions = support::StoragePolicyDimensions::STANDARD;
    rejected_dimensions.value_decoded_bytes = THRESHOLD - 1;
    let database = Database::create(Config::new(
        support::storage_policy_with(rejected_dimensions),
        &rejected_root,
    )?)?;
    let identity_before = fjall::test_faults::next_keyspace_identity(&database);
    let metadata_before = fjall::test_faults::metadata_progress(&database);
    let filesystem_before = snapshot_tree(&rejected_root)?;

    let error = expect_error(
        database.create_keyspace("rejected"),
        "one-under fixed separation threshold must reject keyspace creation",
    );
    assert_eq!(ErrorClass::Configuration, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(
        identity_before,
        fjall::test_faults::next_keyspace_identity(&database)
    );
    assert_eq!(
        metadata_before,
        fjall::test_faults::metadata_progress(&database)
    );
    assert_eq!(filesystem_before, snapshot_tree(&rejected_root)?);
    assert!(!database.keyspace_exists("rejected")?);
    drop(database);

    let exact_root = folder.path().join("separation-exact");
    let mut exact_dimensions = support::StoragePolicyDimensions::STANDARD;
    exact_dimensions.value_decoded_bytes = THRESHOLD;
    let database = Database::create(Config::new(
        support::storage_policy_with(exact_dimensions),
        &exact_root,
    )?)?;
    let items = database.create_keyspace("items")?;
    items.insert(b"threshold", vec![b'v'; THRESHOLD as usize])?;
    fjall::test_faults::seal_and_flush_keyspace(&items)?;
    database.persist(PersistMode::SyncAll)?;
    drop(items);
    drop(database);

    let recovered = Database::recover(Config::new(
        support::storage_policy_with(exact_dimensions),
        &exact_root,
    )?)?;
    assert!(recovered.keyspace_exists("items")?);
    Ok(())
}

#[test]
fn fixed_separation_topology_rejects_zero_before_keyspace_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    for (name, blob_file_records, fragmentation_records) in
        [("blob-files", 0, 1), ("fragmentation", 1, 0)]
    {
        let root = folder.path().join(name);
        let mut dimensions = support::StoragePolicyDimensions::STANDARD;
        dimensions.blob_file_records = blob_file_records;
        dimensions.fragmentation_records = fragmentation_records;
        let database = Database::create(Config::new(
            support::storage_policy_with(dimensions),
            &root,
        )?)?;
        let identity_before = fjall::test_faults::next_keyspace_identity(&database);
        let metadata_before = fjall::test_faults::metadata_progress(&database);
        let filesystem_before = snapshot_tree(&root)?;

        let error = expect_error(
            database.create_keyspace("rejected"),
            "zero fixed separated-output topology must reject keyspace creation",
        );
        assert_eq!(ErrorClass::Configuration, error.class());
        assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
        assert_eq!(
            identity_before,
            fjall::test_faults::next_keyspace_identity(&database)
        );
        assert_eq!(
            metadata_before,
            fjall::test_faults::metadata_progress(&database)
        );
        assert_eq!(filesystem_before, snapshot_tree(&root)?);
        assert!(!database.keyspace_exists("rejected")?);
    }

    let exact_root = folder.path().join("exact-topology");
    let mut exact_dimensions = support::StoragePolicyDimensions::STANDARD;
    exact_dimensions.blob_file_records = 1;
    exact_dimensions.fragmentation_records = 1;
    let database = Database::create(Config::new(
        support::storage_policy_with(exact_dimensions),
        &exact_root,
    )?)?;
    let items = database.create_keyspace("items")?;
    items.insert(b"separated", vec![b'v'; 1_024])?;
    fjall::test_faults::seal_and_flush_keyspace(&items)?;
    Ok(())
}

#[test]
fn recovery_rejects_over_limit_fixed_separated_value_without_mutation() -> fjall::Result<()> {
    const LIMIT: u32 = 1_024;

    let folder = tempfile::tempdir()?;
    let root = folder.path().join("separated-recovery-denial");
    let mut write_dimensions = support::StoragePolicyDimensions::STANDARD;
    write_dimensions.value_encoded_bytes = 2 * LIMIT;
    write_dimensions.value_decoded_bytes = 2 * LIMIT;
    let database = Database::create(Config::new(
        support::storage_policy_with(write_dimensions),
        &root,
    )?)?;
    let items = database.create_keyspace("items")?;
    items.insert(b"over", vec![b'o'; LIMIT as usize + 1])?;
    fjall::test_faults::seal_and_flush_keyspace(&items)?;
    database.persist(PersistMode::SyncAll)?;
    drop(items);
    drop(database);

    let filesystem_before = snapshot_tree(&root)?;
    let mut read_dimensions = write_dimensions;
    read_dimensions.value_decoded_bytes = LIMIT;
    let error = expect_error(
        Database::recover(Config::new(
            support::storage_policy_with(read_dimensions),
            &root,
        )?),
        "recovery must reject a separated value over the active decoded ceiling",
    );
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource: StorageResource::DecodedSeparatedValueBytes,
            requested: u64::from(LIMIT + 1),
            limit: u64::from(LIMIT),
        },
        error.class(),
    );
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(filesystem_before, snapshot_tree(&root)?);
    Ok(())
}

#[test]
fn recovery_rejects_withdrawn_inline_application_format_without_mutation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().join("withdrawn-inline-format");
    let database = Database::create(Config::new(support::storage_policy(), &root)?)?;
    let items = database.create_keyspace("items")?;
    fjall::test_faults::persist_withdrawn_inline_application_format(&database, &items)?;
    drop(items);
    drop(database);

    let filesystem_before = snapshot_tree(&root)?;
    let error = expect_error(
        Database::recover(Config::new(support::storage_policy(), &root)?),
        "withdrawn inline-only application format must not recover",
    );
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(filesystem_before, snapshot_tree(&root)?);
    Ok(())
}

#[test]
fn recovery_rejects_noncanonical_format_before_policy_classification() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().join("noncanonical-threshold");
    let database = Database::create(Config::new(support::storage_policy(), &root)?)?;
    let items = database.create_keyspace("items")?;
    fjall::test_faults::persist_noncanonical_application_threshold(&database, &items, u32::MAX)?;
    drop(items);
    drop(database);

    let filesystem_before = snapshot_tree(&root)?;
    let error = expect_error(
        Database::recover(Config::new(support::storage_policy(), &root)?),
        "noncanonical persisted format must be rejected before caller-policy classification",
    );
    assert_eq!(ErrorClass::Other, error.class());
    assert_eq!(Some(CommitState::NotCommitted), error.commit_state());
    assert_eq!(filesystem_before, snapshot_tree(&root)?);
    Ok(())
}
