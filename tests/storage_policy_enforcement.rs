// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "test-faults")]

mod support;

use fjall::{test_faults, Config, Database, Error, ErrorClass, StoragePolicy, StorageResource};
use std::path::Path;

fn policy_with(update: impl FnOnce(&mut support::StoragePolicyDimensions)) -> StoragePolicy {
    let mut dimensions = support::StoragePolicyDimensions::STANDARD;
    update(&mut dimensions);
    support::storage_policy_with(dimensions)
}

fn block_encoded_policy(limit: u32) -> StoragePolicy {
    policy_with(|dimensions| {
        dimensions.block_encoded_bytes = limit;
    })
}

fn block_decoded_policy(limit: u32) -> StoragePolicy {
    policy_with(|dimensions| {
        dimensions.block_decoded_bytes = limit;
    })
}

fn assert_limit(error: Error, resource: StorageResource, requested: u64, limit: u64) {
    assert_eq!(
        ErrorClass::PolicyDenied {
            resource,
            requested,
            limit,
        },
        error.class(),
        "unexpected storage-limit error: {error}"
    );
}

fn expect_error<T>(result: fjall::Result<T>, context: &str) -> Error {
    match result {
        Ok(_) => panic!("{context}"),
        Err(error) => error,
    }
}

fn requested_limit(error: &Error, resource: StorageResource) -> (u64, u64) {
    match error.class() {
        ErrorClass::PolicyDenied {
            resource: actual_resource,
            requested,
            limit,
        } if actual_resource == resource => (requested, limit),
        _ => panic!("unexpected storage-limit error: {error}"),
    }
}

fn minimum_metadata_encoded_limit(path: &Path) -> fjall::Result<u32> {
    let mut limit = 1;
    for _ in 0..32 {
        match Config::new(block_encoded_policy(limit), path) {
            Ok(_) => return Ok(limit),
            Err(error) => {
                let (requested, actual_limit) =
                    requested_limit(&error, StorageResource::EncodedBlockBytes);
                assert_eq!(u64::from(limit), actual_limit);
                let next = u32::try_from(requested)
                    .expect("fixed metadata block requirement should fit its public limit type");
                assert!(next > limit);
                limit = next;
            }
        }
    }
    panic!("fixed metadata validation did not converge")
}

#[test]
fn fixed_metadata_configuration_is_preflighted_before_path_access() -> fjall::Result<()> {
    let parent = tempfile::tempdir()?;
    let path = parent.path().join("must-not-exist");
    let exact = minimum_metadata_encoded_limit(&path)?;
    assert!(exact > 1);

    let _config = Config::new(block_encoded_policy(exact), &path)?;
    assert!(!path.try_exists()?);

    let error = expect_error(
        Config::new(block_encoded_policy(exact - 1), &path),
        "one byte below the fixed metadata requirement must be denied",
    );
    assert_limit(
        error,
        StorageResource::EncodedBlockBytes,
        u64::from(exact),
        u64::from(exact - 1),
    );
    assert!(!path.try_exists()?);
    Ok(())
}

#[cfg(feature = "lz4")]
#[test]
fn fixed_application_preflight_denial_leaves_no_identity_path_or_catalog() -> fjall::Result<()> {
    let probe_parent = tempfile::tempdir()?;
    let metadata_exact =
        minimum_metadata_encoded_limit(&probe_parent.path().join("metadata-probe"))?;
    let probe_policy = block_encoded_policy(metadata_exact);
    let probe_db = Database::create(Config::new(probe_policy, probe_parent.path())?)?;
    let error = expect_error(
        probe_db.create_keyspace("probe"),
        "fixed LZ4 application output should exceed metadata-only headroom",
    );
    let (application_requested, probe_limit) =
        requested_limit(&error, StorageResource::EncodedBlockBytes);
    assert_eq!(u64::from(metadata_exact), probe_limit);
    assert!(application_requested > probe_limit);
    drop(probe_db);

    let application_exact = u32::try_from(application_requested)
        .expect("fixed application block requirement should fit its public limit type");
    let denied_limit = application_exact - 1;
    let denied_folder = tempfile::tempdir()?;
    let denied_policy = block_encoded_policy(denied_limit);
    let denied = test_faults::create_without_maintenance_workers(Config::new(
        denied_policy,
        denied_folder.path(),
    )?)?;
    let next_identity = test_faults::next_keyspace_identity(&denied);
    let error = expect_error(
        denied.create_keyspace("denied"),
        "one byte below the fixed application requirement must be denied",
    );
    assert_limit(
        error,
        StorageResource::EncodedBlockBytes,
        u64::from(application_exact),
        u64::from(denied_limit),
    );
    assert_eq!(next_identity, test_faults::next_keyspace_identity(&denied));
    assert!(!denied.keyspace_exists("denied")?);
    assert!(denied.open_keyspace("denied").is_err());
    assert!(!denied_folder
        .path()
        .join("keyspaces")
        .join(next_identity.to_string())
        .try_exists()?);
    drop(denied);

    let recovered = test_faults::recover_without_maintenance_workers(Config::new(
        denied_policy,
        denied_folder.path(),
    )?)?;
    assert!(!recovered.keyspace_exists("denied")?);
    assert_eq!(
        next_identity,
        test_faults::next_keyspace_identity(&recovered)
    );

    let exact_folder = tempfile::tempdir()?;
    let exact = Database::create(Config::new(
        block_encoded_policy(application_exact),
        exact_folder.path(),
    )?)?;
    let _keyspace = exact.create_keyspace("admitted")?;
    Ok(())
}

#[test]
fn cache_keyspace_name_and_keyspace_count_limits_are_wired() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy_with(|dimensions| {
        dimensions.application_keyspaces = 2;
        dimensions.keyspace_name_bytes = 4;
        dimensions.cache_bytes = 4_097;
    });
    let db = Database::create(Config::new(storage_policy, folder.path())?)?;

    assert_eq!(4_097, test_faults::cache_capacity(&db));
    assert!(test_faults::cache_size(&db) <= test_faults::cache_capacity(&db));

    let first_identity = test_faults::next_keyspace_identity(&db);
    let name_error = expect_error(
        db.create_keyspace("fives"),
        "a one-over keyspace name should be denied",
    );
    assert_limit(name_error, StorageResource::KeyspaceNameBytes, 5, 4);
    assert_eq!(first_identity, test_faults::next_keyspace_identity(&db));
    assert!(!folder
        .path()
        .join("keyspaces")
        .join(first_identity.to_string())
        .try_exists()?);

    let first = db.create_keyspace("four")?;
    let _opened = db.open_keyspace("four")?;
    let second = db.create_keyspace("next")?;
    assert!(first != second);
    let third_identity = test_faults::next_keyspace_identity(&db);
    let count_error = expect_error(
        db.create_keyspace("last"),
        "a one-over application keyspace should be denied",
    );
    assert_limit(count_error, StorageResource::ApplicationKeyspaces, 3, 2);
    assert_eq!(third_identity, test_faults::next_keyspace_identity(&db));
    assert!(!db.keyspace_exists("last")?);
    assert!(!folder
        .path()
        .join("keyspaces")
        .join(third_identity.to_string())
        .try_exists()?);
    Ok(())
}

#[test]
fn journal_file_count_is_enforced_before_candidate_creation() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy_with(|dimensions| {
        dimensions.journal_files = 2;
    });
    let db = test_faults::create_without_maintenance_workers(Config::new(
        storage_policy,
        folder.path(),
    )?)?;

    assert_eq!(1, test_faults::journal_count(&db));
    test_faults::rotate_journal(&db)?;
    assert_eq!(2, test_faults::journal_count(&db));
    assert!(folder.path().join("1.jnl").try_exists()?);

    assert_limit(
        test_faults::rotate_journal(&db)
            .expect_err("a third active-or-sealed journal should be denied"),
        StorageResource::JournalFiles,
        3,
        2,
    );
    assert_eq!(2, test_faults::journal_count(&db));
    assert!(!folder.path().join("2.jnl").try_exists()?);
    Ok(())
}

fn incompressible_bytes(len: usize) -> Vec<u8> {
    let mut state = 0x9E37_79B9_u32;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

fn flush_fixed_record(storage_policy: StoragePolicy) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = test_faults::create_without_maintenance_workers(Config::new(
        storage_policy,
        folder.path(),
    )?)?;
    let keyspace = db.create_keyspace("items")?;
    keyspace.insert(incompressible_bytes(65_000), incompressible_bytes(1_000))?;
    test_faults::seal_and_flush_keyspace(&keyspace)
}

fn minimum_fixed_record_block_limit(
    mut limit: u32,
    resource: StorageResource,
    policy: fn(u32) -> StoragePolicy,
) -> fjall::Result<u32> {
    for _ in 0..16 {
        match flush_fixed_record(policy(limit)) {
            Ok(()) => return Ok(limit),
            Err(error) => {
                let (requested, actual_limit) = requested_limit(&error, resource);
                assert_eq!(u64::from(limit), actual_limit);
                let next = u32::try_from(requested)
                    .expect("fixed record block requirement should fit the public limit type");
                assert!(next > limit);
                limit = next;
            }
        }
    }
    panic!("fixed record block validation did not converge")
}

#[test]
fn fixed_application_runtime_block_extents_are_enforced() -> fjall::Result<()> {
    const PROBE_LIMIT: u32 = 64 * 1_024;

    let encoded_requested = minimum_fixed_record_block_limit(
        PROBE_LIMIT,
        StorageResource::EncodedBlockBytes,
        block_encoded_policy,
    )?;
    assert!(encoded_requested > PROBE_LIMIT);
    assert_limit(
        flush_fixed_record(block_encoded_policy(encoded_requested - 1))
            .expect_err("one byte below the exact encoded block should be denied"),
        StorageResource::EncodedBlockBytes,
        u64::from(encoded_requested),
        u64::from(encoded_requested - 1),
    );

    let decoded_requested = minimum_fixed_record_block_limit(
        PROBE_LIMIT,
        StorageResource::DecodedBlockBytes,
        block_decoded_policy,
    )?;
    assert!(decoded_requested > PROBE_LIMIT);
    assert_limit(
        flush_fixed_record(block_decoded_policy(decoded_requested - 1))
            .expect_err("one byte below the exact decoded block should be denied"),
        StorageResource::DecodedBlockBytes,
        u64::from(decoded_requested),
        u64::from(decoded_requested - 1),
    );
    Ok(())
}

#[test]
fn live_snapshot_enforces_version_history_slots() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let storage_policy = policy_with(|dimensions| {
        dimensions.version_history_slots = 2;
    });
    let db = test_faults::create_without_maintenance_workers(Config::new(
        storage_policy,
        folder.path(),
    )?)?;
    let keyspace = db.create_keyspace("items")?;
    keyspace.insert("key", "old")?;
    let snapshot = db.snapshot()?;
    test_faults::seal_and_flush_keyspace(&keyspace)?;

    keyspace.insert("key", "new")?;
    assert_limit(
        test_faults::seal_and_flush_keyspace(&keyspace)
            .expect_err("the live snapshot should retain the exact history ceiling"),
        StorageResource::VersionHistorySlots,
        3,
        2,
    );
    drop(snapshot);
    db.health()
}

fn flush_records(storage_policy: StoragePolicy, flush_count: u8) -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = test_faults::create_without_maintenance_workers(Config::new(
        storage_policy,
        folder.path(),
    )?)?;
    let keyspace = db.create_keyspace("items")?;
    for index in 0..flush_count {
        keyspace.insert([0], [index])?;
        test_faults::seal_and_flush_keyspace(&keyspace)?;
    }
    Ok(())
}

#[test]
fn merge_source_and_table_record_limits_are_enforced() -> fjall::Result<()> {
    let source_policy = policy_with(|dimensions| {
        dimensions.merge_sources = 3;
        dimensions.table_records = 8;
    });
    flush_records(source_policy, 2)?;
    assert_limit(
        flush_records(source_policy, 3)
            .expect_err("a fourth active-or-persisted source should be denied"),
        StorageResource::MergeSources,
        4,
        3,
    );

    let table_policy = policy_with(|dimensions| {
        dimensions.table_records = 1;
    });
    flush_records(table_policy, 1)?;
    assert_limit(
        flush_records(table_policy, 2)
            .expect_err("a second retained table record should be denied"),
        StorageResource::TableRecords,
        2,
        1,
    );
    Ok(())
}
