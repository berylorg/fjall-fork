// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use fjall::{
    BlockReadLimits, DatabaseStorageLimits, ErrorClass, RetainedTopologyLimits,
    SeparatedValueReadLimits, StoragePolicy, TreeReadLimits,
};

fn valid_tree() -> fjall::Result<TreeReadLimits> {
    TreeReadLimits::new(
        64,
        BlockReadLimits::new(65, 66)?,
        SeparatedValueReadLimits::new(67, 68)?,
        69,
        RetainedTopologyLimits::new(70, 71, 72, 73)?,
    )
}

fn valid_database() -> fjall::Result<DatabaseStorageLimits> {
    DatabaseStorageLimits::new(74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84)
}

fn expect_invalid<T>(result: fjall::Result<T>, reason: &'static str) {
    let error = match result {
        Ok(_) => panic!("the invalid policy relationship must be rejected"),
        Err(error) => error,
    };
    assert_eq!(ErrorClass::Configuration, error.class());
    assert_eq!(None, error.commit_state());
    assert!(
        error.to_string().contains(reason),
        "unexpected policy diagnostic: {error}"
    );
}

#[test]
fn grouped_policy_preserves_every_direct_dimension() -> fjall::Result<()> {
    let policy = StoragePolicy::new(valid_tree()?, valid_database()?)?;
    let tree = policy.tree_limits();
    let block = tree.block_limits();
    let values = tree.separated_value_limits();
    let topology = tree.retained_topology_limits();
    let database = policy.database_limits();

    assert_eq!(64, tree.max_encoded_range_endpoint_bytes());
    assert_eq!(65, block.max_encoded_bytes());
    assert_eq!(66, block.max_decoded_bytes());
    assert_eq!(67, values.max_encoded_bytes());
    assert_eq!(68, values.max_decoded_bytes());
    assert_eq!(69, tree.max_merge_sources());
    assert_eq!(70, topology.max_table_records());
    assert_eq!(71, topology.max_blob_file_records());
    assert_eq!(72, topology.max_fragmentation_records());
    assert_eq!(73, topology.max_version_history_slots());
    assert_eq!(74, database.max_application_keyspaces());
    assert_eq!(75, database.max_keyspace_name_bytes());
    assert_eq!(76, database.max_journal_files());
    assert_eq!(77, database.max_atomic_batch_records());
    assert_eq!(78, database.max_atomic_batch_encoded_key_bytes());
    assert_eq!(79, database.max_atomic_batch_encoded_value_bytes());
    assert_eq!(80, database.max_encoded_journal_record_bytes());
    assert_eq!(81, database.max_decoded_journal_record_bytes());
    assert_eq!(82, database.shared_block_cache_bytes());
    assert_eq!(83, database.retained_memtable_payload_bytes());
    assert_eq!(84, database.retained_memtable_record_count());
    Ok(())
}

#[test]
fn direct_dependency_dimensions_do_not_reconstruct_private_formulas() -> fjall::Result<()> {
    let block = BlockReadLimits::new(u32::MAX, u32::MAX)?;
    let values = SeparatedValueReadLimits::new(u32::MAX, u32::MAX)?;
    let topology = RetainedTopologyLimits::new(u32::MAX, u32::MAX, u32::MAX, u32::MAX)?;
    let tree = TreeReadLimits::new(1, block, values, u32::MAX, topology)?;

    assert_eq!(u32::MAX, tree.block_limits().max_encoded_bytes());
    assert_eq!(u32::MAX, tree.block_limits().max_decoded_bytes());
    assert_eq!(u32::MAX, tree.separated_value_limits().max_encoded_bytes());
    assert_eq!(u32::MAX, tree.separated_value_limits().max_decoded_bytes());
    assert_eq!(u32::MAX, tree.max_merge_sources());
    assert_eq!(
        u32::MAX,
        tree.retained_topology_limits().max_table_records()
    );
    Ok(())
}

#[test]
fn fjall_owned_policy_arithmetic_rejects_overflow() {
    expect_invalid(
        DatabaseStorageLimits::new(1, 1, 2, 1, u64::MAX, 1, 1, 1, 0, 0, 0),
        "aggregate batch key/value byte limit overflow",
    );
    expect_invalid(
        DatabaseStorageLimits::new(1, 1, 2, 2, 1, 1, u64::MAX, 1, 0, 0, 0),
        "encoded journal batch body limit overflow",
    );
    expect_invalid(
        DatabaseStorageLimits::new(1, 1, 2, 1, 1, 1, u64::MAX, 1, 0, 0, 0),
        "encoded journal batch limit overflow",
    );
}

#[test]
fn fjall_owned_policy_arithmetic_accepts_exact_u64_boundaries() -> fjall::Result<()> {
    const JOURNAL_BATCH_FRAMING_BYTES: u64 = 13 + 13;
    let limits = DatabaseStorageLimits::new(
        1,
        1,
        2,
        1,
        u64::MAX,
        0,
        u64::MAX - JOURNAL_BATCH_FRAMING_BYTES,
        1,
        0,
        0,
        0,
    )?;

    assert_eq!(
        u64::MAX,
        limits.max_atomic_batch_encoded_key_bytes() + limits.max_atomic_batch_encoded_value_bytes()
    );
    assert_eq!(
        u64::MAX - JOURNAL_BATCH_FRAMING_BYTES,
        limits.max_encoded_journal_record_bytes()
    );
    Ok(())
}

#[test]
fn storage_policy_rejects_unwritable_group_relationships() -> fjall::Result<()> {
    let block = BlockReadLimits::new(1, 1)?;
    let values = SeparatedValueReadLimits::new(1, 1)?;
    let database = valid_database()?;

    for sources in 0..3 {
        let topology = RetainedTopologyLimits::new(1, 0, 0, 2)?;
        let tree = TreeReadLimits::new(1, block, values, sources, topology)?;
        expect_invalid(
            StoragePolicy::new(tree, database),
            "a writable database requires at least three merge sources",
        );
    }

    for journal_files in 0..2 {
        let database = DatabaseStorageLimits::new(1, 1, journal_files, 1, 1, 1, 1, 1, 0, 0, 0)?;
        expect_invalid(
            StoragePolicy::new(valid_tree()?, database),
            "a writable database requires at least two journal files",
        );
    }

    let topology = RetainedTopologyLimits::new(0, 0, 0, 2)?;
    let tree = TreeReadLimits::new(1, block, values, 3, topology)?;
    expect_invalid(
        StoragePolicy::new(tree, database),
        "a writable tree requires at least one retained table record",
    );

    let topology = RetainedTopologyLimits::new(1, 0, 0, 1)?;
    let tree = TreeReadLimits::new(1, block, values, 3, topology)?;
    expect_invalid(
        StoragePolicy::new(tree, database),
        "a writable tree requires at least two version-history slots",
    );
    Ok(())
}

#[cfg(target_pointer_width = "32")]
#[test]
fn two_owned_range_endpoints_reject_unrepresentable_capacity() -> fjall::Result<()> {
    let block = BlockReadLimits::new(1, 1)?;
    let values = SeparatedValueReadLimits::new(1, 1)?;
    let topology = RetainedTopologyLimits::new(1, 0, 0, 2)?;
    expect_invalid(
        TreeReadLimits::new(u32::MAX, block, values, 3, topology),
        "range-endpoint workspace does not fit this platform",
    );
    Ok(())
}

#[cfg(target_pointer_width = "64")]
#[test]
fn two_owned_range_endpoints_accept_the_u32_boundary() -> fjall::Result<()> {
    let block = BlockReadLimits::new(1, 1)?;
    let values = SeparatedValueReadLimits::new(1, 1)?;
    let topology = RetainedTopologyLimits::new(1, 0, 0, 2)?;
    let tree = TreeReadLimits::new(u32::MAX, block, values, 3, topology)?;

    assert_eq!(u32::MAX, tree.max_encoded_range_endpoint_bytes());
    Ok(())
}
