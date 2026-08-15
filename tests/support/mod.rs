pub mod raw_journal;

macro_rules! checked {
    ($result:expr, $message:literal) => {
        match $result {
            Ok(value) => value,
            Err(_) => panic!($message),
        }
    };
}

#[derive(Clone, Copy)]
pub struct StoragePolicyDimensions {
    pub endpoint_bytes: u32,
    pub block_encoded_bytes: u32,
    pub block_decoded_bytes: u32,
    pub value_encoded_bytes: u32,
    pub value_decoded_bytes: u32,
    pub merge_sources: u32,
    pub table_records: u32,
    pub blob_file_records: u32,
    pub fragmentation_records: u32,
    pub version_history_slots: u32,
    pub application_keyspaces: u64,
    pub keyspace_name_bytes: u64,
    pub journal_files: u64,
    pub batch_records: u32,
    pub batch_key_bytes: u64,
    pub batch_value_bytes: u64,
    pub journal_encoded_bytes: u64,
    pub journal_decoded_bytes: u64,
    pub cache_bytes: u64,
    pub memtable_payload_bytes: u64,
    pub memtable_records: u64,
}

impl StoragePolicyDimensions {
    pub const STANDARD: Self = Self {
        endpoint_bytes: u16::MAX as u32,
        block_encoded_bytes: 256 * 1_024 * 1_024,
        block_decoded_bytes: 256 * 1_024 * 1_024,
        value_encoded_bytes: 256 * 1_024 * 1_024,
        value_decoded_bytes: 256 * 1_024 * 1_024,
        merge_sources: 1_024,
        table_records: u32::MAX,
        blob_file_records: u32::MAX,
        fragmentation_records: u32::MAX,
        version_history_slots: u32::MAX,
        application_keyspaces: 1_024,
        keyspace_name_bytes: u8::MAX as u64,
        journal_files: 1_024,
        batch_records: 1_000_000,
        batch_key_bytes: 512 * 1_024 * 1_024,
        batch_value_bytes: 512 * 1_024 * 1_024,
        journal_encoded_bytes: 512 * 1_024 * 1_024,
        journal_decoded_bytes: 512 * 1_024 * 1_024,
        cache_bytes: 32 * 1_024 * 1_024,
        memtable_payload_bytes: 512 * 1_024 * 1_024,
        memtable_records: 1_000_000,
    };
}

pub fn storage_policy_with(dimensions: StoragePolicyDimensions) -> fjall::StoragePolicy {
    let block = checked!(
        fjall::BlockReadLimits::new(
            dimensions.block_encoded_bytes,
            dimensions.block_decoded_bytes,
        ),
        "test block limits should be valid"
    );
    let values = checked!(
        fjall::SeparatedValueReadLimits::new(
            dimensions.value_encoded_bytes,
            dimensions.value_decoded_bytes,
        ),
        "test separated-value limits should be valid"
    );
    let topology = checked!(
        fjall::RetainedTopologyLimits::new(
            dimensions.table_records,
            dimensions.blob_file_records,
            dimensions.fragmentation_records,
            dimensions.version_history_slots,
        ),
        "test retained-topology limits should be valid"
    );
    let tree = checked!(
        fjall::TreeReadLimits::new(
            dimensions.endpoint_bytes,
            block,
            values,
            dimensions.merge_sources,
            topology,
        ),
        "test tree limits should be valid"
    );
    let database = checked!(
        fjall::DatabaseStorageLimits::new(
            dimensions.application_keyspaces,
            dimensions.keyspace_name_bytes,
            dimensions.journal_files,
            dimensions.batch_records,
            dimensions.batch_key_bytes,
            dimensions.batch_value_bytes,
            dimensions.journal_encoded_bytes,
            dimensions.journal_decoded_bytes,
            dimensions.cache_bytes,
            dimensions.memtable_payload_bytes,
            dimensions.memtable_records,
        ),
        "test database limits should be valid"
    );
    checked!(
        fjall::StoragePolicy::new(tree, database),
        "test storage policy should be valid"
    )
}

pub fn storage_policy() -> fjall::StoragePolicy {
    storage_policy_with(StoragePolicyDimensions::STANDARD)
}

pub fn owned(bytes: &[u8]) -> Box<[u8]> {
    Box::from(bytes)
}

pub fn write_batch(
    database: &fjall::Database,
    records: u64,
    encoded_key_bytes: u64,
    encoded_value_bytes: u64,
    durability: fjall::PersistMode,
) -> fjall::Result<fjall::WriteBatch> {
    let capacity = database.storage_policy().batch_capacity(
        records,
        encoded_key_bytes,
        encoded_value_bytes,
    )?;
    database.batch(capacity, durability)
}

#[cfg(feature = "test-faults")]
pub fn settle_metadata_maintenance(database: &fjall::Database) -> fjall::Result<()> {
    let target = fjall::test_faults::metadata_progress(database).requested;
    loop {
        let progress = fjall::test_faults::metadata_progress(database);
        if progress.completed >= target {
            return Ok(());
        }
        if progress.queued {
            let _ = fjall::test_faults::run_next_maintenance(database)?;
            continue;
        }
        return fjall::test_faults::wait_for_metadata_generation(database, target);
    }
}
