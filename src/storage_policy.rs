// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

/// Immutable encoded and decoded table-block acquisition limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockReadLimits {
    max_encoded_bytes: u32,
    max_decoded_bytes: u32,
}

impl BlockReadLimits {
    /// Creates explicit encoded and decoded block limits.
    pub const fn new(max_encoded_bytes: u32, max_decoded_bytes: u32) -> crate::Result<Self> {
        Ok(Self {
            max_encoded_bytes,
            max_decoded_bytes,
        })
    }

    /// Returns the largest admitted encoded block payload.
    #[must_use]
    pub const fn max_encoded_bytes(self) -> u32 {
        self.max_encoded_bytes
    }

    /// Returns the largest admitted decoded block payload.
    #[must_use]
    pub const fn max_decoded_bytes(self) -> u32 {
        self.max_decoded_bytes
    }
}

/// Immutable encoded and decoded separated-value acquisition limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SeparatedValueReadLimits {
    max_encoded_bytes: u32,
    max_decoded_bytes: u32,
}

impl SeparatedValueReadLimits {
    /// Creates explicit encoded and decoded separated-value limits.
    pub const fn new(max_encoded_bytes: u32, max_decoded_bytes: u32) -> crate::Result<Self> {
        Ok(Self {
            max_encoded_bytes,
            max_decoded_bytes,
        })
    }

    /// Returns the largest admitted encoded separated-value payload.
    #[must_use]
    pub const fn max_encoded_bytes(self) -> u32 {
        self.max_encoded_bytes
    }

    /// Returns the largest admitted decoded separated-value payload.
    #[must_use]
    pub const fn max_decoded_bytes(self) -> u32 {
        self.max_decoded_bytes
    }
}

/// Immutable retained table, blob-file, fragmentation, and version-history limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedTopologyLimits {
    max_table_records: u32,
    max_blob_file_records: u32,
    max_fragmentation_records: u32,
    max_version_history_slots: u32,
}

impl RetainedTopologyLimits {
    /// Creates explicit retained-topology limits.
    pub const fn new(
        max_table_records: u32,
        max_blob_file_records: u32,
        max_fragmentation_records: u32,
        max_version_history_slots: u32,
    ) -> crate::Result<Self> {
        Ok(Self {
            max_table_records,
            max_blob_file_records,
            max_fragmentation_records,
            max_version_history_slots,
        })
    }

    /// Returns the largest admitted table-record count in one tree version.
    #[must_use]
    pub const fn max_table_records(self) -> u32 {
        self.max_table_records
    }

    /// Returns the largest admitted blob-file-record count in one tree version.
    #[must_use]
    pub const fn max_blob_file_records(self) -> u32 {
        self.max_blob_file_records
    }

    /// Returns the largest admitted fragmentation-record count in one tree version.
    #[must_use]
    pub const fn max_fragmentation_records(self) -> u32 {
        self.max_fragmentation_records
    }

    /// Returns the largest admitted resident version-history length.
    #[must_use]
    pub const fn max_version_history_slots(self) -> u32 {
        self.max_version_history_slots
    }
}

/// Immutable limits shared by every metadata or application tree in one database.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TreeReadLimits {
    max_encoded_range_endpoint_bytes: u32,
    block: BlockReadLimits,
    separated_value: SeparatedValueReadLimits,
    max_merge_sources: u32,
    retained_topology: RetainedTopologyLimits,
}

impl TreeReadLimits {
    /// Creates the complete tree-level bounded-read policy.
    ///
    /// # Errors
    ///
    /// Returns an error if the two owned range endpoints are not jointly representable.
    pub fn new(
        max_encoded_range_endpoint_bytes: u32,
        block: BlockReadLimits,
        separated_value: SeparatedValueReadLimits,
        max_merge_sources: u32,
        retained_topology: RetainedTopologyLimits,
    ) -> crate::Result<Self> {
        let endpoint_workspace = (max_encoded_range_endpoint_bytes as u64).checked_mul(2);
        let Some(endpoint_workspace) = endpoint_workspace else {
            return Err(invalid_policy("range-endpoint workspace overflow"));
        };
        if usize::BITS < u64::BITS && endpoint_workspace > usize::MAX as u64 {
            return Err(invalid_policy(
                "range-endpoint workspace does not fit this platform",
            ));
        }

        Ok(Self {
            max_encoded_range_endpoint_bytes,
            block,
            separated_value,
            max_merge_sources,
            retained_topology,
        })
    }

    /// Returns the largest admitted encoded range endpoint.
    #[must_use]
    pub const fn max_encoded_range_endpoint_bytes(self) -> u32 {
        self.max_encoded_range_endpoint_bytes
    }

    /// Returns the block-acquisition limits.
    #[must_use]
    pub const fn block_limits(self) -> BlockReadLimits {
        self.block
    }

    /// Returns the separated-value acquisition limits.
    #[must_use]
    pub const fn separated_value_limits(self) -> SeparatedValueReadLimits {
        self.separated_value
    }

    /// Returns the largest admitted stored or workspace merge-source count.
    #[must_use]
    pub const fn max_merge_sources(self) -> u32 {
        self.max_merge_sources
    }

    /// Returns the retained-topology limits.
    #[must_use]
    pub const fn retained_topology_limits(self) -> RetainedTopologyLimits {
        self.retained_topology
    }

    fn dependency_limits(self) -> lsm_tree::ReadLimits {
        lsm_tree::ReadLimits::new(
            lsm_tree::BlockReadLimits::new(
                self.block.max_encoded_bytes(),
                self.block.max_decoded_bytes(),
            ),
            lsm_tree::BlobValueReadLimits::new(
                self.separated_value.max_encoded_bytes(),
                self.separated_value.max_decoded_bytes(),
            ),
            self.max_merge_sources,
            lsm_tree::RetainedTopologyLimits::new(
                self.retained_topology.max_table_records(),
                self.retained_topology.max_blob_file_records(),
                self.retained_topology.max_fragmentation_records(),
                self.retained_topology.max_version_history_slots(),
            ),
        )
    }

    fn validate_range_endpoint(self, endpoint: &[u8]) -> crate::Result<()> {
        let requested = u64::try_from(endpoint.len()).unwrap_or(u64::MAX);
        let limit = u64::from(self.max_encoded_range_endpoint_bytes);
        if requested > limit {
            return Err(crate::Error::policy_denied(
                crate::StorageResource::EncodedRangeEndpointBytes,
                requested,
                limit,
            ));
        }
        Ok(())
    }
}

/// Immutable database-level storage limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatabaseStorageLimits {
    max_application_keyspaces: u64,
    max_keyspace_name_bytes: u64,
    max_journal_files: u64,
    max_atomic_batch_records: u32,
    max_atomic_batch_encoded_key_bytes: u64,
    max_atomic_batch_encoded_value_bytes: u64,
    max_encoded_journal_record_bytes: u64,
    max_decoded_journal_record_bytes: u64,
    shared_block_cache_bytes: u64,
    retained_memtable_payload_bytes: u64,
    retained_memtable_record_count: u64,
}

impl DatabaseStorageLimits {
    /// Creates the complete database-level bounded-storage policy.
    ///
    /// # Errors
    ///
    /// Returns an error if the admitted aggregate batch or journal arithmetic overflows.
    #[expect(
        clippy::too_many_arguments,
        reason = "every database policy dimension is mandatory"
    )]
    pub fn new(
        max_application_keyspaces: u64,
        max_keyspace_name_bytes: u64,
        max_journal_files: u64,
        max_atomic_batch_records: u32,
        max_atomic_batch_encoded_key_bytes: u64,
        max_atomic_batch_encoded_value_bytes: u64,
        max_encoded_journal_record_bytes: u64,
        max_decoded_journal_record_bytes: u64,
        shared_block_cache_bytes: u64,
        retained_memtable_payload_bytes: u64,
        retained_memtable_record_count: u64,
    ) -> crate::Result<Self> {
        if max_atomic_batch_encoded_key_bytes
            .checked_add(max_atomic_batch_encoded_value_bytes)
            .is_none()
        {
            return Err(invalid_policy(
                "aggregate batch key/value byte limit overflow",
            ));
        }

        let Some(batch_body) =
            (max_atomic_batch_records as u64).checked_mul(max_encoded_journal_record_bytes)
        else {
            return Err(invalid_policy("encoded journal batch body limit overflow"));
        };
        let Some(framing) =
            crate::journal::entry::START_BYTES.checked_add(crate::journal::entry::END_BYTES)
        else {
            return Err(invalid_policy("journal batch framing limit overflow"));
        };
        let Some(_batch_bytes) = batch_body.checked_add(framing as u64) else {
            return Err(invalid_policy("encoded journal batch limit overflow"));
        };

        Ok(Self {
            max_application_keyspaces,
            max_keyspace_name_bytes,
            max_journal_files,
            max_atomic_batch_records,
            max_atomic_batch_encoded_key_bytes,
            max_atomic_batch_encoded_value_bytes,
            max_encoded_journal_record_bytes,
            max_decoded_journal_record_bytes,
            shared_block_cache_bytes,
            retained_memtable_payload_bytes,
            retained_memtable_record_count,
        })
    }

    /// Returns the largest admitted count of live application keyspaces.
    #[must_use]
    pub const fn max_application_keyspaces(self) -> u64 {
        self.max_application_keyspaces
    }

    /// Returns the largest admitted encoded application-keyspace name.
    #[must_use]
    pub const fn max_keyspace_name_bytes(self) -> u64 {
        self.max_keyspace_name_bytes
    }

    /// Returns the largest admitted active-plus-sealed journal-file count.
    #[must_use]
    pub const fn max_journal_files(self) -> u64 {
        self.max_journal_files
    }

    /// Returns the largest admitted record count in one atomic batch.
    #[must_use]
    pub const fn max_atomic_batch_records(self) -> u32 {
        self.max_atomic_batch_records
    }

    /// Returns the aggregate encoded-key byte limit for one atomic batch.
    #[must_use]
    pub const fn max_atomic_batch_encoded_key_bytes(self) -> u64 {
        self.max_atomic_batch_encoded_key_bytes
    }

    /// Returns the aggregate encoded-value byte limit for one atomic batch.
    #[must_use]
    pub const fn max_atomic_batch_encoded_value_bytes(self) -> u64 {
        self.max_atomic_batch_encoded_value_bytes
    }

    /// Returns the largest admitted encoded journal item record.
    #[must_use]
    pub const fn max_encoded_journal_record_bytes(self) -> u64 {
        self.max_encoded_journal_record_bytes
    }

    /// Returns the largest admitted decoded key-plus-value journal item record.
    #[must_use]
    pub const fn max_decoded_journal_record_bytes(self) -> u64 {
        self.max_decoded_journal_record_bytes
    }

    /// Returns the shared block-cache byte capacity.
    #[must_use]
    pub const fn shared_block_cache_bytes(self) -> u64 {
        self.shared_block_cache_bytes
    }

    /// Returns the database-wide retained memtable payload-byte ceiling.
    #[must_use]
    pub const fn retained_memtable_payload_bytes(self) -> u64 {
        self.retained_memtable_payload_bytes
    }

    /// Returns the database-wide retained memtable record-count ceiling.
    #[must_use]
    pub const fn retained_memtable_record_count(self) -> u64 {
        self.retained_memtable_record_count
    }
}

/// Opaque checked capacities for one atomic write batch.
///
/// Construct this value only through [`StoragePolicy::batch_capacity`]. It bounds retained batch
/// inputs; journal-record and memtable admission still occur at commit time.
#[derive(Debug, Eq, PartialEq)]
pub struct BatchCapacity {
    records: u32,
    encoded_key_bytes: u64,
    encoded_value_bytes: u64,
}

impl BatchCapacity {
    pub(crate) const fn records(&self) -> u32 {
        self.records
    }

    pub(crate) fn validate_against(&self, policy: StoragePolicy) -> crate::Result<()> {
        policy.validate_batch_record_count(u64::from(self.records))?;
        policy.validate_batch_key_bytes(self.encoded_key_bytes)?;
        policy.validate_batch_value_bytes(self.encoded_value_bytes)
    }

    pub(crate) fn validate_prospective(
        &self,
        records: u64,
        encoded_key_bytes: u64,
        encoded_value_bytes: u64,
    ) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::AtomicBatchRecords,
            records,
            u64::from(self.records),
        )?;
        validate_limit(
            crate::StorageResource::AtomicBatchEncodedKeyBytes,
            encoded_key_bytes,
            self.encoded_key_bytes,
        )?;
        validate_limit(
            crate::StorageResource::AtomicBatchEncodedValueBytes,
            encoded_value_bytes,
            self.encoded_value_bytes,
        )
    }
}

/// Immutable bounded-storage policy selected before database creation or recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoragePolicy {
    tree: TreeReadLimits,
    database: DatabaseStorageLimits,
}

impl StoragePolicy {
    /// Combines the complete tree and database policy groups.
    ///
    /// # Errors
    ///
    /// Returns an error if the policy cannot support writable metadata maintenance or journal
    /// rotation.
    pub fn new(tree: TreeReadLimits, database: DatabaseStorageLimits) -> crate::Result<Self> {
        const MIN_WRITABLE_MERGE_SOURCES: u64 = 3;
        if (tree.max_merge_sources() as u64) < MIN_WRITABLE_MERGE_SOURCES {
            return Err(invalid_policy(
                "a writable database requires at least three merge sources",
            ));
        }
        if database.max_journal_files() < 2 {
            return Err(invalid_policy(
                "a writable database requires at least two journal files",
            ));
        }
        if tree.retained_topology_limits().max_table_records() < 1 {
            return Err(invalid_policy(
                "a writable tree requires at least one retained table record",
            ));
        }
        if tree.retained_topology_limits().max_version_history_slots() < 2 {
            return Err(invalid_policy(
                "a writable tree requires at least two version-history slots",
            ));
        }
        Ok(Self { tree, database })
    }

    /// Returns the complete tree-level limits.
    #[must_use]
    pub const fn tree_limits(self) -> TreeReadLimits {
        self.tree
    }

    /// Returns the complete database-level limits.
    #[must_use]
    pub const fn database_limits(self) -> DatabaseStorageLimits {
        self.database
    }

    /// Checks exact record, encoded-key-byte, and encoded-value-byte capacities for one batch.
    ///
    /// The returned opaque capacity may be passed to [`crate::Database::batch`]. A database
    /// revalidates the numerical capacities against its own immutable policy before allocating
    /// batch item storage.
    ///
    /// # Errors
    ///
    /// Returns a typed policy denial when any requested capacity exceeds this policy.
    pub fn batch_capacity(
        self,
        records: u64,
        encoded_key_bytes: u64,
        encoded_value_bytes: u64,
    ) -> crate::Result<BatchCapacity> {
        self.validate_batch_record_count(records)?;
        self.validate_batch_key_bytes(encoded_key_bytes)?;
        self.validate_batch_value_bytes(encoded_value_bytes)?;
        let records = u32::try_from(records).map_err(|_| {
            crate::Error::policy_denied(
                crate::StorageResource::AtomicBatchRecords,
                records,
                u64::from(self.database.max_atomic_batch_records()),
            )
        })?;
        Ok(BatchCapacity {
            records,
            encoded_key_bytes,
            encoded_value_bytes,
        })
    }

    pub(crate) fn read_limits(self) -> lsm_tree::ReadLimits {
        self.tree.dependency_limits()
    }

    pub(crate) const fn max_merge_sources(self) -> u32 {
        self.tree.max_merge_sources()
    }

    pub(crate) const fn max_application_keyspaces(self) -> u64 {
        self.database.max_application_keyspaces()
    }

    pub(crate) const fn max_journal_files(self) -> u64 {
        self.database.max_journal_files()
    }

    pub(crate) const fn max_atomic_batch_records(self) -> u32 {
        self.database.max_atomic_batch_records()
    }

    pub(crate) const fn max_encoded_journal_record_bytes(self) -> u64 {
        self.database.max_encoded_journal_record_bytes()
    }

    pub(crate) const fn retained_memtable_payload_bytes(self) -> u64 {
        self.database.retained_memtable_payload_bytes()
    }

    pub(crate) const fn retained_memtable_record_count(self) -> u64 {
        self.database.retained_memtable_record_count()
    }

    pub(crate) fn validate_range_bounds<K: AsRef<[u8]>, R: std::ops::RangeBounds<K>>(
        self,
        range: &R,
    ) -> crate::Result<()> {
        use std::ops::Bound;

        if let Bound::Included(endpoint) | Bound::Excluded(endpoint) = range.start_bound() {
            self.tree.validate_range_endpoint(endpoint.as_ref())?;
        }
        if let Bound::Included(endpoint) | Bound::Excluded(endpoint) = range.end_bound() {
            self.tree.validate_range_endpoint(endpoint.as_ref())?;
        }
        Ok(())
    }

    pub(crate) fn validate_keyspace_name(self, name: &str) -> crate::Result<()> {
        let requested = u64::try_from(name.len()).unwrap_or(u64::MAX);
        let limit = self.database.max_keyspace_name_bytes();
        if requested > limit {
            return Err(crate::Error::policy_denied(
                crate::StorageResource::KeyspaceNameBytes,
                requested,
                limit,
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_atomic_record_input(
        self,
        key: &[u8],
        value: &[u8],
        prospective_batch_records: u64,
        prospective_batch_key_bytes: u64,
        prospective_batch_value_bytes: u64,
    ) -> crate::Result<()> {
        self.validate_record_format(key, value)?;
        self.validate_batch_record_count(prospective_batch_records)?;
        self.validate_batch_key_bytes(prospective_batch_key_bytes)?;
        self.validate_batch_value_bytes(prospective_batch_value_bytes)?;
        self.validate_decoded_journal_record(key, value)
    }

    pub(crate) fn validate_journal_record_input(
        self,
        key: &[u8],
        value: &[u8],
    ) -> crate::Result<()> {
        self.validate_record_format(key, value)?;
        self.validate_decoded_journal_record(key, value)
    }

    fn validate_decoded_journal_record(self, key: &[u8], value: &[u8]) -> crate::Result<()> {
        let requested = u64::try_from(key.len())
            .ok()
            .and_then(|key_len| {
                u64::try_from(value.len())
                    .ok()
                    .and_then(|value_len| key_len.checked_add(value_len))
            })
            .unwrap_or(u64::MAX);
        self.validate_decoded_journal_record_len(requested)
    }

    pub(crate) fn validate_decoded_journal_record_len(self, requested: u64) -> crate::Result<()> {
        let limit = self.database.max_decoded_journal_record_bytes();
        validate_limit(
            crate::StorageResource::DecodedJournalRecordBytes,
            requested,
            limit,
        )
    }

    pub(crate) fn validate_batch_record_count(self, requested: u64) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::AtomicBatchRecords,
            requested,
            u64::from(self.database.max_atomic_batch_records()),
        )
    }

    pub(crate) fn validate_batch_key_bytes(self, requested: u64) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::AtomicBatchEncodedKeyBytes,
            requested,
            self.database.max_atomic_batch_encoded_key_bytes(),
        )
    }

    pub(crate) fn validate_batch_value_bytes(self, requested: u64) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::AtomicBatchEncodedValueBytes,
            requested,
            self.database.max_atomic_batch_encoded_value_bytes(),
        )
    }

    pub(crate) fn validate_application_keyspace_count(self, requested: u64) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::ApplicationKeyspaces,
            requested,
            self.database.max_application_keyspaces(),
        )
    }

    pub(crate) fn validate_journal_file_count(self, requested: u64) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::JournalFiles,
            requested,
            self.database.max_journal_files(),
        )
    }

    pub(crate) fn validate_encoded_journal_record(self, requested: u64) -> crate::Result<()> {
        validate_limit(
            crate::StorageResource::EncodedJournalRecordBytes,
            requested,
            self.database.max_encoded_journal_record_bytes(),
        )
    }

    fn validate_record_format(self, key: &[u8], value: &[u8]) -> crate::Result<()> {
        if key.is_empty() || u16::try_from(key.len()).is_err() {
            return Err(crate::Error::from_storage_mutation(
                lsm_tree::Error::InvalidUserKeyLength {
                    requested: u64::try_from(key.len()).unwrap_or(u64::MAX),
                },
            ));
        }
        if u32::try_from(value.len()).is_err() {
            return Err(crate::Error::from_storage_mutation(
                lsm_tree::Error::InvalidUserValueLength {
                    requested: u64::try_from(value.len()).unwrap_or(u64::MAX),
                },
            ));
        }
        Ok(())
    }

    pub(crate) fn validate(self) -> crate::Result<()> {
        // Construction already validates every policy relationship. Retain this boundary because
        // all current opening families call it before accessing the configured path.
        Ok(())
    }
}

fn validate_limit(
    resource: crate::StorageResource,
    requested: u64,
    limit: u64,
) -> crate::Result<()> {
    if requested > limit {
        return Err(crate::Error::policy_denied(resource, requested, limit));
    }
    Ok(())
}

fn invalid_policy(reason: &'static str) -> crate::Error {
    crate::Error::invalid_storage_policy(reason)
}
