// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Fjall is a log-structured embeddable key-value storage engine written in Rust. It features:
//!
//! - Coherent ordered snapshots across multiple keyspaces
//! - 100% safe & stable Rust
//! - LSM-tree-based storage similar to `RocksDB`
//! - Metadata-first point, finite-cursor, and exhaustive-cursor reads
//! - Checked-capacity, owned-input cross-keyspace atomic batches
//! - Built-in compression (default = `LZ4`)
//! - Automatic background maintenance
//!
//! Background flush and compaction requests coalesce per keyspace while preserving exact progress.
//! [`Database::health`] and maintenance waiters report the same first retained policy denial,
//! background failure, or poison terminal; queue emptiness is not a completion signal.
//!
//! Fresh creation stages the journal, fixed metadata tree, runtime owners, and complete worker pool
//! before atomically publishing the database version marker. A returned pre-commit error removes
//! and synchronizes candidate-owned state; a compound cleanup failure retains both causes behind
//! the opaque [`Error`] diagnostic. [`Database::recover`] opens only an existing versioned
//! database; versionless partial inventory is never routed through recovery.
//!
//! Every application keyspace uses one fixed persisted format: values below 1 KiB remain inline,
//! while values at or above 1 KiB use separated storage. Separated payloads use LZ4 when the `lz4`
//! feature is enabled and no compression otherwise. Recovery accepts exactly that
//! feature-selected format; no public format override or migration reader exists.
//!
//! Recovery stops at its first failed commit stage and retains database-wide, content-free
//! progress together with the unchanged local cause. Consumers use the stable class and commit
//! state rather than matching internal variants:
//!
//! ```no_run
//! use fjall::{CommitState, Error};
//!
//! fn report_recovery(error: &Error) {
//!     if let (Some(stage), Some(progress)) =
//!         (error.recovery_stage(), error.recovery_progress())
//!     {
//!         eprintln!(
//!             "recovery stopped at {stage:?} after {} durable journal repairs, {} tree finishes, and {} workers",
//!             progress.journal_repairs_completed(),
//!             progress.application_trees_finished(),
//!             progress.workers_started(),
//!         );
//!     }
//!     if error.commit_state() == Some(CommitState::Indeterminate) {
//!         eprintln!("durable state must be verified before another mutation");
//!     }
//! }
//! ```
//!
//! It is not:
//!
//! - A standalone database server
//! - A relational or wide-column database: it has no notion of columns or query language
//!
//! Keys are limited to 65,535 bytes and values to 4,294,967,295 bytes. As is normal with any
//! storage engine, larger keys and values have a bigger performance impact. The configured
//! [`StoragePolicy`] may impose lower limits.
//!
//! ## Journal append footprint
//!
//! [`JournalAppendFootprint`] calculates the conservative maximum bytes an atomic batch can append
//! using Fjall's own journal framing. It does not estimate allocation, compression output, rotation,
//! flushing, or compaction:
//!
//! ```
//! use fjall::JournalAppendFootprint;
//!
//! let footprint = JournalAppendFootprint::try_from_batch_totals(25, 1_328_212, 0)?;
//! assert_eq!(1_328_763, footprint.max_encoded_bytes());
//! # Ok::<_, fjall::Error>(())
//! ```
//!
//! The underlying implementation is Beryl's independently versioned local `lsm-tree` fork; no
//! dependency API is part of Fjall's public boundary.
//!
//! ## Basic usage
//!
//! ```
//! use fjall::{
//!     BlockReadLimits, Config, Database, DatabaseStorageLimits, OwnedRange, PersistMode,
//!     RetainedTopologyLimits, SeparatedValueReadLimits, StoragePolicy, TreeReadLimits,
//! };
//! use std::ops::Bound;
//! #
//! # let folder = tempfile::tempdir().unwrap();
//! let block = BlockReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
//! let values = SeparatedValueReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
//! let topology = RetainedTopologyLimits::new(4_096, 4_096, 4_096, 64)?;
//! let tree = TreeReadLimits::new(u16::MAX.into(), block, values, 64, topology)?;
//! let database = DatabaseStorageLimits::new(
//!     16,
//!     u64::from(u8::MAX),
//!     16,
//!     100_000,
//!     64 * 1_024 * 1_024,
//!     64 * 1_024 * 1_024,
//!     64 * 1_024 * 1_024,
//!     64 * 1_024 * 1_024,
//!     16 * 1_024 * 1_024,
//!     64 * 1_024 * 1_024,
//!     100_000,
//! )?;
//! let policy = StoragePolicy::new(tree, database)?;
//!
//! // A database may contain multiple keyspaces
//! // You should probably only use a single database for your application
//! let db = Database::create(Config::new(policy, folder.path())?)?;
//!
//! // Each keyspace is its own physical LSM-tree
//! let items = db.create_keyspace("my_items")?;
//!
//! // Declare exact batch capacities and choose durability before item allocation
//! let capacity = policy.batch_capacity(1, 1, 5)?;
//! let mut batch = db.batch(capacity, PersistMode::Buffer)?;
//! batch.insert(
//!     &items,
//!     b"a".to_vec().into_boxed_slice(),
//!     b"hello".to_vec().into_boxed_slice(),
//! )?;
//! batch.commit()?;
//!
//! // Inspect exact snapshot metadata before acquiring the selected value
//! let snapshot = db.snapshot()?;
//! let point = snapshot
//!     .point(&items, b"a")?
//!     .expect("the inserted record should be visible");
//! assert_eq!(5, point.stored_value_len());
//! let pair = point.acquire()?;
//! assert_eq!(b"hello", pair.value());
//! drop(pair);
//!
//! // Finite cursors lend one current record from either direction
//! let range = OwnedRange::new(
//!     Bound::Included(b"a".to_vec().into_boxed_slice()),
//!     Bound::Included(b"z".to_vec().into_boxed_slice()),
//! )?;
//! let mut cursor = snapshot.cursor(&items, range)?;
//! let current = cursor.next()?.expect("the range should contain the record");
//! assert_eq!(b"a", current.key());
//! drop(current);
//!
//! // Or remove it again
//! items.remove("a")?;
//!
//! // Sync the journal to disk to make sure data is definitely durable
//! // When the database is dropped, it will try to persist with `PersistMode::SyncAll` as well
//! db.persist(PersistMode::SyncAll)?;
//! #
//! # Ok::<_, fjall::Error>(())
//! ```

#![doc(html_logo_url = "https://raw.githubusercontent.com/fjall-rs/fjall/main/logo.png")]
#![doc(html_favicon_url = "https://raw.githubusercontent.com/fjall-rs/fjall/main/logo.png")]
#![deny(unsafe_code)]
#![deny(clippy::all, missing_docs, clippy::cargo)]
#![deny(clippy::unwrap_used)]
#![deny(clippy::indexing_slicing)]
#![warn(clippy::pedantic, clippy::nursery)]
#![warn(clippy::expect_used)]
#![allow(clippy::missing_const_for_fn, clippy::significant_drop_tightening)]
#![warn(clippy::multiple_crate_versions)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(test)]
macro_rules! fail_iter {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(e) => return Some(Err(e.into())),
        }
    };
}

mod batch;

mod compaction;

mod db_config;

#[cfg(feature = "test-faults")]
#[doc(hidden)]
pub mod drop;

mod db;

mod error;
#[cfg(feature = "test-faults")]
#[doc(hidden)]
pub mod error_whitebox;
mod file;
mod flush;
mod journal;
mod keyspace;
mod locked_file;
mod maintenance;
mod meta_keyspace;
mod poison_dart;
mod read;
mod recovery;
mod snapshot;
mod snapshot_nonce;
mod snapshot_tracker;
mod stats;
mod storage_policy;
mod supervisor;
#[cfg(feature = "test-faults")]
#[doc(hidden)]
pub mod test_faults;
mod version;
mod worker_pool;
mod write_buffer_manager;

pub(crate) type HashMap<K, V> = std::collections::HashMap<K, V, xxhash_rust::xxh3::Xxh3Builder>;

pub(crate) mod config {
    pub use lsm_tree::config::{
        BlockSizePolicy, BloomConstructionPolicy, CompressionPolicy, FilterPolicy,
        FilterPolicyEntry, HashRatioPolicy, PartitioningPolicy, PinningPolicy,
        RestartIntervalPolicy,
    };
}

pub use {
    batch::WriteBatch,
    db::Database,
    db_config::Config,
    error::{
        CommitState, Error, ErrorClass, RecoveryCommitProgress, RecoveryCommitStage, Result,
        StorageResource,
    },
    journal::writer::PersistMode,
    journal::JournalAppendFootprint,
    keyspace::Keyspace,
    read::{CurrentRecord, Cursor, KvPair, OwnedRange, PointRead},
    snapshot::Snapshot,
    storage_policy::{
        BatchCapacity, BlockReadLimits, DatabaseStorageLimits, RetainedTopologyLimits,
        SeparatedValueReadLimits, StoragePolicy, TreeReadLimits,
    },
};

pub(crate) use journal::error::RecoveryError as JournalRecoveryError;
pub(crate) use lsm_tree::{CompressionType, SeqNo, Slice, UserKey};
