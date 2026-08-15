// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

/// Identifies the recovery commit stage that failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RecoveryCommitStage {
    /// Final journal identity and filesystem revalidation.
    JournalRevalidation,

    /// Final keyspace identity and filesystem revalidation.
    KeyspaceRevalidation,

    /// Synchronization of one admitted journal file during pre-mutation reconciliation.
    JournalFileReconciliation {
        /// Journal file being reconciled.
        journal_id: u64,
    },

    /// Synchronization of the database directory during pre-mutation reconciliation.
    DatabaseDirectoryReconciliation,

    /// Synchronization of the keyspace directory during pre-mutation reconciliation.
    KeyspaceDirectoryReconciliation,

    /// Repair of one admitted journal.
    JournalRepair {
        /// Journal being repaired.
        journal_id: u64,
    },

    /// Publication of the active journal.
    ActiveJournalPublication {
        /// Active journal being published.
        journal_id: u64,
    },

    /// Persistence of the active journal.
    ActiveJournalPersist {
        /// Active journal being persisted.
        journal_id: u64,
    },

    /// Finishing the prepared metadata tree.
    MetadataTree,

    /// Finishing one prepared application tree.
    ApplicationTree {
        /// Application keyspace being finished.
        keyspace_id: u64,
    },

    /// Removal of one proven orphan keyspace.
    OrphanKeyspace {
        /// Orphan keyspace being removed.
        keyspace_id: u64,
    },

    /// Synchronization of the keyspace directory after retiring one orphan keyspace.
    KeyspaceDirectorySync {
        /// Orphan keyspace whose retirement is being synchronized.
        keyspace_id: u64,
    },

    /// Retirement of one immediately retireable sealed journal.
    SealedJournalRetirement {
        /// Sealed journal being retired.
        journal_id: u64,
    },

    /// Synchronization of the journal directory after one journal mutation.
    JournalDirectorySync {
        /// Journal whose directory entry was mutated.
        journal_id: u64,
    },

    /// Installation of one recovered runtime keyspace.
    RuntimeKeyspace {
        /// Application keyspace being installed.
        keyspace_id: u64,
    },

    /// Installation of one recovered maintenance item.
    RecoveredMaintenance,

    /// Startup of one maintenance worker.
    WorkerStartup {
        /// Zero-based worker index.
        worker_index: usize,
    },

    /// Publication of the initial recovery maintenance wake.
    RecoveryWakePublication,
}

/// Fixed-shape, content-free progress through recovery commit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RecoveryCommitProgress {
    pub(crate) journal_repairs_completed: u64,
    pub(crate) active_journal_ready: bool,
    pub(crate) metadata_tree_finished: bool,
    pub(crate) application_trees_finished: u64,
    pub(crate) orphan_keyspaces_retired: u64,
    pub(crate) sealed_journals_retired: u64,
    pub(crate) runtime_keyspaces_installed: u64,
    pub(crate) recovered_maintenance_items: u64,
    pub(crate) workers_started: usize,
    pub(crate) recovery_wake_published: bool,
}

impl RecoveryCommitProgress {
    /// Returns the number of admitted journal repairs completed through their file durability
    /// barriers.
    #[must_use]
    pub const fn journal_repairs_completed(&self) -> u64 {
        self.journal_repairs_completed
    }

    /// Returns whether the active journal is published and persisted.
    #[must_use]
    pub const fn active_journal_ready(&self) -> bool {
        self.active_journal_ready
    }

    /// Returns whether the prepared metadata tree is finished.
    #[must_use]
    pub const fn metadata_tree_finished(&self) -> bool {
        self.metadata_tree_finished
    }

    /// Returns the number of prepared application trees already finished.
    #[must_use]
    pub const fn application_trees_finished(&self) -> u64 {
        self.application_trees_finished
    }

    /// Returns the number of orphan keyspaces retired through their directory durability barriers.
    #[must_use]
    pub const fn orphan_keyspaces_retired(&self) -> u64 {
        self.orphan_keyspaces_retired
    }

    /// Returns the number of sealed journals retired through their directory durability barriers.
    #[must_use]
    pub const fn sealed_journals_retired(&self) -> u64 {
        self.sealed_journals_retired
    }

    /// Returns the number of recovered runtime keyspaces already installed.
    #[must_use]
    pub const fn runtime_keyspaces_installed(&self) -> u64 {
        self.runtime_keyspaces_installed
    }

    /// Returns the number of recovered maintenance items already installed.
    #[must_use]
    pub const fn recovered_maintenance_items(&self) -> u64 {
        self.recovered_maintenance_items
    }

    /// Returns the number of maintenance workers already started.
    #[must_use]
    pub const fn workers_started(&self) -> usize {
        self.workers_started
    }

    /// Returns whether the initial recovery maintenance wake was published.
    #[must_use]
    pub const fn recovery_wake_published(&self) -> bool {
        self.recovery_wake_published
    }
}
