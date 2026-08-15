// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::keyspace::InternalKeyspaceId;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RecoveredPlanOwner {
    Idle,
    Queued,
    Active,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RecoveredPlanItem {
    Metadata,
    Flush(InternalKeyspaceId),
}

#[derive(Debug)]
pub(crate) struct RecoveredMaintenancePlan {
    pub(super) application_keyspace_count: usize,
    pub(super) metadata_pending: bool,
    pub(super) flush_ids: Vec<InternalKeyspaceId>,
    pub(super) flush_cursor: usize,
    pub(super) completed_items: u64,
    pub(super) item_count: u64,
    pub(super) owner: RecoveredPlanOwner,
    pub(super) initial_publication_available: bool,
    pub(super) initial_wake_published: bool,
}

impl RecoveredMaintenancePlan {
    pub(crate) fn new(
        application_keyspace_count: usize,
        metadata_pending: bool,
        flush_ids: Vec<InternalKeyspaceId>,
    ) -> crate::Result<Self> {
        if flush_ids.len() > application_keyspace_count
            || flush_ids.first() == Some(&0)
            || flush_ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(crate::Error::unrecoverable());
        }

        let flush_count =
            u64::try_from(flush_ids.len()).map_err(|_| crate::Error::unrecoverable())?;
        let item_count = flush_count
            .checked_add(u64::from(metadata_pending))
            .ok_or(crate::Error::unrecoverable())?;
        let has_work = item_count > 0;

        Ok(Self {
            application_keyspace_count,
            metadata_pending,
            flush_ids,
            flush_cursor: 0,
            completed_items: 0,
            item_count,
            owner: RecoveredPlanOwner::Idle,
            initial_publication_available: has_work,
            initial_wake_published: false,
        })
    }

    pub(crate) const fn item_count(&self) -> u64 {
        self.item_count
    }

    pub(super) fn current_item(&self) -> Option<RecoveredPlanItem> {
        if self.metadata_pending {
            return Some(RecoveredPlanItem::Metadata);
        }
        self.flush_ids
            .get(self.flush_cursor)
            .copied()
            .map(RecoveredPlanItem::Flush)
    }

    pub(super) fn advance(&mut self) {
        if self.metadata_pending {
            self.metadata_pending = false;
        } else {
            self.flush_cursor = self
                .flush_cursor
                .checked_add(1)
                .expect("the recovered flush cursor is bounded by its IDs");
        }
        self.completed_items = self
            .completed_items
            .checked_add(1)
            .expect("the recovered cursor is bounded by its item count");
    }

    #[cfg(feature = "test-faults")]
    pub(super) fn snapshot(&self) -> RecoveredMaintenanceSnapshot {
        let flush_cursor =
            u64::try_from(self.flush_cursor).expect("the admitted cursor fits in u64");
        let flush_count =
            u64::try_from(self.flush_ids.len()).expect("the admitted flush count fits in u64");
        RecoveredMaintenanceSnapshot {
            total_items: self.item_count,
            completed_prefix: self.completed_items,
            remaining_metadata_items: u64::from(self.metadata_pending),
            remaining_application_items: flush_count
                .checked_sub(flush_cursor)
                .expect("the recovered cursor remains within the plan"),
            owner_queued: self.owner == RecoveredPlanOwner::Queued,
            owner_active: self.owner == RecoveredPlanOwner::Active,
            initial_wake_published: self.initial_wake_published,
        }
    }
}

#[cfg(feature = "test-faults")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecoveredMaintenanceSnapshot {
    pub(crate) total_items: u64,
    pub(crate) completed_prefix: u64,
    pub(crate) remaining_metadata_items: u64,
    pub(crate) remaining_application_items: u64,
    pub(crate) owner_queued: bool,
    pub(crate) owner_active: bool,
    pub(crate) initial_wake_published: bool,
}
