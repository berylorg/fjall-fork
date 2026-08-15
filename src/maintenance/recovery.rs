// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    work_mut, ClaimedMaintenance, ClaimedMetadataTask, ClaimedTask, MaintenanceKind,
    MaintenanceManager, MaintenanceState, QueuedTask,
};
use crate::Keyspace;

mod plan;

pub(crate) use plan::RecoveredMaintenancePlan;

#[cfg(feature = "test-faults")]
pub(crate) use plan::RecoveredMaintenanceSnapshot;

use plan::{RecoveredPlanItem, RecoveredPlanOwner};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MaintenanceOrigin {
    Runtime,
    Recovered,
}

impl ClaimedMaintenance {
    pub(crate) fn origin(&self) -> MaintenanceOrigin {
        match self {
            Self::Keyspace(task) => task.origin,
            Self::Metadata(task) => task.origin,
        }
    }

    pub(crate) fn is_recovered(&self) -> bool {
        self.origin() == MaintenanceOrigin::Recovered
    }
}

impl MaintenanceManager {
    pub(crate) fn install_recovered_plan(
        &self,
        mut plan: RecoveredMaintenancePlan,
    ) -> crate::Result<u64> {
        let mut state = self.state.lock().expect("lock is poisoned");
        if state.shutting_down
            || state.recovered_plan.is_some()
            || state.keyspaces.len() != plan.application_keyspace_count
            || state
                .queue
                .iter()
                .any(|task| matches!(task, QueuedTask::RecoveredPlan))
        {
            return Err(crate::Error::unrecoverable());
        }

        if plan.metadata_pending {
            validate_install_target(&state.metadata)?;
        }
        for keyspace_id in &plan.flush_ids {
            let progress = state
                .keyspaces
                .get(keyspace_id)
                .ok_or(crate::Error::unrecoverable())?;
            progress
                .keyspace
                .upgrade()
                .ok_or(crate::Error::unrecoverable())?;
            validate_install_target(super::work(progress, MaintenanceKind::Flush))?;
        }

        if plan.metadata_pending {
            install_target(&mut state.metadata);
        }
        for keyspace_id in &plan.flush_ids {
            let progress = state
                .keyspaces
                .get_mut(keyspace_id)
                .expect("recovered plan IDs were validated");
            install_target(work_mut(progress, MaintenanceKind::Flush));
        }

        let item_count = plan.item_count();
        debug_assert_eq!(plan.owner, RecoveredPlanOwner::Idle);
        if item_count == 0 {
            plan.initial_publication_available = false;
        }
        state.recovered_plan = Some(plan);
        self.changed.notify_all();
        Ok(item_count)
    }

    pub(crate) fn publish_initial_recovered_plan_atomic(
        &self,
        publish_wake: impl FnOnce() -> crate::Result<()>,
    ) -> crate::Result<bool> {
        let mut state = self.state.lock().expect("lock is poisoned");
        let Some(plan) = state.recovered_plan.as_ref() else {
            return Ok(false);
        };
        if !plan.initial_publication_available {
            if plan.item_count == 0 || plan.initial_wake_published {
                return Ok(false);
            }
            return Err(crate::Error::unrecoverable());
        }
        if plan.owner != RecoveredPlanOwner::Idle
            || state
                .queue
                .iter()
                .any(|queued| matches!(queued, QueuedTask::RecoveredPlan))
        {
            return Err(crate::Error::unrecoverable());
        }

        if let Err(error) = publish_wake() {
            self.changed.notify_all();
            return Err(error);
        }
        let plan = state
            .recovered_plan
            .as_mut()
            .expect("the validated recovered plan remains installed");
        plan.owner = RecoveredPlanOwner::Queued;
        plan.initial_publication_available = false;
        plan.initial_wake_published = true;
        state.queue.push_back(QueuedTask::RecoveredPlan);
        self.changed.notify_all();
        Ok(true)
    }

    #[cfg(feature = "test-faults")]
    pub(crate) fn recovered_plan_snapshot(&self) -> Option<RecoveredMaintenanceSnapshot> {
        let state = self.state.lock().expect("lock is poisoned");
        state
            .recovered_plan
            .as_ref()
            .map(RecoveredMaintenancePlan::snapshot)
    }
}

fn complete_recovered_item(
    state: &mut MaintenanceState,
    task: &ClaimedMaintenance,
    metadata_debt_remains: bool,
) -> crate::Result<()> {
    let plan = state
        .recovered_plan
        .as_ref()
        .ok_or(crate::Error::unrecoverable())?;
    if plan.owner != RecoveredPlanOwner::Active {
        return Err(crate::Error::unrecoverable());
    }

    match (plan.current_item(), task) {
        (Some(RecoveredPlanItem::Metadata), ClaimedMaintenance::Metadata(task)) => {
            let work = &mut state.metadata;
            if !work.plan_owned || work.active != Some(task.generation) {
                return Err(crate::Error::unrecoverable());
            }
            work.active = None;
            if !metadata_debt_remains {
                work.completed = work.completed.max(task.generation);
            }

            if metadata_debt_remains || work.requested > work.completed {
                work.queued = true;
            } else {
                work.queued = false;
                work.plan_owned = false;
                advance_plan(state);
            }
            Ok(())
        }
        (Some(RecoveredPlanItem::Flush(keyspace_id)), ClaimedMaintenance::Keyspace(task))
            if keyspace_id == task.keyspace.id && task.kind == MaintenanceKind::Flush =>
        {
            let canonical = state
                .keyspaces
                .get(&keyspace_id)
                .and_then(|progress| progress.keyspace.upgrade())
                .map(Keyspace)
                .ok_or(crate::Error::unrecoverable())?;
            if !canonical.same_handle(&task.keyspace) {
                return Err(crate::Error::unrecoverable());
            }

            let progress = state
                .keyspaces
                .get_mut(&keyspace_id)
                .expect("the recovered keyspace was just resolved");
            let work = work_mut(progress, MaintenanceKind::Flush);
            if !work.plan_owned || work.active != Some(task.generation) {
                return Err(crate::Error::unrecoverable());
            }
            work.active = None;
            work.completed = work.completed.max(task.generation);

            if work.requested > work.completed {
                work.queued = true;
            } else {
                work.queued = false;
                work.plan_owned = false;
                advance_plan(state);
            }
            Ok(())
        }
        _ => Err(crate::Error::unrecoverable()),
    }
}

fn advance_plan(state: &mut MaintenanceState) {
    state
        .recovered_plan
        .as_mut()
        .expect("the recovered plan remains installed")
        .advance();
}

fn classify_failure<F>(
    manager: &MaintenanceManager,
    handler: &mut Option<F>,
    error: crate::Error,
) -> crate::Error
where
    F: FnOnce(crate::Error) -> crate::Error,
{
    let error = super::take_failure_handler(handler, error);
    manager.changed.notify_all();
    error
}

fn validate_install_target(work: &super::WorkProgress) -> crate::Result<()> {
    if work.queued
        || work.active.is_some()
        || work.plan_owned
        || work.requested != work.completed
        || work.requested.checked_add(1).is_none()
    {
        return Err(crate::Error::unrecoverable());
    }
    Ok(())
}

fn install_target(work: &mut super::WorkProgress) {
    work.requested = work
        .requested
        .checked_add(1)
        .expect("the recovered generation was validated");
    work.queued = true;
    work.plan_owned = true;
}

pub(super) fn claim_recovered(state: &mut MaintenanceState) -> Option<ClaimedMaintenance> {
    {
        let plan = state.recovered_plan.as_mut()?;
        if plan.owner != RecoveredPlanOwner::Queued {
            return None;
        }
        plan.owner = RecoveredPlanOwner::Active;
        plan.initial_publication_available = false;
    }

    let item = state.recovered_plan.as_ref()?.current_item();
    match item {
        Some(RecoveredPlanItem::Metadata) => {
            let work = &mut state.metadata;
            assert!(
                work.plan_owned && work.queued && work.active.is_none(),
                "recovered metadata ownership must match the plan"
            );
            work.queued = false;
            work.active = Some(work.requested);
            return Some(ClaimedMaintenance::Metadata(ClaimedMetadataTask {
                generation: work.requested,
                origin: MaintenanceOrigin::Recovered,
            }));
        }
        Some(RecoveredPlanItem::Flush(keyspace_id)) => {
            let keyspace = state
                .keyspaces
                .get(&keyspace_id)
                .and_then(|progress| progress.keyspace.upgrade())
                .map(Keyspace)
                .expect("a recovered flush plan retains every application keyspace");

            let progress = state
                .keyspaces
                .get_mut(&keyspace_id)
                .expect("the recovered keyspace was just resolved");
            let work = work_mut(progress, MaintenanceKind::Flush);
            assert!(
                work.plan_owned && work.queued && work.active.is_none(),
                "recovered flush ownership must match the plan"
            );
            work.queued = false;
            work.active = Some(work.requested);
            return Some(ClaimedMaintenance::Keyspace(ClaimedTask {
                keyspace,
                kind: MaintenanceKind::Flush,
                generation: work.requested,
                rotation_memtable: None,
                origin: MaintenanceOrigin::Recovered,
            }));
        }
        None => {
            state
                .recovered_plan
                .as_mut()
                .expect("the recovered plan remains installed")
                .owner = RecoveredPlanOwner::Idle;
            return None;
        }
    }
}

pub(super) fn abandon_recovered(state: &mut MaintenanceState, task: &ClaimedMaintenance) {
    let Some(plan) = state.recovered_plan.as_ref() else {
        return;
    };
    if plan.owner != RecoveredPlanOwner::Active {
        return;
    }

    match task {
        ClaimedMaintenance::Metadata(task) => {
            assert_eq!(
                plan.current_item(),
                Some(RecoveredPlanItem::Metadata),
                "abandoned metadata must be the active recovered item"
            );
            if state.metadata.active == Some(task.generation) {
                state.metadata.active = None;
            }
        }
        ClaimedMaintenance::Keyspace(task) => {
            assert_eq!(
                plan.current_item(),
                Some(RecoveredPlanItem::Flush(task.keyspace.id)),
                "abandoned flush must be the active recovered item"
            );
            if let Some(progress) = state.keyspaces.get_mut(&task.keyspace.id) {
                let work = work_mut(progress, task.kind);
                if work.active == Some(task.generation) {
                    work.active = None;
                }
            }
        }
    }

    state
        .recovered_plan
        .as_mut()
        .expect("the recovered plan remains installed")
        .owner = RecoveredPlanOwner::Idle;
}

impl MaintenanceManager {
    pub(super) fn complete_recovered_atomic(
        &self,
        task: &ClaimedMaintenance,
        metadata_debt_remains: bool,
        publish_wake: impl FnOnce() -> crate::Result<()>,
        on_failure: impl FnOnce(crate::Error) -> crate::Error,
    ) -> crate::Result<()> {
        let mut state = self.state.lock().expect("lock is poisoned");
        let mut on_failure = Some(on_failure);

        if let Err(error) = complete_recovered_item(&mut state, task, metadata_debt_remains) {
            return Err(classify_failure(self, &mut on_failure, error));
        }

        let has_more = state
            .recovered_plan
            .as_ref()
            .is_some_and(|plan| plan.current_item().is_some());
        if has_more {
            if state
                .queue
                .iter()
                .any(|queued| matches!(queued, QueuedTask::RecoveredPlan))
            {
                return Err(classify_failure(
                    self,
                    &mut on_failure,
                    crate::Error::unrecoverable(),
                ));
            }
            state
                .recovered_plan
                .as_mut()
                .expect("the recovered plan remains installed")
                .owner = RecoveredPlanOwner::Queued;
            state.queue.push_back(QueuedTask::RecoveredPlan);
        } else {
            state
                .recovered_plan
                .as_mut()
                .expect("the recovered plan remains installed")
                .owner = RecoveredPlanOwner::Idle;
        }

        if !state.queue.is_empty() {
            #[cfg(feature = "test-faults")]
            if has_more {
                crate::test_faults::maybe_pause_recovered_maintenance_rearm();
            }
            if let Err(error) = publish_wake() {
                return Err(classify_failure(self, &mut on_failure, error));
            }
        }

        self.changed.notify_all();
        Ok(())
    }
}
