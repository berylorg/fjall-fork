// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{take_failure_handler, work_mut, ClaimedMaintenance, MaintenanceManager, QueuedTask};

impl MaintenanceManager {
    pub(crate) fn complete_atomic(
        &self,
        task: &ClaimedMaintenance,
        metadata_debt_remains: bool,
        publish_wake: impl FnOnce() -> crate::Result<()>,
        on_failure: impl FnOnce(crate::Error) -> crate::Error,
    ) -> crate::Result<()> {
        if task.is_recovered() {
            return self.complete_recovered_atomic(
                task,
                metadata_debt_remains,
                publish_wake,
                on_failure,
            );
        }

        let mut state = self.state.lock().expect("lock is poisoned");
        let mut on_failure = Some(on_failure);

        let requeued = match task {
            ClaimedMaintenance::Keyspace(task) => {
                let Some(progress) = state.keyspaces.get_mut(&task.keyspace.id) else {
                    return Err(classify_failure(
                        self,
                        &mut on_failure,
                        crate::Error::unrecoverable(),
                    ));
                };

                let work = work_mut(progress, task.kind);
                if work.active != Some(task.generation) {
                    return Err(classify_failure(
                        self,
                        &mut on_failure,
                        crate::Error::unrecoverable(),
                    ));
                }
                work.active = None;
                work.completed = work.completed.max(task.generation);

                let requeued = work.requested > work.completed;
                if requeued {
                    work.queued = true;
                    state.queue.push_back(QueuedTask::Keyspace {
                        keyspace_id: task.keyspace.id,
                        kind: task.kind,
                    });
                }
                requeued
            }
            ClaimedMaintenance::Metadata(task) => {
                let work = &mut state.metadata;
                if work.active != Some(task.generation) {
                    return Err(classify_failure(
                        self,
                        &mut on_failure,
                        crate::Error::unrecoverable(),
                    ));
                }
                work.active = None;
                if !metadata_debt_remains {
                    work.completed = work.completed.max(task.generation);
                }

                let requeued = metadata_debt_remains || work.requested > work.completed;
                if requeued {
                    work.queued = true;
                    state.queue.push_back(QueuedTask::Metadata);
                }
                requeued
            }
        };

        if requeued {
            #[cfg(feature = "test-faults")]
            if matches!(task, ClaimedMaintenance::Metadata(_)) {
                crate::test_faults::maybe_pause_metadata_requeue_wake();
            }
            if let Err(error) = publish_wake() {
                return Err(classify_failure(self, &mut on_failure, error));
            }
        }

        self.changed.notify_all();
        Ok(())
    }
}

fn classify_failure<F>(
    manager: &MaintenanceManager,
    handler: &mut Option<F>,
    error: crate::Error,
) -> crate::Error
where
    F: FnOnce(crate::Error) -> crate::Error,
{
    let error = take_failure_handler(handler, error);
    manager.changed.notify_all();
    error
}
