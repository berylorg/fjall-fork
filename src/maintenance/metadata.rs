// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    take_failure_handler, MaintenanceManager, MetadataMaintenanceTarget,
    MetadataWaiterRegistration, QueuedTask,
};

impl MaintenanceManager {
    pub(crate) fn request_metadata_atomic(
        &self,
        check_health: impl FnOnce() -> crate::Result<()>,
        publish_wake: impl FnOnce() -> crate::Result<()>,
        on_failure: impl FnOnce(crate::Error) -> crate::Error,
    ) -> crate::Result<MetadataMaintenanceTarget> {
        let mut state = self.state.lock().expect("lock is poisoned");
        let mut on_failure = Some(on_failure);

        if let Err(error) = check_health() {
            return Err(classify_failure(self, &mut on_failure, error));
        }
        if state.shutting_down {
            return Err(classify_failure(
                self,
                &mut on_failure,
                crate::Error::maintenance_shutdown(),
            ));
        }

        let requested = match state.metadata.requested.checked_add(1) {
            Some(requested) => requested,
            None => {
                return Err(classify_failure(
                    self,
                    &mut on_failure,
                    crate::Error::maintenance_generation_exhausted(),
                ));
            }
        };
        state.metadata.requested = requested;

        let enqueued = !state.metadata.queued && state.metadata.active.is_none();
        if enqueued {
            state.metadata.queued = true;
            state.queue.push_back(QueuedTask::Metadata);
            #[cfg(feature = "test-faults")]
            crate::test_faults::maybe_pause_metadata_scheduling();
            if let Err(error) = publish_wake() {
                return Err(classify_failure(self, &mut on_failure, error));
            }
        }

        self.changed.notify_all();
        Ok(MetadataMaintenanceTarget {
            generation: requested,
        })
    }

    pub(crate) fn wait_metadata(
        &self,
        target: MetadataMaintenanceTarget,
        mut terminal: impl FnMut() -> Option<crate::Error>,
    ) -> crate::Result<()> {
        {
            let mut state = self.state.lock().expect("lock is poisoned");
            state.metadata.waiters = state
                .metadata
                .waiters
                .checked_add(1)
                .ok_or(crate::Error::maintenance_generation_exhausted())?;
            self.changed.notify_all();
        }
        let _registration = MetadataWaiterRegistration { manager: self };

        let mut state = self.state.lock().expect("lock is poisoned");
        loop {
            if let Some(error) = terminal() {
                return Err(error);
            }
            if state.metadata.completed >= target.generation {
                return Ok(());
            }

            state = self.changed.wait(state).expect("lock is poisoned");
        }
    }

    pub(crate) fn pending_metadata_target(&self) -> Option<MetadataMaintenanceTarget> {
        let state = self.state.lock().expect("lock is poisoned");
        let work = &state.metadata;
        (work.requested > work.completed).then_some(MetadataMaintenanceTarget {
            generation: work.requested,
        })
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
