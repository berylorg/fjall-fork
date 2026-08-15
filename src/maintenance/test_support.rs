// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    work, MaintenanceKind, MaintenanceManager, MaintenanceTarget, MetadataMaintenanceTarget,
};
use crate::Keyspace;

impl MaintenanceManager {
    pub(crate) fn wait_for_generation(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
        generation: u64,
        terminal: impl FnMut() -> Option<crate::Error>,
    ) -> crate::Result<()> {
        self.wait(
            keyspace,
            MaintenanceTarget {
                keyspace_id: keyspace.id,
                kind,
                generation,
            },
            terminal,
        )
    }

    pub(crate) fn wait_for_metadata_generation(
        &self,
        generation: u64,
        terminal: impl FnMut() -> Option<crate::Error>,
    ) -> crate::Result<()> {
        self.wait_metadata(MetadataMaintenanceTarget { generation }, terminal)
    }

    pub(crate) fn wait_for_waiters(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
        expected: usize,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut state = self.state.lock().expect("lock is poisoned");
        loop {
            let waiters = state
                .keyspaces
                .get(&keyspace.id)
                .map_or(0, |progress| work(progress, kind).waiters);
            if waiters >= expected {
                return true;
            }

            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let waited = self.changed.wait_timeout(state, deadline - now);
            state = match waited {
                Ok((state, _)) => state,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    pub(crate) fn wait_for_metadata_waiters(
        &self,
        expected: usize,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut state = self.state.lock().expect("lock is poisoned");
        loop {
            if state.metadata.waiters >= expected {
                return true;
            }

            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let waited = self.changed.wait_timeout(state, deadline - now);
            state = match waited {
                Ok((state, _)) => state,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }

    pub(crate) fn progress_snapshot(
        &self,
        keyspace: &Keyspace,
        kind: MaintenanceKind,
    ) -> Option<(u64, u64, bool, bool, usize)> {
        let state = self.state.lock().expect("lock is poisoned");
        let progress = state.keyspaces.get(&keyspace.id)?;
        let work = work(progress, kind);
        Some((
            work.requested,
            work.completed,
            work.queued,
            work.active.is_some(),
            work.waiters,
        ))
    }

    pub(crate) fn metadata_progress_snapshot(&self) -> (u64, u64, bool, bool, usize) {
        let state = self.state.lock().expect("lock is poisoned");
        let work = &state.metadata;
        (
            work.requested,
            work.completed,
            work.queued,
            work.active.is_some(),
            work.waiters,
        )
    }
}
