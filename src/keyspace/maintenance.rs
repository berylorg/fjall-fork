// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{write_delay::perform_write_stall, Keyspace};
use crate::maintenance::{MaintenanceKind, MaintenancePayload, MaintenanceTarget};
use lsm_tree::AbstractTree;
use std::sync::MutexGuard;

impl Keyspace {
    pub(crate) fn inner_rotate_memtable(
        &self,
        journal_writer: MutexGuard<'_, crate::journal::writer::Writer>,
        memtable_id: lsm_tree::MemtableId,
    ) -> crate::Result<Option<MaintenanceTarget>> {
        log::debug!("Rotating keyspace {:?}", self.name);

        self.supervisor.ensure_live_keyspace(self)?;
        self.check_health()?;

        if self.tree.active_memtable().id() != memtable_id {
            return Ok(None);
        }

        let Some(_) = self
            .tree
            .rotate_memtable()
            .map_err(crate::Error::from_storage_mutation)?
        else {
            log::debug!("Got no sealed memtable, someone beat us to it");
            return Ok(None);
        };

        drop(journal_writer);

        #[cfg(feature = "test-faults")]
        crate::test_faults::maybe_pause_rotation_before_flush_request();

        let flush_target = self.supervisor.request_maintenance(
            self,
            MaintenanceKind::Flush,
            MaintenancePayload::None,
            &self.worker_messager,
        )?;

        {
            // NOTE: If the difference between watermark is too large, and
            // we never opened a snapshot, we need to pull the watermark up
            //
            // https://github.com/fjall-rs/fjall/discussions/85
            self.supervisor.snapshot_tracker.pullup();
            self.supervisor.snapshot_tracker.gc();

            for keyspace in self
                .supervisor
                .keyspaces
                .read()
                .expect("lock is poisoned")
                .values()
            {
                if let Err(error) = keyspace.tree.get_version_history_lock().maintenance(
                    keyspace.path(),
                    self.supervisor.snapshot_tracker.get_seqno_safe_to_gc(),
                ) {
                    log::warn!(
                        "Version history GC failed for keyspace {:?}: {error:?}",
                        keyspace.name,
                    );
                }
            }
        }

        #[expect(clippy::expect_used)]
        let evicted = self
            .supervisor
            .journal_manager
            .write()
            .expect("lock is poisoned")
            .maintenance()?;
        if evicted {
            self.supervisor.notify_journal_progress();
        }

        Ok(Some(flush_target))
    }

    pub(super) fn check_health(&self) -> crate::Result<()> {
        self.supervisor.check_mutation_health()
    }

    fn check_write_halt(&self) -> crate::Result<()> {
        while self.tree.l0_run_count() >= 30 {
            self.check_health()?;
            let target = self
                .supervisor
                .maintenance
                .pending_target(self, MaintenanceKind::Compact)
                .map_or_else(
                    || {
                        self.supervisor.request_maintenance(
                            self,
                            MaintenanceKind::Compact,
                            MaintenancePayload::None,
                            &self.worker_messager,
                        )
                    },
                    Ok,
                )?;
            self.supervisor.wait_for_maintenance(self, target)?;
        }

        Ok(())
    }

    pub(crate) fn local_backpressure(&self) -> crate::Result<bool> {
        self.check_health()?;

        let mut throttled = self.supervisor.apply_journal_backpressure()?;
        let l0_run_count = self.tree.l0_run_count();

        if l0_run_count >= 20 {
            perform_write_stall(l0_run_count);
            self.check_write_halt()?;
            throttled = true;
        }

        while self.tree.sealed_memtable_count() >= 4 {
            self.check_health()?;
            log::debug!(
                "Halting writes because we have 4+ sealed memtables in {:?} queued up",
                self.name,
            );
            let target = self
                .supervisor
                .maintenance
                .pending_target(self, MaintenanceKind::Flush)
                .map_or_else(
                    || {
                        self.supervisor.request_maintenance(
                            self,
                            MaintenanceKind::Flush,
                            MaintenancePayload::None,
                            &self.worker_messager,
                        )
                    },
                    Ok,
                )?;
            self.supervisor.wait_for_maintenance(self, target)?;
            throttled = true;
        }

        Ok(throttled)
    }

    pub(crate) fn request_rotation(&self) -> crate::Result<MaintenanceTarget> {
        let lock = self.tree.get_version_history_lock();
        let latest_version = lock.latest_version();
        let active_memtable = &latest_version.active_memtable;

        self.supervisor.request_maintenance(
            self,
            MaintenanceKind::Rotate,
            MaintenancePayload::Rotation(active_memtable.id()),
            &self.worker_messager,
        )
    }

    pub(crate) fn check_memtable_rotate(&self, size: u64) {
        if size > self.config.max_memtable_size {
            if let Err(error) = self.request_rotation() {
                log::error!(
                    "Failed to retain rotation work for keyspace {:?}: {error:?}",
                    self.name,
                );
            }
        }
    }

    pub(super) fn post_write_maintenance(&self, memtable_size: u64) {
        self.check_memtable_rotate(memtable_size);
    }
}
