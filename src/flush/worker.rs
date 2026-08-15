// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    flush::Task, snapshot_tracker::SnapshotTracker, stats::Stats,
    write_buffer_manager::WriteBufferManager,
};
use lsm_tree::AbstractTree;

pub(crate) struct FlushOutcome {
    pub(crate) committed: bool,
    pub(crate) result: crate::Result<()>,
}

/// Runs flush logic.
pub fn run(
    task: &Task,
    write_buffer_manager: &WriteBufferManager,
    snapshot_tracker: &SnapshotTracker,
    _stats: &Stats,
) -> FlushOutcome {
    log::debug!("Flushing keyspace {:?}", task.keyspace.name);

    let gc_watermark = snapshot_tracker.get_seqno_safe_to_gc();

    let flush_lock = task.keyspace.tree.get_flush_lock();

    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_pause_flush_publication();

    match task.keyspace.tree.flush(&flush_lock, gc_watermark) {
        Ok(Some(flushed_charge)) => {
            write_buffer_manager.retire(flushed_charge);

            log::debug!("Flush completed");
            FlushOutcome {
                committed: true,
                result: Ok(()),
            }
        }
        Ok(None) => {
            log::trace!("Flush did not return a table");
            FlushOutcome {
                committed: false,
                result: Ok(()),
            }
        }
        Err(error) => {
            let committed = matches!(
                error,
                lsm_tree::Error::FlushDurabilityAfterCommit { .. }
                    | lsm_tree::Error::FlushMaintenanceAfterCommit { .. }
            );
            if let lsm_tree::Error::FlushDurabilityAfterCommit { flushed_charge, .. }
            | lsm_tree::Error::FlushMaintenanceAfterCommit { flushed_charge, .. } = &error
            {
                write_buffer_manager.retire(*flushed_charge);
            }
            log::error!("Flush error: {error:?}");
            FlushOutcome {
                committed,
                result: Err(crate::Error::from_storage_mutation(error)),
            }
        }
    }
}
