// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{Mutex, MutexGuard, OnceLock};

/// Removes an exact canonical keyspace from its generation's live registry.
///
/// The retained input handle becomes stale and can exercise same-generation identity rejection.
#[doc(hidden)]
pub fn detach_live_keyspace(
    database: &crate::Database,
    keyspace: &crate::Keyspace,
) -> crate::Result<()> {
    let _administration = database
        .supervisor
        .keyspace_administration_lock
        .lock()
        .expect("lock is poisoned");
    database.supervisor.ensure_live_keyspace(keyspace)?;
    let removed = database
        .supervisor
        .keyspaces
        .write()
        .expect("lock is poisoned")
        .remove(keyspace.name())
        .ok_or_else(crate::Error::unrecoverable)?;
    debug_assert!(removed.same_handle(keyspace));
    Ok(())
}

#[derive(Clone, Copy)]
struct ArmedAcquisition {
    generation: u64,
    remaining: u64,
}

#[derive(Default)]
struct AcquisitionRegistry {
    next_generation: u64,
    armed: Option<ArmedAcquisition>,
}

static ACQUISITION_FAULT: OnceLock<Mutex<AcquisitionRegistry>> = OnceLock::new();

/// Guard for one injected cursor-selection failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms an unconsumed fault"]
pub struct CursorSelectionFaultGuard {
    _inner: lsm_tree::test_faults::FaultGuard,
}

/// Fails the next dependency cursor record selection.
#[doc(hidden)]
#[must_use]
pub fn fail_next_cursor_selection() -> CursorSelectionFaultGuard {
    CursorSelectionFaultGuard {
        _inner: lsm_tree::test_faults::arm_once(lsm_tree::test_faults::Fault::CursorSelection, 1),
    }
}

/// Guard for one occurrence-addressed read-acquisition failure.
#[doc(hidden)]
#[must_use = "dropping the guard disarms an unconsumed fault"]
pub struct ReadAcquisitionFaultGuard {
    generation: u64,
}

impl Drop for ReadAcquisitionFaultGuard {
    fn drop(&mut self) {
        let mut registry =
            lock(ACQUISITION_FAULT.get_or_init(|| Mutex::new(AcquisitionRegistry::default())));
        if registry
            .armed
            .is_some_and(|armed| armed.generation == self.generation)
        {
            registry.armed = None;
        }
    }
}

/// Fails the selected one-based occurrence of exact read acquisition.
///
/// # Panics
///
/// Panics when `occurrence` is zero or the process-local generation counter is exhausted.
#[doc(hidden)]
#[must_use]
pub fn fail_read_acquisition_at(occurrence: u64) -> ReadAcquisitionFaultGuard {
    assert!(occurrence > 0, "fault occurrence must be greater than zero");
    let mut registry =
        lock(ACQUISITION_FAULT.get_or_init(|| Mutex::new(AcquisitionRegistry::default())));
    registry.next_generation = registry
        .next_generation
        .checked_add(1)
        .expect("read-acquisition fault generation counter exhausted");
    let generation = registry.next_generation;
    registry.armed = Some(ArmedAcquisition {
        generation,
        remaining: occurrence,
    });
    ReadAcquisitionFaultGuard { generation }
}

pub(crate) fn maybe_fail_read_acquisition() -> std::io::Result<()> {
    let mut registry =
        lock(ACQUISITION_FAULT.get_or_init(|| Mutex::new(AcquisitionRegistry::default())));
    match &mut registry.armed {
        Some(armed) if armed.remaining > 1 => {
            armed.remaining -= 1;
            Ok(())
        }
        Some(_) => {
            registry.armed = None;
            Err(std::io::Error::other(
                "injected exact read-acquisition failure",
            ))
        }
        None => Ok(()),
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
