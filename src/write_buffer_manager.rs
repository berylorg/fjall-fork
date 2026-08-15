// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use lsm_tree::{MemtableCharge, MemtableMutationOutcome};
use std::sync::{Arc, Mutex};

/// Tracks exact latest-installed logical memtable charge across the database.
#[derive(Clone, Default, Debug)]
pub(crate) struct WriteBufferManager(Arc<Mutex<MemtableCharge>>);

impl WriteBufferManager {
    pub(crate) fn charge(&self) -> MemtableCharge {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn payload_bytes(&self) -> u64 {
        self.charge().payload_bytes()
    }

    /// Applies one exact latest-state mutation outcome.
    pub(crate) fn apply_mutation(&self, outcome: MemtableMutationOutcome) -> MemtableCharge {
        let mut current = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *current = current
            .checked_sub(outcome.displaced())
            .and_then(|charge| charge.checked_add(outcome.admitted()))
            .expect("dependency mutation outcomes preserve exact logical accounting");
        *current
    }

    /// Adds an exact recovered logical charge before the database is exposed.
    pub(crate) fn install_recovered(&self, charge: MemtableCharge) -> MemtableCharge {
        let mut current = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *current = current
            .checked_add(charge)
            .expect("admitted recovered logical charge cannot overflow");
        *current
    }

    /// Retires one exact logical charge removed by committed publication.
    pub(crate) fn retire(&self, charge: MemtableCharge) -> MemtableCharge {
        let mut current = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *current = current
            .checked_sub(charge)
            .expect("committed dependency discard cannot exceed installed logical charge");
        *current
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn write_buffer_manager_increment() {
        let m = WriteBufferManager::default();
        let residency = lsm_tree::MemtableResidency::new(20, 2);
        let memtable = lsm_tree::Memtable::new(1, residency.clone());
        let first = memtable
            .insert(residency.admit_value(b"a", b"1234", 0).unwrap())
            .unwrap();
        m.apply_mutation(first);
        assert_eq!(m.payload_bytes(), 5);

        let second = memtable
            .insert(residency.admit_value(b"bb", b"567", 0).unwrap())
            .unwrap();
        m.apply_mutation(second);
        assert_eq!(m.payload_bytes(), 10);
    }

    #[test]
    fn write_buffer_manager_decrement() {
        let m = WriteBufferManager::default();
        let residency = lsm_tree::MemtableResidency::new(20, 1);
        let memtable = lsm_tree::Memtable::new(1, residency.clone());
        let outcome = memtable
            .insert(residency.admit_value(b"a", b"1234", 0).unwrap())
            .unwrap();
        m.apply_mutation(outcome);
        assert_eq!(m.payload_bytes(), 5);

        m.retire(memtable.active_logical_charge());
        assert_eq!(m.payload_bytes(), 0);
    }
}
