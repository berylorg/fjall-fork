// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

/// RAII guard to catch panics in background workers
/// and poison a database
#[derive(Clone)]
pub struct PoisonDart {
    supervisor: crate::supervisor::Supervisor,
}

impl PoisonDart {
    pub fn new(supervisor: crate::supervisor::Supervisor) -> Self {
        Self { supervisor }
    }

    pub fn poison(&self) {
        self.supervisor.record_poison();
    }
}

impl Drop for PoisonDart {
    fn drop(&mut self) {
        if std::thread::panicking() {
            log::error!("Poisoning database because of panic in background worker");
            self.poison();
        }
    }
}
