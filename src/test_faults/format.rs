// Copyright (c) 2026-present, beryl-org
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

/// Persists the withdrawn inline-only application configuration as an invalid recovery fixture.
///
/// This deliberately corrupts the catalog and must only be used to verify exact-format rejection.
#[doc(hidden)]
pub fn persist_withdrawn_inline_application_format(
    database: &crate::Database,
    keyspace: &crate::Keyspace,
) -> crate::Result<()> {
    let _administration = database
        .supervisor
        .keyspace_administration_lock
        .lock()
        .expect("lock is poisoned");
    database.supervisor.ensure_live_keyspace(keyspace)?;
    let _catalog = database
        .supervisor
        .catalog_publication_lock
        .lock()
        .expect("lock is poisoned");
    database
        .meta_keyspace
        .persist_withdrawn_inline_format(keyspace.id, &database.supervisor.snapshot_tracker)
}

/// Persists a noncanonical separation threshold as an invalid recovery fixture.
///
/// This deliberately corrupts the catalog and must only be used to verify format-first rejection.
#[doc(hidden)]
pub fn persist_noncanonical_application_threshold(
    database: &crate::Database,
    keyspace: &crate::Keyspace,
    threshold: u32,
) -> crate::Result<()> {
    let _administration = database
        .supervisor
        .keyspace_administration_lock
        .lock()
        .expect("lock is poisoned");
    database.supervisor.ensure_live_keyspace(keyspace)?;
    let _catalog = database
        .supervisor
        .catalog_publication_lock
        .lock()
        .expect("lock is poisoned");
    database
        .meta_keyspace
        .persist_noncanonical_separation_threshold(
            keyspace.id,
            &database.supervisor.snapshot_tracker,
            threshold,
        )
}
