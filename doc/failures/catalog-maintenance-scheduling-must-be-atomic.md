# Scope

Committed catalog publication followed by fixed-metadata maintenance scheduling in Fjall Phase 8.

# Invalid Approach

Reusing `request_maintenance_unretained` after catalog ingestion and composing any wake failure only
after that call returned looked equivalent to application maintenance scheduling.

# Evidence

The existing helper records generation ownership under `MaintenanceManager.state`, releases that
lock, and then attempts the worker wake. An already awake worker can claim and run the new metadata
task between those steps, before the catalog caller classifies a failed wake or publishes the
committed compound terminal.

# Course Correction

Metadata post-publication scheduling must record its generation, attempt the nonblocking wake, and
publish any committed compound terminal under one maintenance-state notification boundary.
Workers cannot claim that generation until its scheduling outcome is final.

# Affected Authority

Phase 8 of `doc/plan.md` owns the atomic generation/wake/terminal operation and
`CatalogMaintenanceAfterCommit` preserves publication and maintenance provenance.
