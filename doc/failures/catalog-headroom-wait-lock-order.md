# Scope

Fixed-metadata publication backpressure during Fjall Phase 8.

# Invalid Approach

Waiting for metadata compaction inside the existing create or delete call immediately before
`MetaKeyspace` ingestion looked like the smallest way to reserve candidate merge-source headroom.

# Evidence

Deletion reaches metadata ingestion while holding the journal writer, keyspace-map write guard, and
target flush lock. The shared maintenance FIFO may already place an application flush ahead of the
metadata task; with one worker, that flush can block on the held journal or registry lock while the
deletion waits for the metadata generation behind it.

# Course Correction

Acquire a serialized catalog-publication permit and complete any required metadata-generation wait
before pending-keyspace filesystem work or deletion's journal, registry, and flush locks. Metadata
workers do not acquire that permit while doing dependency compaction, but terminal publication
acquires it so a produced failure is ordered before the next catalog caller.

# Affected Authority

`doc/design.md` and Phase 8 of `doc/plan.md` require the pre-lock permit and forbid lock-held
metadata-progress waits.
