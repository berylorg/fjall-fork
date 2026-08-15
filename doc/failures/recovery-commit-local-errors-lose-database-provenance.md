# Recovery Commit Local Errors Lose Database Provenance

## Invalidated Approach

Treat `PreparedDatabase::finish` as an ordinary sequence of fallible local operations. Let journal
repair and creation, prepared-tree finish, orphan cleanup, runtime installation, maintenance
scheduling, and later worker startup return their existing errors directly.

## Evidence

`src/recovery.rs` can repair journals and finish earlier trees before a later `?` returns only the
last local error. `src/db.rs` starts workers after recovery has already returned its database.
`queue_recovered_flushes` publishes one owner and wake per keyspace, so the first worker can mutate
recovered state while a later worker spawn still can fail. Recovered sealed-journal eviction also
removes files without synchronizing the database directory.

## Why It Failed

The caller cannot distinguish a mutation-free final revalidation failure from a failure after
journal, manifest, cleanup, or runtime stages have committed. A dependency
`PreparedOpenCommitted` outcome can also be obscured by later accounting failure. Per-keyspace
recovery wakes violate the single bounded recovery-plan contract and permit background mutation
before worker startup itself is known to have succeeded.

## Course Correction

Recovery stops at the first failed stage and returns one fixed-shape outer progress envelope with
the affected identity and unchanged nested cause. Durable journal and directory retirement advance
only through synchronized ownership boundaries. A separate bounded phase installs one recovered
maintenance plan, and the complete worker pool starts before its sole initial wake is published.

## Affected Authority

The correction is owned by Fjall `doc/design.md`,
`doc/systems/bounded-storage-limits/design.md`, and Phases 14 through 16 of `doc/plan.md`.
