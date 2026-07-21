# Scope

Implement `doc/design.md` and `doc/systems/bounded-read-residency/design.md` on branch
`fjall-fork`, whose exact upstream baseline is tag `3.1.6` at commit
`80cf6bcce931a9f65dac3d0558abd02564107630`.

This plan and this repository's design docs are the sole implementation authority for Fjall fork
work. The nested `crates/lsm-tree` checkout is a separate Git and AIPM project governed by its own
`doc/plan.md` and `doc/design.md`.

# Phase 1: Require The Bounded Storage Policy (pending)

After the `lsm-tree` fork's bounded block and topology phases are accepted, make one immutable
policy mandatory before database creation or recovery and propagate it to the metadata tree and
every keyspace without an unlimited open or ingestion path.

Verify fresh and recovered databases, exact and over-limit topology, every keyspace mode,
ingestion, compression features, typed dependency errors, and denial without database poison.
Obtain independent completion review before finishing the phase.

# Phase 2: Expose Metadata-First Bounded Reads (pending)

After the `lsm-tree` metadata-first phase is accepted, expose final point and cursor boundaries that
report exact key and stored-value metadata before checked value acquisition and include the complete
fixed cursor workspace in the open policy.

Verify absent values, empty pages, one-record lookahead, exact and oversized values, forward and
reverse finite ranges, snapshot identity, recovery validation, concurrent readers, and repeated
reads whose live residency plateaus. Obtain independent completion review before finishing the
phase.

# Phase 3: Repair Batch Journal Error Propagation (pending)

Replace the batch path that discards a journal `write_batch` result so no in-memory application or
later persistence barrier can report durable success after a failed journal mutation.

Add deterministic fault coverage before, during, and after journal write, memory publication, and
persistence barriers; reopen every outcome and preserve distinct typed failure provenance. Obtain
independent completion review before finishing the phase.

# Phase 4: Verify The Owned Fjall Contract (pending)

Exercise bounded reads and corrected durability together across fresh open, forced recovery,
ingestion, compaction, concurrent snapshots, compression, adversarial persisted state, sustained
reads, and batch failure, proving fixed high-water residency and complete release.

Run formatting, locked default and all-feature checks, focused `cargo nextest` suites, public API
documentation tests through the project-approved runner, boundedness scans, and independent
architectural completion review before handing the dependency boundary back to Beryl.
