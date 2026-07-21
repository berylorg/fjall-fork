# Goals

Provide an owned, unpublishable Fjall package with crash-durable atomic mutations and an explicit
bounded-read contract suitable for applications that account complete dependency residency.

Preserve Fjall's embedded multi-keyspace database model, ordered snapshots, transactions,
recovery, compaction, ingestion, and compression while failing before any configured allocation or
durability guarantee is violated.

## Non-goals

- Owning Beryl records, codecs, process resource admission, or application health policy.
- Publishing this fork to crates.io or maintaining an unlimited compatibility surface for other
  Fjall consumers.
- Hiding `lsm-tree` resource denial, corruption, or I/O failures behind retries or approximate
  accounting.
- Changing the durable storage format unless a separately accepted design requires it.

# Decisions

## Project Boundary

- The repository remains an independent Git and AIPM project derived from upstream Fjall 3.1.6,
  and its crate remains named `fjall` for direct path consumption.
- The fork consumes the independently versioned local `lsm-tree` fork and requires its bounded-read
  guarantees; it does not vendor, absorb, or own that repository's implementation authority.
- The crate is permanently unpublishable. Supporting a public ecosystem or preserving upstream
  source compatibility is not an acceptance condition for fork changes.
- The fork does not depend on Beryl packages and does not discover or construct a process-wide
  resource governor.

## Public Storage Contract

- Database opening requires one immutable bounded-storage policy covering internal metadata trees,
  application keyspaces, block acquisition, caches, range sources, endpoint ownership, merger
  state, and metadata-first lookahead.
- No public open, recovery, keyspace, point-read, range-read, or ingestion path may bypass that
  policy or silently substitute an unlimited default.
- Point and cursor APIs expose sufficient checked metadata for a caller to admit its own output and
  decoding residency before stored values are acquired.
- Resource denial is typed, occurs before the denied allocation, and does not poison the database.
  Corruption, dependency I/O, decompression, and durability failures retain distinct causes.
- Raw dependency guards or iterators never become a substitute for the bounded Fjall boundary.

## Atomicity And Durability

- A successful batch commit means the complete journal write and in-memory publication both
  succeeded in their required order.
- A journal-write error is propagated and cannot be discarded before applying or publishing a
  batch in memory.
- Persistence barriers report every surfaced failure and never convert an earlier failed mutation
  into durable success.
- Fault tests cover failure before, during, and after journal write, in-memory publication, and
  persistence barriers, including reopen classification of ambiguous outcomes.

## Dependency And Release Discipline

- Fjall consumes `lsm-tree` through the local nested checkout at `crates/lsm-tree` while the two
  directories remain separate Git repositories and separate AIPM projects.
- Upstream changes are selected deliberately against the recorded 3.1.6 baseline. The fork does
  not merge a moving upstream branch or preserve rejected behavior through compatibility shims.
- Public API changes update crate-level Rust documentation and compiling examples in the same
  phase that installs the final API.
