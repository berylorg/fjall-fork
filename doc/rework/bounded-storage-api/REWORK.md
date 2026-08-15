# Target Docs

- Package authority: `doc/design.md`.
- Cross-package storage-limits authority:
  `doc/systems/bounded-storage-limits/design.md`.
- Dependency authority: `crates/lsm-tree/doc/design.md`.
- Consumer authority: `../beryl/doc/systems/beryl-home-storage/design.md` and
  `../beryl/crates/beryl-home-store/doc/design.md`.

# Cutover Boundary

- Replace the inherited public API directly. Do not retain adapters, deprecated overloads,
  create-or-recover dispatch, raw dependency re-exports, or a dual read surface.
- Beryl does not cut callers until the final Fjall boundary is accepted. Intentionally non-building
  integration points remain visible rather than being hidden behind a compatibility wrapper.
- During the approved dependency-surface prerequisite, partially installed target policy code may
  remain unaccepted. Policy-specific callers, tests, and documentation close in the immediately
  following policy phase; targets that exercise another removed surface remain non-building until
  that surface's owning replacement or removal phase. The library cutover must not bridge those
  gaps with legacy dependency or compatibility APIs.
- Fully applied fixed tree-output compatibility uses the accepted nested `lsm-tree` mutation-free
  validation before keyspace identity, path, runtime, or catalog mutation rather than duplicating
  private format arithmetic.
- The separately accepted fixed application-tree format correction replaces the inline-only
  format directly; no dual-format compatibility or migration route is permitted.
- Other durable format, snapshot visibility, atomic journal ordering, and recovery semantics
  remain unchanged unless authoritative design is reopened first.
- Later benchmark optimization is outside this rework and must stay behind the accepted API.

# Reference Snapshot

- Fjall derives from upstream 3.1.6 at commit
  `80cf6bcce931a9f65dac3d0558abd02564107630`.
- The nested `lsm-tree` repository derives from upstream 3.1.6 at commit
  `8526dd3625a73e66d7b4a66bf89fd6efee2dc2b7`.
- Reusable dependency investigations remain under Beryl and fork `doc/memory`.
- Invalidated approaches remain under the corresponding `doc/failures` hierarchy.

# Forbidden Local APIs

- Public `lsm-tree` policy, cursor, selection, guard, iterator, or error types.
- `StorageResidency`, `StorageResidencyEnvelope`, dependency `Residency`,
  `ReadResidencyEnvelope`, `ReadResidencyLimits`, or any equivalent aggregate memory API.
- Dependency-memory formulas, byte/structure currencies, database or operation baselines, memory
  quotes, configured path capacities, or policy fingerprints.
- Eager value reads, detached size lookup, infallible iteration, raw collections, or repeated
  selection after caller limit checks.
- Implicit create-or-recover opening, create-if-missing keyspace lookup, stale/foreign handle
  acceptance, optional batch durability, or suppressed persistence errors.
- General transactions, caller-configurable keyspace algorithms, bulk ingestion, keyspace deletion,
  direct maintenance controls, or ambient/public worker-concurrency tuning that Beryl does not
  consume.
- A compatibility path around an intentionally removed public method.

# Checklist

## Dependency Boundary

- [x] Closed: accepted the nested direct block/value, cache-weight, source/topology, memtable,
  one-current-record, recovery, publication, and durability boundary without aggregate residency.

## Fjall Public Contract

- [x] Closed: accepted the final grouped practical policy, lifecycle, identity, fixed format,
  metadata-first reads, checked batches, durability, health, maintenance, recovery, and stable
  error boundary without adapters, aggregate residency, or dependency escape.

## Acceptance

- [x] Closed: reconciled the maintained cross-repository boundary and passed complete
  current/MSRV, documentation, focused, static, and independent architectural acceptance.
