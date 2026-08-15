# Policy Before Read Cutover Cannot Pass The Phase Gate

## Scope

The original policy-first Fjall Phase 18 after acceptance of the nested `lsm-tree` functional
boundary.

## Invalidated Approach

Install and independently verify the final grouped Fjall storage policy before removing Fjall's
inherited eager and iterator read boundary.

## Evidence

`cargo check --locked --lib` reaches Fjall and fails with 31 errors. Live Fjall source still imports
the removed dependency `Guard` and iterator types, calls removed eager `get`, `size_of`, `iter`,
first, and last methods, accesses now-private memtable traversal, and uses superseded clear and
ingestion signatures.

Those callers are owned by the planned legacy-surface removal and metadata-first read cutover, not
by storage-policy construction. No policy-phase test binary could compile before that boundary
moved.

## Why It Failed

The plan assumed the policy layer could receive a standalone compile and test gate after the
dependency cutover. The dependency had already removed the APIs that Fjall's later phases were
supposed to consume, so the assumed intermediate buildable state does not exist.

## Course Correction

Do not add a compatibility adapter or mark the policy phase verified while Fjall does not build.
On 2026-07-27 the Operator approved one bounded removal-first prerequisite before policy
acceptance. It deletes obsolete dependency-bound guard, iterator, eager-read, transaction, and
bulk-ingestion surfaces and adapts only retained private catalog, recovery, and mutation callers.
Final public metadata-first reads, lifecycle, and batch redesign remain separate phases. Resume
policy acceptance only after the prerequisite's explicit library cutover gate.

## Affected Authority

- `doc/plan.md`
- `doc/rework/bounded-storage-api/REWORK.md`
- Beryl root `doc/plan.md` Phase 42

## Remaining Risk

The prerequisite must keep partially installed policy work unaccepted and must not silently absorb
the final public metadata-first read API, lifecycle changes, batch redesign, or a compatibility
surface merely to restore maintained targets before their owning replacement phases.

## Outcome

The reordered dependency-surface prerequisite passed locked default/all-feature current/MSRV
library checks, static removal scans, and independent review without an adapter. Final grouped
policy acceptance remains the next independent phase.
