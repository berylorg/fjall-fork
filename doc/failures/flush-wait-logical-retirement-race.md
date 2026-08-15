# Flush Wait Can Precede Logical Retirement Accounting

## Scope

Fjall's hidden `Keyspace::rotate_memtable_and_wait` test helper, logical write-buffer accounting,
and sealed-journal eviction after a successful background flush.

## Invalidated Approach

An empty flush-manager receiver plus zero sealed memtables is not sufficient evidence that all
Fjall-side flush completion work has finished. A worker removes its task from the receiver before
running it, and dependency flush publication can remove the sealed memtable before the worker
applies the returned logical discard to `WriteBufferManager`.

The same predicate can become true before the worker performs the journal-manager maintenance that
removes a newly evictable sealed journal and publishes journal-file capacity.

## Evidence

`cargo +1.90.0 nextest run --locked` on 2026-07-22 passed 139 of 140 executed tests but
`write_buffer_size_after_insert` observed 12 bytes immediately after
`rotate_memtable_and_wait` returned instead of the expected zero. The isolated test then passed,
which is consistent with the narrow publication-to-accounting scheduling window. The Phase 4
admission suites passed throughout and do not use this helper.

`cargo +1.90.0 nextest run --locked --all-features` on 2026-07-23 likewise let the Phase 6
sole-worker test observe two journal files immediately after `rotate_memtable_and_wait` returned,
although the worker then completed eviction. The isolated test had passed, confirming the same
publication-to-post-flush scheduling window rather than a journal-admission failure.

## Course Correction

Do not treat a blind full-suite retry as proof that the wait contract is sound, and do not add a
polling delay that merely narrows the race. Phase 7 replaced the predicate with a
supervisor-owned per-keyspace generation. The generation completes only after dependency
publication, exact logical retirement, and required journal maintenance.

Deterministic pauses after logical retirement and after journal maintenance now prove that the
waiter remains blocked until the whole completion boundary finishes.

## Affected Work

This race did not invalidate live application-keyspace admission or the dependency's exact discard
outcome. Fjall Phase 7 resolves it as part of application maintenance progress.
