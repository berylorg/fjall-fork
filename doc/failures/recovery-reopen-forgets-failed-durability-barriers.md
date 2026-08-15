# Recovery Reopen Forgets Failed Durability Barriers

## Invalidated Approach

Treat a later successful namespace scan as sufficient convergence after a recovery file or
directory synchronization failure. Report each irreversible mutation in public progress before its
owning durability barrier succeeds.

## Evidence

Journal repair truncates before file synchronization. Active-journal creation, orphan-keyspace
removal, and sealed-journal removal likewise change the namespace before their parent-directory
synchronization. When one of those barriers fails, a later reopen can observe the changed file or
directory state and therefore omit the original repair, creation, or removal operation.

The Phase 14 fault tests proved that such a reopen reaches the intended logical namespace. They did
not prove that the previously failed file or directory barrier was retried. The independent
completion review found that the final removed item or already-truncated journal can leave no live
operation that would issue that retry.

## Why It Failed

Visible process state is not proof of crash durability. A failed synchronization has an ambiguous
outcome: the mutation may remain visible until a later crash while still lacking the required
durability guarantee. Discovery cannot infer that history from the already-mutated namespace, so a
successful reopen can incorrectly forget the unresolved barrier.

The same implementation advances repair and removal counts at the mutation itself. Those values
therefore describe an applied prefix, while the governing design requires the completed durable
prefix.

## Required Replan

Phase 14 remains incomplete. Recovery needs an architectural reconciliation rule that retries any
otherwise-forgotten file and directory barriers without relying on the mutated namespace to retain
an intent. Public progress must distinguish or exclude an applied-but-unsynchronized current
mutation so its completed prefix is durably accurate.

Before implementation resumes, the corresponding prepared-tree cleanup boundaries in the
`lsm-tree` fork must be audited so that dependency-owned durability is repaired at its owning
layer rather than duplicated in Fjall.

## Affected Authority

The correction belongs to Fjall `doc/design.md`,
`doc/systems/bounded-storage-limits/design.md`, and Phase 14 of `doc/plan.md`. Any matching
dependency correction belongs to the standalone `crates/lsm-tree` AIPM project.
