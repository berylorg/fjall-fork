# Keyspace Deletion Is Not A Global Maintenance Failure

## Scope

Application-keyspace maintenance request, cancellation, and exact-generation waits.

## Invalidated Approach

Treat a missing maintenance entry as an unrecoverable worker failure after an earlier liveness
check, then let the supervisor retain every request or wait error as a database-wide terminal.

## Evidence

Committed deletion can remove one keyspace's maintenance entry between request classification and
waiter registration. The first Phase 7 completion review found that this ordinary cancellation
could therefore become `BackgroundMaintenance(Unrecoverable)`. Deterministic pre-request,
post-request, and post-flush handoff pauses reproduce each deletion boundary.

A later completion review found two more forms of the same ownership error. Request admission
consulted an unrelated database-wide terminal before checking whether the target keyspace was
already deleted, and worker result arbitration used the keyspace's later deletion state to erase
any error produced by the task itself.

## Why It Failed

Keyspace deletion deliberately cancels only that keyspace's outstanding generations. A missing
entry is therefore ambiguous unless classification rechecks the keyspace's committed deletion
state. Retaining the local cancellation globally would incorrectly disable unrelated keyspaces.

## Course Correction

Maintenance request and wait classification now map a missing entry to `KeyspaceDeleted` when the
canonical handle is deleted. The supervisor returns that cancellation directly and retains every
other failure normally. `maintenance_cancellation` proves the three deletion races and continued
progress on a surviving keyspace.

Request admission checks target deletion before global health. Once a claimed task has produced a
result, only an exact `KeyspaceDeleted` result is local cancellation; later deletion cannot
reclassify or discard a previously produced storage or maintenance failure.

## Remaining Risk

Any future local cancellation reason must receive its own explicit typed classification rather
than sharing the database-wide terminal path.
