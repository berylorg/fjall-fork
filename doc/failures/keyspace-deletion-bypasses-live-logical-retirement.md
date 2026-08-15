# Keyspace Deletion Bypasses Live Logical Retirement

## Scope

Fjall catalog deletion while a keyspace contains active or sealed memtable records.

## Invalidated Approach

Treat committed catalog/runtime removal as sufficient deletion bookkeeping and rely on final tree
drop to release all remaining accounting.

## Evidence And Failure

`Database::delete_keyspace` commits metadata deletion, removes the canonical runtime handle, and
marks it deleted, but never subtracts the tree's latest installed logical `MemtableCharge` from the
database-wide `WriteBufferManager`. `KeyspaceInner::drop` releases dependency-owned physical
owners only; it cannot correct the separate logical aggregate. The logical charge can therefore
remain inflated for the lifetime of the open database.

Deletion is also not ordered by the journal mutex used by live publication. Direct mutation checks
deletion before acquiring that mutex and does not recheck afterward, while `WriteBatch::commit`
does not reject deleted handles. A concurrent mutation can consequently publish and add logical
charge after catalog removal.

Installing the required journal-before-runtime-map deletion order also invalidates leaving caller
configuration callbacks inside `Database::keyspace`'s runtime-map write lock. Those callbacks may
perform an ordinary mutation, which acquires the journal and then revalidates through the same map;
that produces both a self-deadlock and a map-to-journal edge opposite deletion's required order.

## Course Correction

Give deletion its own planned acceptance boundary. Reconcile the authoritative deletion contract,
serialize canonical removal with every live mutation publication, reject stale batch and direct
mutation handles at that boundary, and retire the exact keyspace logical charge only after catalog
deletion commits. Dependency-owned physical leases must remain charged until their actual stale
handles, snapshots, iterators, and backing references disappear.

Evaluate keyspace configuration callbacks outside the runtime-map lock, then recheck canonical
membership under the write lock before identity allocation or filesystem mutation. This removes
caller code from the lock graph without adding a compatibility path or weakening deletion order.
