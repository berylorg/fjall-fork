# Background Policy Denial Task Loss

## Invalidated Approach

The worker classified a configured storage denial as non-poisoning, logged it, and continued. The
flush task had already been removed from the queue, so this appeared to keep the database available
without treating caller policy as hardware failure.

## Why It Failed

The denied flush left its sealed memtable and write-buffer charge installed while no owner retained
the failed task or result. Queue-empty waits could report progress too early, and write backpressure
could then wait forever once sealed memtables accumulated. Logging preserved neither forward
progress nor a caller-visible terminal outcome.

## Retained Lesson

Deterministic configuration and per-write incompatibilities must be rejected before journal or
memtable publication wherever the exact output envelope is knowable. Any remaining asynchronous
policy denial must be retained as typed non-poisoning maintenance state and observed by every path
that would otherwise wait for or depend on that progress. Compound cleanup or durability failure
cannot be flattened into a harmless resource denial merely because its primary cause was policy.
