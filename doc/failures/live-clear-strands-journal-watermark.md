# Live Clear Cannot Leave Older Journal Watermarks Installed

## Scope

Fjall's live clear path, sealed-journal eviction watermarks, and bounded journal-file
backpressure.

## Invalidated Approach

Runtime journal maintenance originally treated a sealed watermark as satisfied only when its
keyspace was deleted or a table persisted through the recorded sequence number. Live clear
discarded active and sealed memtables without updating those watermarks. Recovery already removed
older watermarks when replaying a later clear, but the equivalent live transition was omitted.

## Why It Failed

At a full journal-file ceiling, clear could discard the only memtable capable of satisfying an
older sealed journal's watermark. A later writer still identified that keyspace as a straggler and
requested rotation, but the new active memtable was empty and produced no flush task. Backpressure
therefore waited for progress that could never occur.

## Decision

A successful clear, `ClearDurabilityAfterCommit`, and `ClearMaintenanceAfterCommit` all retire the
cleared keyspace's watermarks from every older sealed journal while the journal writer still
serializes clear against rotation. The clear path releases that serialization boundary before
waking journal progress waiters. Pre-commit clear failure retires no watermark.

Clear does not enter journal-file backpressure before publication: it creates no new journal file,
and its committed empty tree can be the operation that makes existing sealed files evictable.
Focused regressions cover multiple older journals and the committed-error outcome without relying
on background workers or timing.
