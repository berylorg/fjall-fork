# Database Recovery Partial Admission

## Invalidated Approach

Recovery activated and synced the journal, opened and cleaned the metadata tree, walked numeric
keyspace directories, and replayed journal clears directly into durable manifests as it progressed.
Adding an earlier topology check inside one `lsm-tree` recovery appeared sufficient to make strict
policy reopen safe.

## Why It Failed

A later application keyspace or replayed memtable rotation could still be denied after earlier
journal, manifest, or directory mutations. Directory-led enumeration could also delete an orphan
before discovering the denial and silently omit a catalog-referenced missing keyspace. No one local
check owned the complete database recovery outcome.

## Retained Lesson

Fjall recovery must own one staged candidate across catalog authority, all prepared trees, and
read-only journal replay. It may commit journal repair, dependency cleanup, replay clears, and
proven orphan deletion only after the complete immutable policy has admitted that candidate. The
dependency owns per-tree prepare/finish; Fjall owns their database-wide composition.
