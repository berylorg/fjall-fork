# Raw Recovery Duplicate Replacement Physical-Retirement Gap

## Invalidated Approach

Complete Fjall Phase 13 by admitting every input record in one atomic batch as the simultaneous
peak, retaining only the last equal internal-key charge in the raw replay plan, and then passing
the admitted prefixes to the inherited decoded journal reader until Phase 14 replaces that reader.

## Why It Failed

The raw planner correctly predicts a logical post-batch state, but the inherited decoded replay
does not have that physical-residency shape. `lsm-tree` reserves each prospective record before
insertion. When a later equal internal key displaces an earlier record, the earlier physical lease
remains attached to retired slice and skip-list references until their actual destruction.

The focused
`same_batch_replacement_admits_simultaneous_peak_and_retains_only_last_charge` control used two
equal-key records charged at four and five payload bytes, followed by a distinct four-byte record.
Raw admission accepted the nine-byte simultaneous first-batch peak and retained five bytes for
later planning. The inherited replay still physically held all nine bytes after replacement, so
the later record requested a total of thirteen bytes and received
`StorageLimitExceeded { resource: MemtablePayloadBytes, requested: 13, limit: 9 }`.

This is required dependency behavior, not an accounting bug that Fjall may bypass.
`crates/lsm-tree/doc/design.md` states that replacement subtracts a displaced record only from
logical installed state and leaves its physical lease charged until actual retirement.

## Architectural Classification

The temporary Phase 13-to-Phase 14 boundary is not realizable under the exact policy. Raw
admission and the inherited decoded reader disagree about the physical state retained after
same-batch replacement. Loosening the limit, releasing a lease from Fjall, or counting every
duplicate forever would respectively violate the hard bound, dependency ownership, or the
Operator-accepted exact post-batch accounting contract.

## Accepted Course Correction

Pull the final Phase 14 replay shape into the Phase 13 acceptance boundary. After complete
mutation-free raw-history admission, rebuild the bounded identity index for one batch during raw
revalidation and decode/install only the final occurrence of each equal internal key. Raw
admission still validates the simultaneous peak of every batch input, while actual replay never
allocates records whose effect is overwritten within that batch. The retained physical charge
then matches the admitted post-batch charge without weakening `lsm-tree` lease lifetime.

This merges the raw-admission and final replay cutovers for this concern while leaving durable
candidate commit in the following phase. The Operator approved this correction; the impossible
inherited-reader intermediate must not be restored.

## Resolution

Fjall Phase 13 now owns bounded raw revalidation and final-occurrence-only prepared replay. The
exact duplicate-replacement control passes with matching logical and dependency-owned physical
charge, and the inherited decoded batch reader is no longer part of production recovery. Durable
candidate commit remains a separate Phase 14 boundary. Beryl source was not changed; its Phase 41
dependency gate remains closed until the remaining fork phases deliver their contracts.
