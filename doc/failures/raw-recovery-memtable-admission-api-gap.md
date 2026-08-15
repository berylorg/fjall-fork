# Raw Recovery Memtable Admission API Gap

## Invalidated Approach

Implement Fjall Phase 11 entirely inside Fjall by reading each raw journal record's declared key
and value lengths, reproducing the dependency's memtable byte-and-slot charge, and comparing the
aggregate replay candidate with the configured database limits before decompression.

## Why It Failed

`lsm-tree` owns both dimensions of the physical memtable charge. Its exact
`MemtableCharge::for_record` constructor and aggregate residency check are private, while its public
prospective APIs require actual key and value slices. Phase 11 deliberately has only raw persisted
length metadata at admission time and must not decode or retain keys or values.

Reimplementing the private formula or treating Fjall's decoded journal-byte limit as a substitute
would create a second accounting authority. That contradicts `doc/design.md`, could drift from the
dependency's normalized-retention rules, and would make the pre-decompression replay proof
unreliable.

## Course Correction

Fjall Phase 11 paused before source edits while separately planned and reviewed `lsm-tree` Phase 9
added exact content-free record-charge construction from checked lengths and complete additional
charge validation against the owning residency policy. That dependency phase is now accepted, so
Fjall can resume while retaining its own journal framing, replay-state, and error mapping
responsibilities.

The Operator accepted non-mutating candidate validation for exclusive, unpublished, worker-free
prepared recovery. Decoded replay still obtains ordinary dependency reservations after raw-byte
revalidation, so a transferable aggregate reservation would duplicate rather than close the
physical accounting boundary.

## Exact Batch Accounting

Distinct journal batches use distinct sequence numbers, so repeated user keys remain distinct
internal memtable records. Duplicate keys inside one atomic batch are different: live commit
reserves every input record simultaneously, then equal internal keys displace during installation.
A raw cumulative counter would therefore overstate retained charge after such a batch and could
reject valid later history.

The fixed-resident solution is a content-free identity index sized only to the already admitted
atomic-batch record count. Each entry retains lengths, raw offsets, and a key fingerprint; possible
collisions are resolved by rereading exact raw key bytes through the fixed workspace. The planner
can then validate the live simultaneous batch peak and retain only the last charge for each equal
internal key after the batch. Clears reset the affected keyspace counter.

The Operator accepted this as content-free metadata rather than a retained decoded batch. A new
live replay-credit format or a conservative cumulative denial is not an equivalent workaround.
