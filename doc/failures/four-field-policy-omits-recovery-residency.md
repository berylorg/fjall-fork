# Four-Field Policy Omits Recovery Residency

## Disposition

This is historical evidence from the exact aggregate-residency design. The audit correctly
invalidated a four-field block/source/cache policy, but its proposed replacement with complete
database residency accounting and structural allocation currencies was itself superseded by the
Operator's risk-based storage-limits decision.

## Invalidated Approach

Treat encoded-block bytes, decoded-block bytes, per-tree merge sources, and shared-cache bytes as a
complete immutable database policy. Staged recovery could then prepare the metadata tree, every
catalog keyspace, and all journals before mutation and use those four limits as proof that the
candidate was bounded.

## Why It Failed

Those limits do not constrain database-wide control-plane or replay state. Recovery retains
collections proportional to catalog entries, keyspace directories, orphan paths, and journal
files. One journal batch retains all decoded items and clears, declared key/value lengths allocate
directly, and replay materializes memtable bytes before computing their total. Keyspace creation
also has no shared count ceiling before ID, path, or catalog mutation. Per-tree source admission and
maintenance journal sizes do not bound any of these allocations.

The audit also exposed consequences hidden by the incomplete envelope: zero-length persisted policy
arrays can reach nonempty-policy assertions, symlinked tree subdirectories can make deferred cleanup
traverse outside the database, and zero-worker recovery can fill the fixed flush queue with no
consumer.

A deeper source audit invalidated two further assumptions. The dependency's current memtable byte
counter is computed only after insertion and omits fixed skip-list and allocator structure, so it
cannot by itself prove pre-allocation replay residency. Fjall needs a dependency-owned prospective
charge and exact release outcome, with either a declared structural bound or a paired record-count
dimension; duplicating the dependency's private sizing formula is not an acceptable substitute.

The current journal reader also cannot be made bounded by adding checks around `Batch`. It allocates
from persisted lengths before batch validation, retains every decoded item, and reconstructs the
checksum by cloning and re-encoding decoded values. Bounded recovery requires raw-byte checksum
validation through a fixed buffer before a second, policy-admitted replay pass. Authority must state
that a structurally complete, raw-checksummed over-limit record returns policy denial before any
later decompression verdict; preserving the old allocate-first precedence would defeat the bound.

## Retained Lesson

Mutation-free staging proves ordering but does not control proportional recovery work by itself.
The final Fjall contract therefore keeps typed limits or streaming traversal for
application-keyspace count, directory and orphan discovery, journal inventory, batch records and
bytes, decoded journal records, merge topology, and replayed memtable payload and record count.
Recovery rejects a configured direct limit before the affected proportional allocation or durable
mutation, and live keyspace creation enforces the same count boundary before mutation.

The retained controls are not a complete database-memory total. Fjall exposes no structural-slot
currency, dependency formula, configured path capacity, database baseline, or point, cursor,
exhaustive, and batch memory quote. Beryl controls decoded pages and storage concurrency
independently.

Filesystem non-following checks and immediate revalidation are sufficient only for persisted crash
state protected by Fjall's database lock. Protecting cleanup against a hostile process replacing
directories concurrently would require root-relative handle operations not provided by portable
`std::fs`; that stronger threat model remains an explicit design choice, not an implied guarantee.
