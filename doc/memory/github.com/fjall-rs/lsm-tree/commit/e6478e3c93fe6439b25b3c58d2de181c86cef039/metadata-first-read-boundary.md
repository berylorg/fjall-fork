# Reason For Investigation

Fjall Phase 23 needed to wrap the independently owned `lsm-tree` metadata-first read API without
exposing dependency types, repeating point selection, allowing cursor backing to accumulate, or
reopening the accepted dependency design.

# Outcome

The accepted dependency surface is mechanically sufficient for Fjall's point, finite-cursor, and
exhaustive-cursor boundary:

- `AbstractTree::point`, `range`, and `cursor` return owned `PointRead` or `Cursor` selections for
  an exact sequence number. Ordinary Fjall reads pass no ephemeral memtable overlay.
- `PointRead` and `CurrentRecord` expose the selected key and exact stored-value length before
  consuming the same selection to acquire its value.
- `Cursor::next` and `next_back` lend one `CurrentRecord` and terminalize both directions after a
  selection error. The dependency deliberately permits continuation after acquisition failure, so
  the Fjall wrapper must retain a separate terminal state and deny later advancement.
- Dependency `KvPair` is an owned tuple of cloneable `Slice` values. A Fjall newtype alone would
  therefore release the cursor borrow too early. The Fjall pair must carry the originating mutable
  cursor loan after successful acquisition and expose only borrowed key/value bytes.
- Dependency range construction copies endpoints into owned `Slice` backing and accepts unbounded
  or empty endpoints. Fjall must validate finite, nonempty, ordered owned endpoints and its
  configured endpoint ceiling before calling the dependency.
- Dependency exhaustive traversal is `cursor(seqno, None)`. Its MVCC stream emits every
  snapshot-current non-tombstone storage record without applying an application codec.
- Point and cursor selections own the exact selected version state. Separated-value selection keeps
  a checked descriptor and delays payload materialization until acquisition; inline selection may
  already retain policy-bounded backing.

No nested `lsm-tree` change is required. Fjall can keep all dependency types private and map every
dependency failure through its existing opaque read-error conversion.

# Sources

- Canonical repository: `https://github.com/fjall-rs/lsm-tree`.
- Base commit: `e6478e3c93fe6439b25b3c58d2de181c86cef039`.
- Package version: `3.1.6`.
- Resolved Fjall feature modes: no dependency features for Fjall `--no-default-features`, `lz4`
  for default Fjall, and `lz4,test-faults` for all Fjall features. `bytes_1` is not enabled, so the
  active `Slice` uses `ByteView`.
- The accepted read work was inspected from the dirty owned-fork working tree on 2026-07-28.
  Relevant working-tree Git blob identities were:
  - `src/read.rs`: `b2d42a53c0dcd2bb480636deb4cbc27d0932e54c`
  - `src/abstract_tree.rs`: `6be51267206def80585200708c59a11cd87cc21e`
  - `src/lib.rs`: `7737f5b6eb2b4e9038b6a6980365fc24139965a0`
  - `src/tree/mod.rs`: `383fd322b6ddc5bc59ffeca5860ef66adc57ca9b`
  - `src/blob_tree/mod.rs`: `7e930fe474e02099a24b34879bde30dabb7c13fa`
  - `src/range.rs`: `cdc0b95db43607acd983d6491411a46de3c26234`
  - `src/slice/mod.rs`: `9c95af63001620b728f3dd7c5d33c50792d1db17`
  - `src/slice/slice_default/mod.rs`: `f33da9d1bc687edda698303fef615b1a4dc8535e`
  - `src/vlog/blob_file/descriptor.rs`: `2542f0c10989307f4bea467785d85f135453cb25`
  - `tests/phase17_metadata_first_reads.rs`:
    `1d30e5733b8138d5601feb8208b732403aafaa86`
- Resolution was verified with `cargo tree --locked -e features -p fjall -i lsm-tree` in default,
  no-default, and all-feature modes.

# Refresh Triggers

Refresh under a new source-identity scope after the accepted nested working tree is committed or
whenever the read types, cursor terminalization, pair ownership, range construction, or enabled
dependency features change.
