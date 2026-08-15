# Goals

Coordinate Fjall and its independently owned `lsm-tree` dependency so one database-open policy
enforces practical content, cache, memtable, source, and retained-topology limits across creation,
recovery, reads, and mutation.

Let callers inspect exact record metadata and enforce their own stored-value, decoded-result, page,
and concurrency limits before creating a caller-owned decoded result. Separated values remain
unmaterialized until the caller permits acquisition.

## Non-goals

- Owning caller buffers, decoded records, page sizing, storage concurrency, process-wide admission,
  or Beryl-specific error policy.
- Providing exact aggregate database-memory accounting, allocator-dependent structure totals,
  dependency allocation formulas, or per-operation memory estimates.
- Treating a large constant, cache eviction, or key-value separation as sufficient without direct
  limits on material content and proportional topology.
- Providing an alternate unbounded read route for callers that do not select a policy.
- Defending path-based cleanup from hostile concurrent filesystem replacement outside Fjall's
  exclusive database-lock discipline.

# Decisions

## Open-Time Policy

- One immutable policy is supplied before database recovery or creation and applies to Fjall's
  metadata tree plus every existing or subsequently created keyspace.
- The Fjall-owned policy vocabulary is `BlockReadLimits`, `SeparatedValueReadLimits`,
  `RetainedTopologyLimits`, `TreeReadLimits`, `DatabaseStorageLimits`, and `StoragePolicy`. Checked
  constructors require every dimension and provide no implicit unlimited or per-keyspace override
  route.
- `TreeReadLimits` independently bounds encoded range endpoints, encoded and decoded block
  acquisition, encoded and decoded separated-value acquisition, merge-source workspaces, and
  retained table, blob-file, fragmentation, and version-history cardinalities.
- `DatabaseStorageLimits` bounds application-keyspace count, keyspace-name bytes,
  active-plus-sealed journal files, atomic-batch records and aggregate key/value bytes, encoded and
  decoded journal records, the shared block cache, and database-wide retained memtable payload
  bytes and record count.
- `StoragePolicy` translates the tree group into the dependency's direct read limits without
  exposing an `lsm-tree` type. It also validates cross-limit relationships, including enough source
  headroom for writable metadata maintenance and enough journal files for rotation.
- The policy controls direct content allocations and proportional collections. It does not total
  dependency-private readers, pinned blocks, paths, worker stacks, allocator bookkeeping, or the
  coexistence of every database operation.
- Beryl selects conservative policy values, enforces caller-owned decoded-page limits, and bounds
  concurrent storage work independently. Fjall does not require a caller memory reservation before
  `Config` or any read, lifecycle, persistence, or batch operation.
- `Config::new` validates the complete policy and requires an absolute path before filesystem
  access. Paths are ordinary configuration state rather than a storage-limit dimension.
- Recovery validates persisted topology, block/value extents, cache configuration, journal and
  keyspace counts, and prospective memtable content against the policy before publishing an open
  database. It never opens first and attempts to reduce an over-limit state afterward.
- Recovery preparation is mutation-free across the metadata tree, every catalog-referenced
  keyspace, and journal replay. Journal repair, tree cleanup, replay-clear publication, and removal
  of unreferenced keyspace directories begin only after the complete database candidate is admitted;
  a dropped or denied candidate preserves the exact durable filesystem state.
- The dependency binds each published ingestion blob header to the same logical sequence as its
  referencing table record before manifest publication. Prepared recovery then uses bounded
  traversal to validate every live reference's sequence, key, lengths, file, offset, and extent
  before the tree can enter Fjall's recovery candidate; incompatible pre-fork associations are
  rejected without a compatibility read path.
- Fjall's fixed application-tree format separates values at its fixed 1 KiB threshold, so
  dedicated encoded and decoded separated-value ceilings govern every larger stored value while
  smaller inline values remain governed by block or memtable limits. Keyspace creation cannot
  select a different format or weaker limits than the owning database.

## Bounded Recovery

- Application-keyspace and journal-file counts are admitted through validation/count passes before
  allocating their bounded inventories. Directory and orphan traversal streams and rescans after
  admission rather than retaining one path per filesystem entry.
- Catalog count bounds all per-keyspace candidate, replay-counter, and recovered-flush-plan state.
  Journal count bounds all journal identity, repair, and watermark state. Any derived product uses
  checked arithmetic and is not allocated when a streaming traversal suffices.
- Journal batches are validated over their exact raw encoded bytes through fixed-capacity input and
  checksum state. After raw resource admission, every compressed item is decode-validated through
  one reusable policy-bounded workspace before its batch advances planning state. Replay decodes
  one final-occurrence record at a time only after the complete candidate satisfies every replay
  limit; no whole-batch decoded collection or checksum re-encoding exists.
- Raw admission produces one journal-count-bounded list of exact accepted file prefixes and
  deferred repairs before prepared-tree replay begins. The replay pass is confined to those
  prefixes and cannot inspect or independently classify the rejected tail.
- Complete batches are strictly sequence-increasing across the ordered sealed and active journal
  set and remain below the transaction-reserved sequence range. A complete checksummed violation
  is unrecoverable semantic corruption rather than a repairable tail.
- Same-sequence duplicate keys are resolved through one content-free identity index sized by the
  admitted atomic-batch record count. It retains only raw offsets, lengths, dependency-owned
  charges, identities, and collision-checked fingerprints, checks configured record and byte
  ceilings without retaining decoded keys or values, and retains only the last logical charge for
  an equal internal key. Replay rebuilds that index before mutating the batch and never allocates an
  occurrence superseded by a later equal internal key.
- Exclusive prepared recovery derives each record's dependency-owned memtable payload and count
  contribution and validates the complete prospective replay state without allocating records.
  Actual replay still obtains ordinary per-record admission after raw-byte revalidation; planning
  is not a capacity promise against concurrent mutation.
- Raw structural and checksum validity precede resource classification. A complete checksummed
  record that declares an over-policy extent denies before decompression; a within-policy malformed
  compressed value keeps its journal-repair classification. Resource denial never causes repair or
  durable mutation.
- Within each complete raw batch, malformed framing, extents, trailer, or checksum win over a
  pending resource denial; complete checksummed sequence and record-semantic corruption win next.
  Only an otherwise admitted batch may return its pending typed resource denial. A raw-admitted
  batch is then decode-validated without mutation before its charge, clear, or replacement effects
  advance planning state; failure repairs from the batch start.
- Recovery filesystem checks reject symlinks and wrong object types during preparation and again
  immediately before mutation. These checks cover persisted crash state under the exclusive
  database lock; they are not a portable handle-relative security boundary against another hostile
  process.
- Root classification precedes initialization. Only an absent root or an ordinary versionless root
  containing preserved `.DS_Store` or `._*` metadata is a new-database target. A `version` entry
  selects recovery, while any other versionless entry rejects before durable mutation; incomplete
  initialization is not silently reused or cleaned without a separately admitted protocol.
- Discovery recognizes only Fjall's required database-root entries, canonical numeric journal and
  keyspace names, and preserved `.DS_Store` or `._*` platform metadata. Other filesystem entries
  are structural corruption rather than an untracked ignored inventory.
- Runtime recovery has at least one worker and one coalesced recovered-flush owner. Remaining work
  implies at most one queued or active wake, so catalog size cannot fill a channel before workers
  make progress.
- Final revalidation and every later commit failure use one fixed-shape progress value containing
  only stage flags, bounded counts, and the affected journal or keyspace identity. The original
  dependency, I/O, durability, or scheduling cause remains nested unchanged, and a committed
  dependency outcome advances its stage before recovery stops.
- Recovered metadata and application work is installed without publishing a wake. The complete
  worker pool starts before one initial recovery wake becomes visible, so partial worker startup
  cannot race background mutation.

## Cursor Sequence

- Fjall constructs a cursor only after `lsm-tree` confirms that its complete fixed-ceiling source
  workspace is admissible.
- Advancing the cursor yields snapshot-bound key identity and stored-value length without acquiring
  a separate content-sized value allocation.
- The caller may then enforce its own stored-value, decoded-result, and page limits before
  requesting the value from the same cursor record.
- The dependency checks that record's encoded and decoded separated-value extents against dedicated
  ceilings before reading or materializing value content; table-block ceilings are not a proxy for
  this acquisition.
- One-record lookahead, forward and reverse traversal, endpoint ownership, empty results, and
  continuation detection remain constrained by the source and endpoint limits rather than hidden as
  iterator detail.
- A point or cursor selection is Fjall-owned and retains the exact snapshot nonce and keyspace
  identity. Consuming acquisition moves the selected record; it never performs a second lookup or
  observes a later sequence. A cursor-acquired pair remains borrowed from that cursor until decoded
  or copied, so either-end advancement cannot accumulate dependency-owned value backing behind the
  cursor.
- Inline records may already retain dependency-owned value backing when metadata is exposed and are
  constrained by the decoded block ceiling. Separated values remain unmaterialized until consuming
  acquisition.
- Ordinary cursors consume finite owned endpoints. The dedicated exhaustive cursor has no typed
  endpoint filter and visits every snapshot-current non-tombstone application record, including
  keys a registered application codec later rejects. Retired versions and tombstones remain
  storage-engine history rather than application envelopes.
- Selection failure terminalizes the cursor. Acquisition failure is returned directly and the
  cursor is no longer reusable by the consumer.

## Topology And Mutation

- The configured source ceiling is maintained across ordinary mutation, batching, flush,
  compaction installation, and recovery, not merely checked by range tests.
- `lsm-tree` owns prospective memtable admission for normalized retained payload bytes and one
  retained-record unit per physical record. Fjall exposes those limits as database-wide memtable
  payload bytes and record count and supplies one shared owner before live journal mutation or
  replay allocation.
- Consumed admission follows retired snapshots, cursors, skip-list nodes, and shared backing clones
  until their final destruction. Fjall tracks latest-installed logical charge separately,
  transfers it across rotation, and applies exact committed logical discard outcomes without using
  them to free still-retained physical capacity.
- Inputs retained by a memtable cannot be smaller views over larger uncharged backing allocations.
  The record-count ceiling limits per-record dependency structure while the byte ceiling bounds
  complete content backing; neither is presented as exact total process memory.
- A proposed state that would exceed the ceiling waits through existing bounded maintenance only
  when forward progress is guaranteed; otherwise it fails before publication with a typed result.
- A database whose persisted topology exceeds the selected ceiling fails recovery. It is never
  exposed through a degraded unbounded reader.

## Failure And Diagnostics

- Fjall preserves the distinction between caller policy denial, corrupt persisted metadata,
  dependency I/O, decompression failure, and database poison.
- Policy denial before allocation leaves database health and durable state unchanged.
- Physical memtable denial uses the dependency-owned current retained payload and record count,
  including retired records still retained by snapshots, cursors, or deferred reclamation. Logical
  flush progress cannot make that capacity reusable early; writers wait only through a path that
  can retire a real record or otherwise receive the typed denial before journal mutation.
- A live keyspace configuration must remain capable of flushing under its immutable policy.
  Background work may neither discard a denied flush task nor leave writers waiting on progress
  that can no longer occur. Deterministic incompatibility is rejected before path or catalog
  mutation, while the database supervisor retains the first otherwise unavoidable direct denial as
  a typed non-poisoning maintenance terminal observed by health checks, later mutations, and every
  progress wait. Reads remain available. A compound cleanup or committed error retains its complete
  provenance and is not classified as that harmless direct-denial terminal.
- Content-free diagnostics may report configured limits, observed source counts, denial classes,
  and aggregate high-water facts. They never retain keys, values, block contents, or caller data.
- Verification covers simultaneous point and cursor reads, exact and over-limit records, adversarial
  topology and block metadata, cache paths, recovery, compaction, repeated reads, and
  absence of record accumulation after success and every failure class.
