# Goals

Provide an owned, unpublishable Fjall package with crash-durable atomic mutations and an explicit
bounded-storage contract that controls material content and topology risks at Fjall's dependency
boundary.

Preserve Fjall's embedded multi-keyspace database model, coherent ordered snapshots, atomic write
batches, recovery, compaction, and compression while rejecting configured storage-limit violations
before the affected allocation or durable mutation.

## Non-goals

- Owning application records, codecs, process resource admission, or application health policy.
- Publishing this fork to crates.io or maintaining an unlimited compatibility surface for other
  Fjall consumers.
- Exposing general read/write transactions, caller-held writer guards, configurable keyspace
  algorithms, bulk ingestion, or direct maintenance controls. Revision validation, write
  serialization, and any policy layered over coherent snapshots and one atomic write batch remain
  caller-owned.
- Hiding `lsm-tree` resource denial, corruption, or I/O failures behind retries or generic errors.
- Providing exact aggregate database-memory accounting, dependency allocation formulas, or
  per-operation memory estimates. Callers select conservative limits and own their broader process
  safety margin.
- Changing the durable storage format unless a separately accepted design requires it.
- Protecting cleanup against a hostile process that replaces database filesystem objects while
  Fjall holds the database's exclusive lock.

# Decisions

## Project Boundary

- The repository remains an independent Git and AIPM project derived from upstream Fjall 3.1.6,
  and its crate remains named `fjall` for direct path consumption.
- The fork consumes the independently versioned local `lsm-tree` fork and requires its bounded-read
  guarantees; it does not vendor, absorb, or own that repository's implementation authority.
- Fjall's journal encoder consumes the independently versioned local `lz4_flex` fork and requires
  its exact bounded-output block-compression contract; that repository remains separate authority.
- The crate is permanently unpublishable. Supporting a public ecosystem or preserving upstream
  source compatibility is not an acceptance condition for fork changes.
- The fork does not depend on consumer packages and does not discover or construct a process-wide
  resource governor.

## Public Storage Contract

- Database opening requires one immutable bounded-storage policy covering internal metadata trees,
  application keyspaces, block and separated-value acquisition, range endpoints, cache capacity,
  merge-source and retained-topology cardinality, memtables, journals, and batches.
- No public open, recovery, keyspace, point-read, or range-read path may bypass that policy or
  silently substitute an unlimited default.
- Point and cursor APIs expose sufficient checked metadata for a caller to enforce its own stored
  value, decoded-result, and page limits before creating a caller-owned decoded result. Separated
  values remain unmaterialized until the caller permits acquisition.
- Direct configured-limit denial is typed, occurs before the affected content allocation or
  proportional collection growth, and does not poison the database. Corruption, dependency I/O,
  decompression, and durability failures retain distinct causes.
- Fully applied tree configurations reject every deterministic output-policy incompatibility before
  filesystem or catalog mutation. Because content, compression, and soft block targets can still
  make an asynchronous output exceed policy, the shared supervisor retains the first direct
  background denial as one typed non-poisoning maintenance terminal. Reads remain available;
  health checks, future mutations, and every progress wait return that same denial promptly
  instead of retrying, discarding the failed task, poisoning the database, or waiting forever.
- Compound cleanup, committed-publication, and maintenance failures are never flattened into a
  direct policy denial merely because one nested cause exceeded policy. The complete outcome keeps
  its cleanup, durability, and resource provenance and follows its own health transition.
- Raw dependency guards or iterators never become a substitute for the bounded Fjall boundary.
- Public policy, selection, cursor, and error types are Fjall-owned. No public signature re-exports
  or requires an `lsm-tree` type, and consumers never match a nested dependency error.
- One live database shares its configured dependency cache across its metadata tree and application
  keyspaces. Cache entries remain scoped by `lsm-tree`'s process-local tree identities. A new
  database generation consumes a newly constructed, non-cloneable `Config` and is intentionally
  cold; `Config::new` creates a fresh cache and memtable-residency owner.

## Stable Consumer API

- The stable policy vocabulary is `BlockReadLimits`, `SeparatedValueReadLimits`,
  `RetainedTopologyLimits`, `TreeReadLimits`, `DatabaseStorageLimits`, and `StoragePolicy`. Fields
  are private, constructors are checked, every dimension is mandatory, and there is no default,
  unlimited, positional legacy, or per-keyspace override route.
- `TreeReadLimits` groups the encoded range-endpoint ceiling, `BlockReadLimits`,
  `SeparatedValueReadLimits`, the merge-source ceiling, and `RetainedTopologyLimits`. Those limits
  independently constrain encoded and decoded block acquisition, encoded and decoded
  separated-value acquisition, range-source workspaces, and retained table, blob-file,
  fragmentation, and version-history cardinalities.
- `DatabaseStorageLimits` owns application-keyspace count, keyspace-name encoded bytes,
  active-plus-sealed journal-file count, atomic-batch record and aggregate encoded-key/value byte
  ceilings, encoded and decoded journal-record bytes, shared block-cache bytes, and database-wide
  retained memtable payload bytes and record count.
- `StoragePolicy` combines the tree and database groups and rejects arithmetic overflow or an
  invalid relationship between limits. These are direct content, cache, and cardinality controls,
  not a complete database-memory total or a formula for dependency-private allocations.
- Decoded page size and the number of concurrent storage operations remain caller-owned. Fjall does
  not expose a database, point-read, cursor, exhaustive-read, lifecycle, persistence, or batch
  memory estimate.
- The stable plain-database lifecycle is
  `Config::new(StoragePolicy, absolute_path) -> Result<Config>`,
  `Database::create(Config) -> Result<Database>`, and
  `Database::recover(Config) -> Result<Database>`. `Config::new` requires an absolute path and
  validates the complete policy fallibly before filesystem access. Create accepts only a missing or
  admitted fresh target; recover accepts only an existing versioned database and never initializes,
  dispatches to create, or reuses another configuration's cache. A create-or-recover `open` route
  is not public.
- Paths remain ordinary configuration and filesystem state rather than a public storage-limit
  dimension. `Config::new` may own and normalize its absolute path after policy validation without
  requiring a separate caller reservation.
- Keyspace lifecycle uses fixed-policy
  `Database::create_keyspace(&str) -> Result<Keyspace>`,
  `Database::open_keyspace(&str) -> Result<Keyspace>`, and
  `Database::keyspace_exists(&str) -> Result<bool>`. There is no public keyspace option, dependency
  tree-type, delete, ingestion, flush, compaction, or raw maintenance surface. Every `Keyspace`
  carries opaque exact database and live-keyspace identity; a foreign database or replacement
  database generation invalidates the old authority.
- The one fixed application-tree format separates values at 1 KiB. Values below that threshold
  remain inline; values at or above it use dependency-owned separated storage and remain
  unmaterialized during metadata-only selection. Separated payloads use LZ4 when the crate's
  existing `lz4` feature is enabled and no compression otherwise. The metadata tree remains
  nonseparated. Fresh creation and recovery accept exactly this feature-selected fixed format;
  there is no inline-only application format, per-keyspace override, migration reader, or
  compatibility route.
- Keyspace administration is internally serialized and cannot overlap another administration
  operation. `Database::persist` likewise exposes durability behavior rather than a separate
  resource-estimation API.
- `Database::snapshot() -> Result<Snapshot>` captures one coherent sequence across every keyspace.
  A `Snapshot`, `PointRead`, or `Cursor` retains that exact database generation, keyspace identity,
  and snapshot sequence and remains valid across concurrent writes without repeating selection
  against a newer version.
- The stable read types are Fjall-owned `PointRead`, `Cursor`, `CurrentRecord`, `OwnedRange`, and
  `KvPair`. They are non-cloneable where retained record or traversal authority is involved, expose
  no dependency `inner` escape, and remain lifetime-bound to the originating snapshot and keyspace.
- `Snapshot::point(&Keyspace, &[u8]) -> Result<Option<PointRead>>` accepts one borrowed encoded key.
  `PointRead` exposes `key()` and `stored_value_len()`; consuming `acquire()` returns the exact
  selected `KvPair` without another lookup.
- `OwnedRange::new(Bound<Box<[u8]>>, Bound<Box<[u8]>>) -> Result<OwnedRange>` accepts inclusive or
  exclusive exact-sized endpoints and rejects either unbounded endpoint, reversed bounds, empty
  encoded endpoints, and policy overflow before cursor construction.
- `Snapshot::cursor(&Keyspace, OwnedRange) -> Result<Cursor>` consumes that finite range and
  constructs a bounded cursor only after its source count and owned endpoints satisfy the
  configured ceilings. `Cursor::next` and `Cursor::next_back` are fallible and lend at most one
  `CurrentRecord`; that loan exposes `key` and `stored_value_len`, consumes itself to acquire the
  exact pair, or may be dropped without acquiring the value.
  The acquired `KvPair` remains a cursor loan, so advancing either end is impossible until the
  caller has decoded or copied the record and dropped that loan. Acquired backing therefore cannot
  accumulate behind one cursor.
- `Snapshot::exhaustive(&Keyspace) -> Result<Cursor>` is the only unbounded-endpoint cursor
  constructor. It visits every snapshot-current non-tombstone application record in the keyspace,
  including malformed, sentinel, or out-of-range keys that an ordinary typed range would exclude.
  It does not expose retired MVCC versions or tombstones as application records.
- A cursor never implements `Iterator`, never yields a raw collection, and becomes terminal after
  a selection error. Acquisition errors remain explicit and leave no authorization to continue;
  the consumer drops that cursor.
- Eager `get`, detached `size_of`, `Guard`, `Iter`, infallible `iter`/`range`/`prefix`,
  scan-derived `len`, first/last helpers, eager update helpers, and public dependency escape hatches
  are not part of the final boundary and are removed rather than adapted. General transaction
  types and their duplicate read/write surfaces are likewise removed.
- `Error::class() -> ErrorClass` is the stable consumer classifier. `ErrorClass` distinguishes a
  checked `Configuration` failure, direct typed `PolicyDenied` value, `Corruption`,
  `Io(std::io::ErrorKind)`, `Integrity`, `Poisoned`, `MaintenanceTerminal`, `KeyspaceIdentity`,
  `Durability`, and conservative `Other`. Policy arithmetic overflow and an invalid limit
  relationship are configuration failures before path access, never persisted-state corruption.
  Classification
  follows the outer operation outcome; it does not flatten a compound or committed failure merely
  because a nested cause is a policy denial.
- Mutation-bearing errors additionally expose
  `Error::commit_state() -> Option<CommitState>`, where `CommitState` is `NotCommitted`,
  `Committed`, or `Indeterminate`. Callers can therefore choose health and recovery behavior
  without matching Fjall variants or traversing error sources. New internal error variants must
  map onto this stable classifier before release.
- `StoragePolicy::batch_capacity` accepts exact record, encoded-key-byte, and encoded-value-byte
  totals and returns an opaque checked `Result<BatchCapacity>`. The same capacity is passed to
  `Database::batch(BatchCapacity, PersistMode) -> Result<WriteBatch>`, which rejects numerical
  ceilings incompatible with that database policy before input adoption or allocation.
- `JournalAppendFootprint::try_from_batch_totals(record_count, key_bytes, value_bytes)` is a
  small checked format-owned calculator for one atomic batch's conservative maximum journal append
  bytes. `max_encoded_bytes()` includes Fjall's actual start and end framing and one fixed item
  framing per record; an LZ4 item can fall back to an uncompressed encoded record and therefore
  never reduces that maximum. For 25 records and 1,328,212 aggregate key/value bytes, it reports
  1,328,763 bytes. It is neither physical allocation, compression-result, journal rotation, flush,
  nor compaction estimation, and owns no application policy.
- `WriteBatch::insert(&mut self, &Keyspace, Box<[u8]>, Box<[u8]>) -> Result<()>` and
  `WriteBatch::remove(&mut self, &Keyspace, Box<[u8]>) -> Result<()>` consume exact-sized owned
  backing and are fallible before exceeding any remaining count or byte capacity. Fjall adopts that
  backing rather than cloning it into a second content-sized collection. Prepared-record indexing
  and journal encoding obey the configured batch and journal ceilings; dropping a batch commits
  nothing. Durability is mandatory at construction and has no optional or implicit mode.
- `WriteBatch::commit` writes the complete journal record before publishing any in-memory mutation
  and returns every failure with its commit state. The durability contract uses
  `PersistMode::Buffer` for that atomic cut and then
  `Database::persist(PersistMode::SyncAll)` before the caller reports durable success.
  `Database::persist` preserves the original I/O kind and durability state rather than replacing it
  with a generic poison error.
- The non-production deterministic journal-write failure seam remains available under the
  `test-faults` feature and cannot exist in production builds.
- `Database::health() -> Result<()>` reports the retained autonomous-maintenance terminal through
  the same stable error classifier. Callers need not call or control raw maintenance to observe it.

## Background Maintenance Progress

- Worker count, channel capacity, and maximum simultaneous maintenance work are
  implementation-fixed bounded constants. Hardware parallelism, an ambient environment value, or
  a public worker-thread option cannot enlarge them.
- Every accepted application flush and compaction request has one supervisor-owned, policy-bounded
  progress lifecycle. Request ownership is published before any worker wake, remains live while
  queued or active, and completes only after dependency publication, Fjall logical accounting,
  required journal maintenance, and terminal classification have all finished.
- Repeated requests for one live keyspace coalesce without losing the newest required work or
  allocating state proportional to request count. Waiters observe an exact captured progress
  generation or terminal outcome; queue emptiness, dependency topology alone, and polling delays
  are never completion evidence.
- Worker-channel closure, failed wake publication, abandoned task ownership, and worker exit resolve
  affected progress through one retained terminal. Only a direct dependency policy denial becomes
  the typed non-poisoning maintenance terminal; committed, compound, cleanup, I/O, and poison
  outcomes retain their complete provenance.
- The fixed metadata tree has its own bounded maintenance owner. Successful and committed-error
  catalog publication schedule compaction progress, pre-commit publication failure schedules
  nothing, and recovery rearms admitted persisted compaction debt before later catalog mutation.
- Metadata publication reserves enough admitted merge-source headroom for its candidate and
  serializes behind required prior metadata progress. Repeated create and reopen churn therefore
  cannot accumulate unscheduled topology or reach a deterministic policy denial that could have
  been rejected when the immutable database policy was validated.
- A writable database policy admits at least three metadata merge sources: the fixed active
  memtable source, one compacted persisted run, and one unpublished catalog candidate. Catalog
  callers obtain that headroom before keyspace filesystem or durable mutation and never wait for
  metadata progress while holding application journal, registry, or flush-publication locks.

## Database-Wide Resource Policy

- Tree read limits independently fix encoded and decoded table-block bytes, encoded and decoded
  separated-value bytes, and merge sources. In addition, the immutable storage policy fixes
  application-keyspace count, active-plus-sealed journal-file count, journal records per atomic
  batch, aggregate encoded key and value bytes per batch, encoded bytes per journal record, decoded
  key-and-value bytes per journal record, shared block-cache bytes, total physically retained
  memtable payload bytes, and total physically retained memtable record count. Latest-installed
  logical unflushed charge is tracked separately and is not a substitute for those direct risk
  controls. Each policy dimension has its own typed resource denial; no unrelated limit is reused
  as a proxy.
- Application-keyspace admission precedes ID allocation, path construction, tree preparation, and
  catalog mutation. The same ceiling admits the complete recovered catalog before any collection
  or tree proportional to that catalog is created. The fixed metadata tree is counted separately
  and is not an application keyspace.
- Journal-file admission counts the active file and every sealed file. Runtime rotation obtains a
  prospective file slot before creating the next active journal and applies bounded backpressure
  while a sealed file can make progress toward eviction. A writable database policy provides at
  least the active and prospective-rotation slots.
- A committed live clear invalidates that keyspace's watermarks in every older sealed journal while
  still serialized against journal rotation, then wakes journal-file progress waiters. A
  pre-commit clear failure invalidates nothing. Clear itself is not parked behind full journal-file
  backpressure because its committed empty tree can be the operation that makes eviction possible.
- Live clear obtains the dependency's non-cloneable prepared clear while holding the existing
  journal-mutation boundary and before allocating a sequence or writing journal authority. The
  preparation retains the dependency's clear, flush, compaction, and version-publication exclusion
  plus exact history admission across the journal write and required persistence step; only then
  does Fjall consume it to publish the empty version.
- A dependency denial or preparation failure changes no journal authority and leaves database
  health unchanged. A journal or persistence failure drops the unconsumed preparation and leaves
  the installed tree state unchanged under the existing failure-health policy. No unreserved
  preflight, guessed spare history slot, retry, or post-journal dependency denial substitutes for
  the prepared boundary.
- Atomic batch construction is fallible. It checks the prospective record count before growing its
  item storage and adopts exact-sized owned key/value backing only while `BatchCapacity` has
  sufficient remaining aggregate record, key-byte, and value-byte capacity. Journal encoding and
  recovery retain at most one separately admitted encoded-record workspace.
- Fjall supplies one dependency-owned database-wide memtable payload-byte and record-count budget.
  The dependency admits a prospective record before journal mutation, live publication, or recovery
  replay. Records remain counted while retired snapshots, cursors, nodes, or backing clones retain
  them, without exposing a dependency allocation formula through Fjall's API.
- Fjall separately tracks the latest installed unflushed logical charge. It applies each mutation's
  admitted and displaced logical outcome, transfers that state unchanged across rotation, and
  retires the exact committed logical discard returned by flush, clear, or prepared replay. A
  logical discard never directly frees still-retained dependency capacity.
- Live creation, write, batch, rotation, and memtable limits are the same invariants used by open
  and recovery. A database cannot successfully create durable state that the unchanged policy is
  structurally unable to reopen.

## Atomicity And Durability

- A successful batch commit means the complete journal write and in-memory publication both
  succeeded in their required order.
- A journal-write error is propagated and cannot be discarded before applying or publishing a
  batch in memory.
- Persistence barriers report every surfaced failure and never convert an earlier failed mutation
  into durable success.
- A committed lower-level flush retires its exact removed logical memtable byte-and-record-count
  charge
  before Fjall propagates a durability-confirmation error. A pre-commit flush failure retires no
  logical charge, and neither outcome bypasses dependency-owned physical retirement.
- A committed clear retires the exact active and sealed logical charge discarded by its installed
  empty version, including when durability confirmation fails. Write publication and logical
  accounting share a synchronization boundary with clear, while retained records remain counted
  until their actual owners disappear.
- Every direct, batch, and clear mutation revalidates that its keyspace handle belongs to the exact
  live database generation after entering the journal boundary. A foreign or stale handle cannot
  publish journal or memtable state.
- Fault tests cover failure before, during, and after journal write, in-memory publication, and
  persistence barriers, including reopen classification of ambiguous outcomes.

## Recovery And Keyspace Publication

- Fresh database creation is one staged candidate. The active journal, keyspace root, fixed metadata
  tree, runtime owners, and required directory barriers complete before the database `version`
  marker is published and its root directory is synchronized as the final commit. A returned
  pre-commit failure cleans and synchronizes unpublished Fjall-owned entries or preserves both the
  primary and cleanup failures; it cannot leave a committed database marker naming an incomplete
  database.
- The staged candidate retains the exact database-lock owner through abort. If failure follows
  marker publication, abort removes and durably retires the marker before destroying prerequisite
  components; component and lock retirement then cross their own ordered directory barriers.
  Lock-path identity is revalidated after OS-lock acquisition so an unlinked or replaced lock file
  cannot authorize a stale waiter.
- Database recovery is one staged candidate spanning the metadata tree, every catalog-referenced
  application keyspace, and complete sealed and active journal replay. Before any journal creation,
  truncation, sync, manifest cleanup, replay-clear publication, or orphan-directory deletion, the
  candidate validates all persisted structure and admits every tree and replayed merge topology
  under the immutable database policy. Dropping a denied candidate changes no durable state.
- A recovered `lsm-tree` blob tree is admissible only after the dependency has fixed-residently
  validated every live table indirection against the exact blob header association. A mismatched
  pre-fork ingestion placeholder is persisted corruption and prevents prepared-tree publication;
  Fjall supplies no wildcard, migration reader, or compatibility route around that result.
- Recovery uses the metadata catalog as authority and rejects missing referenced directories,
  incomplete configurations, duplicate identities, and inconsistent names. Filesystem-only numeric
  directories are deferred cleanup, not candidates that can silently replace or omit catalog state.
- After complete admission, one commit owner revalidates the candidate, activates and persists the
  journal, finishes every prepared tree, applies required replay-clear publications, removes proven
  unreferenced keyspace directories, installs the runtime map, and starts workers. It stops at the
  first failure; it does not continue by reconstructing a consumed dependency candidate.
- Every failure from final revalidation through worker publication carries one fixed-shape,
  content-free recovery progress value, the exact failing stage and component identity, and the
  unchanged nested cause. A dependency committed outcome advances the matching stage before it is
  wrapped. Such an outer recovery failure is never reclassified as direct pre-admission resource
  denial.
- Recovery progress records only bounded counts, identities, and stage flags. It does not retain
  paths, keys, values, decoded records, per-file error collections, or a second recovery candidate.
- New-keyspace creation has one pending-directory owner from before tree initialization until
  metadata publication. The parent `keyspaces` directory entry is durable before metadata may
  commit. A metadata pre-commit failure removes and syncs the unpublished directory or reports both
  the primary and cleanup failures. A committed metadata durability error keeps the directory,
  installs the runtime handle, and remains a typed committed outcome.
- Metadata creation consumes an `lsm-tree` publication outcome directly; Fjall never guesses commit
  state from a generic dependency error. The dedicated metadata ingestion route requires an empty
  active and sealed memtable state and cannot perform a preparatory flush.

## Bounded Recovery

- Catalog and journal inventory use validating count passes before allocating exact policy-bounded
  collections. Catalog configuration presence is fixed-shape state rather than a set of allocated
  field names. Keyspace-directory and orphan discovery stream entries and retain no orphan-path
  collection; committed cleanup rescans and derives one direct canonical child at a time.
- Journal admission first scans raw records through fixed-capacity storage, hashes the exact bytes
  written by the journal, validates batch structure, and computes prospective replay charges
  without retaining decoded batches, keys, or values. Logical batch length may take work
  proportional to durable input, but its resident traversal remains bounded by the configured
  record workspace, the admitted atomic-batch record count, and catalog state.
- The admission pass accepts the complete ordered journal set before replay mutates any prepared
  tree. Its journal-count-bounded result owns each file's exact accepted prefix and any deferred
  tail repair. No legacy decoded reader may reinterpret, allocate from, or repair bytes the
  admission pass rejected.
- Complete batches across sealed and active journals have strictly increasing ordinary sequence
  numbers below the transaction-reserved range. A duplicate, decreasing, or reserved sequence is
  checksummed semantic corruption rather than another identity for replay accounting or a
  repairable tail.
- One atomic batch may retain a content-free identity index containing only keyspace identities,
  checked lengths and charges, raw file offsets, and fingerprints. The index is allocated only
  after the declared batch count is admitted, resolves fingerprint collisions by rereading exact
  raw key bytes through fixed storage, validates the batch's configured record and byte ceilings,
  and retains only the last charge for equal same-sequence internal keys after the batch. It is not
  a decoded batch or retained key/value collection.
- Because prepared database recovery is exclusive, unpublished, and worker-free, raw admission uses
  `lsm-tree`'s dependency-owned content-length charge construction and non-mutating complete-charge
  validation. For each structurally and semantically valid batch whose record and byte extents fit
  policy, a mutation-free validation scan decodes every compressed item through one reusable
  policy-bounded record workspace before that batch advances replay-planning state. A decoding
  failure repairs from the start of that batch and cannot let a clear or replacement affect later
  admission. No aggregate reservation or concurrent capacity promise exists.
- Raw framing, extent, trailer, and checksum validity decide malformed-tail repair before any
  pending record, batch, or replay resource denial. A complete checksummed semantic violation then
  fails recovery, and only a structurally and semantically accepted batch may return its pending
  typed resource denial. Neither semantic failure nor resource denial contributes a repair plan.
- Catalog-indexed admission state tracks only journal-derived replay charge, the persisted
  watermark still applicable to that keyspace, and the current journal watermark. A replayed clear
  resets both the journal-derived charge and persisted watermark; an admitted sealed-journal
  watermark already covered by persisted state resets the journal-derived charge exactly as
  prepared replay will discard it.
- Only after the complete database candidate and replay plan satisfy every configured limit does
  replay mutate prepared memtables. For each batch it first revalidates the complete raw checksum
  and rebuilds the bounded content-free identity index, then rescans and obtains ordinary
  dependency admission while decoding and installing only the final occurrence of each equal
  internal key. It never allocates an overwritten same-batch record, clones or recompresses decoded
  values for checksum reconstruction, or retains a whole decoded batch.
- A structurally complete, raw-checksummed record whose declared encoded or decoded extent exceeds
  policy returns its typed resource denial before decompression. Truncation or raw structural and
  checksum failure retains journal repair semantics. A within-policy decompression failure retains
  its established malformed-tail outcome; resource denial never schedules repair.
- Persisted policy arrays and numeric fields are validated completely and fallibly before reaching
  dependency constructors. Required arrays contain between one and 255 entries; booleans are zero
  or one; restart intervals and the leveled L0 threshold are nonzero. Every floating value is
  finite: hash-index and Bloom bits-per-key ratios are nonnegative, Bloom false-positive rates are
  in the half-open range from zero through less than one, blob age and staleness ratios are in the
  closed range from zero through one, and leveled growth ratios are strictly positive. Empty
  required arrays, invalid tags, invalid booleans, invalid numeric domains, and identity overflow
  are unrecoverable persisted corruption, never a panic or resource denial.

## Recovery Filesystem And Scheduling

- Opening classifies the database root before new-database mutation. An absent root or an ordinary
  versionless directory containing only preserved `.DS_Store` or `._*` metadata may initialize; a
  present `version` entry routes to recovery; every other versionless inventory is uncommitted or
  foreign state and is rejected without creating a lock, keyspace root, journal, or version marker.
- The database root, `keyspaces` root, numeric keyspace roots, journal files, and every file or
  directory that recovery may mutate must have their required ordinary non-symlink type. Recovery
  validates without following links during preparation and repeats the relevant check immediately
  before mutation; nested tree cleanup relies on the matching `lsm-tree` contract.
- The database root contains only `version`, `lock`, `keyspaces`, canonical `<u64>.jnl` files, and
  preserved platform metadata named exactly `.DS_Store` or beginning with `._`. The `keyspaces`
  root likewise contains only canonical numeric directories and those preserved metadata names.
  Recovery rejects every other entry instead of silently excluding it from discovery.
- The greatest recovered journal and keyspace identities must each have a representable successor.
  A canonical maximum `u64` identity is unrecoverable persisted state rather than a database that
  can open but cannot later allocate its next durable identity.
- Cleanup derives only canonical direct children beneath revalidated owned roots. The filesystem
  threat model is persisted crash state while Fjall holds its exclusive database lock. Portable
  path checks do not claim protection from hostile concurrent root replacement.
- After final identity revalidation and before the first recovery mutation, commit performs one
  marker-free durability reconciliation: synchronize every admitted journal file in ascending
  identity order, then the database root and `keyspaces` root. Every reopen repeats these barriers
  even when the corresponding namespace mutation is already visible. A reconciliation failure
  stops with zero commit progress and identifies the exact file or directory stage; no persistent
  recovery intent or compatibility path is introduced.
- Journal repair, active-journal publication, sealed-journal retirement, and orphan-keyspace
  retirement synchronize their owning file or directory durability boundary before advancing
  recovery progress. A failure after an irreversible mutation reports the affected identity and
  completed-prefix count instead of returning an unqualified local I/O error.
- Journal-repair progress advances only after the repaired file is synchronized. Orphan retirement
  removes one canonical child, synchronizes `keyspaces`, and only then advances its prefix.
  Sealed-journal retirement likewise advances its completed prefix only after the journal-directory
  barrier covers the removed entries. Namespace visibility alone never counts as durable progress.
- Production opening always uses the implementation-fixed nonzero maintenance-worker count before
  database path access. A feature-gated non-production pause or fault controller may replace worker
  progress in tests, but callers cannot configure the production count and zero workers are not a
  supported runtime execution mode.
- Recovered flush work is represented by one keyspace-count-bounded plan with at most one queued or
  active owner. A worker advances the plan and rearms one wake while work remains. Startup does not
  enqueue one task and wake per keyspace, and channel closure or rearm failure becomes a typed
  terminal observed by health checks and every progress wait.
- Recovery installs all pending metadata and application maintenance into that unpublished plan,
  starts the complete worker pool, and only then publishes its single initial wake. No worker can
  mutate recovered state while a later worker spawn can still fail.

## Dependency And Release Discipline

- Fjall consumes `lsm-tree` through the local nested checkout at `crates/lsm-tree` while the two
  directories remain separate Git repositories and separate AIPM projects.
- Fjall consumes its journal compressor through the local nested checkout at `crates/lz4_flex`
  while those directories likewise remain separate Git repositories and separate AIPM projects.
- Upstream changes are selected deliberately against the recorded 3.1.6 baseline. The fork does
  not merge a moving upstream branch or preserve rejected behavior through compatibility shims.
- The fork's public API includes its crate-level Rust documentation and compiling examples; both
  describe and compile against the final API.
