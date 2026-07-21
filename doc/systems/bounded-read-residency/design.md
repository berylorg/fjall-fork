# Goals

Coordinate Fjall and its independently owned `lsm-tree` dependency so one database-open policy
places an enforceable upper bound on all dependency memory that can coexist during point, cursor,
and exhaustive validation reads.

Let callers inspect exact record metadata and reserve their own decoding and result residency
before Fjall acquires the stored value.

## Non-goals

- Owning caller buffers, decoded records, process-wide admission, or Beryl-specific error policy.
- Estimating residency from observed topology after iterator construction.
- Treating a large constant, cache eviction, or key-value separation as proof of a complete bound.
- Providing an alternate unbounded read route for callers that do not select a policy.

# Decisions

## Open-Time Policy

- One immutable policy is supplied before database recovery or creation and applies to Fjall's
  metadata tree plus every existing or subsequently created keyspace.
- The policy includes checked ceilings for encoded endpoints, block input and decoded residency,
  cache admission, per-source cursor state, total merge sources, and one metadata-first lookahead.
- Recovery validates persisted topology and block envelopes against the policy before publishing an
  open database. It never opens first and attempts to reduce residency afterward.
- Keyspace creation and ingestion cannot select weaker limits than the owning database.

## Cursor Sequence

- Fjall constructs a cursor only after `lsm-tree` confirms that its complete fixed-ceiling source
  workspace is admissible.
- Advancing the cursor yields snapshot-bound key identity and stored-value length without acquiring
  a separate content-sized value allocation.
- The caller may then admit its own result and decode residency before requesting the value from the
  same cursor record.
- One-record lookahead, forward and reverse traversal, endpoint ownership, empty results, and
  continuation detection are included in the declared peak rather than hidden as iterator detail.

## Topology And Mutation

- The configured source ceiling is maintained across ordinary mutation, batching, flush, compaction
  installation, ingestion, and recovery, not merely checked by range tests.
- A proposed state that would exceed the ceiling waits through existing bounded maintenance only
  when forward progress is guaranteed; otherwise it fails before publication with a typed result.
- A database whose persisted topology exceeds the selected ceiling fails recovery. It is never
  exposed through a degraded unbounded reader.

## Failure And Accounting

- Fjall preserves the distinction between caller policy denial, corrupt persisted metadata,
  dependency I/O, decompression failure, and database poison.
- Policy denial before allocation leaves database health and durable state unchanged.
- Content-free diagnostics may report configured limits, observed source counts, denial classes,
  and aggregate high-water facts. They never retain keys, values, block contents, or caller data.
- Verification covers simultaneous point and cursor reads, exact and over-limit records, adversarial
  topology and block metadata, cache paths, recovery, ingestion, compaction, repeated reads, and
  complete release after success and every failure class.
