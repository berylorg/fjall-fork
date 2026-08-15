# Fjall

This repository is Beryl's owned, unpublishable fork of Fjall 3.1.6. It is consumed through a
local Cargo path and is optimized for Beryl's storage lifecycle rather than upstream API
compatibility.

The maintained boundary provides:

- Explicit fresh-only creation and existing-only recovery.
- One immutable checked storage policy for database and tree risk boundaries.
- Fixed-policy keyspace creation, opening, and existence checks.
- Coherent cross-keyspace snapshots with metadata-first point and finite or exhaustive cursor reads.
- Checked-capacity cross-keyspace atomic batches with owned inputs and mandatory durability.
- Automatic bounded background maintenance with observable database health.
- Opaque errors with stable class and mutation commit-state classification.

It deliberately does not expose configurable keyspace algorithms, keyspace deletion, manual flush
or compaction, general transactions, raw dependency objects, or caller-selected worker counts.

## Basic usage

```toml
fjall = { path = "../fjall-fork" }
```

```rust
use fjall::{
    BlockReadLimits, Config, Database, DatabaseStorageLimits, PersistMode,
    RetainedTopologyLimits, SeparatedValueReadLimits, StoragePolicy, TreeReadLimits,
};

fn main() -> fjall::Result<()> {
    let block = BlockReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
    let values = SeparatedValueReadLimits::new(4 * 1_024 * 1_024, 4 * 1_024 * 1_024)?;
    let topology = RetainedTopologyLimits::new(4_096, 4_096, 4_096, 64)?;
    let tree = TreeReadLimits::new(u16::MAX.into(), block, values, 64, topology)?;
    let database = DatabaseStorageLimits::new(
        16,
        u64::from(u8::MAX),
        16,
        100_000,
        64 * 1_024 * 1_024,
        64 * 1_024 * 1_024,
        64 * 1_024 * 1_024,
        64 * 1_024 * 1_024,
        16 * 1_024 * 1_024,
        64 * 1_024 * 1_024,
        100_000,
    )?;
    let policy = StoragePolicy::new(tree, database)?;

    // A database may contain multiple keyspaces
    // You should probably only use a single database for your application
    let database_path = std::env::current_dir()?.join("my_database");
    let db = Database::create(Config::new(policy, &database_path)?)?;
    // Use Database::recover with a fresh Config when the database must already exist.

    // Each keyspace is its own physical LSM-tree, and thus isolated from other keyspaces
    let items = db.create_keyspace("my_items")?;

    // Batch capacity is checked by the same immutable policy before item storage is allocated.
    let capacity = policy.batch_capacity(1, 1, 5)?;
    let mut batch = db.batch(capacity, PersistMode::Buffer)?;
    batch.insert(
        &items,
        b"a".to_vec().into_boxed_slice(),
        b"hello".to_vec().into_boxed_slice(),
    )?;
    batch.commit()?;

    // Inspect stored metadata before acquiring the exact snapshot-visible value
    let snapshot = db.snapshot()?;
    let selected = snapshot
        .point(&items, b"a")?
        .expect("the inserted item should be visible");
    assert_eq!(5, selected.stored_value_len());
    assert_eq!(b"hello", selected.acquire()?.value());

    // Or remove it again
    items.remove("a")?;

    // Sync the journal to disk to make sure data is definitely durable
    // When the database is dropped, it will try to persist with `PersistMode::SyncAll` automatically
    db.persist(PersistMode::SyncAll)
}
```

## Durability

Every batch chooses a mandatory `PersistMode` at construction. Its exact record, key-byte, and
value-byte capacities come from `StoragePolicy::batch_capacity`, and its inputs use exact owned
backing. Mutations are journaled before live publication. A `Buffer` batch followed by
`Database::persist(PersistMode::SyncAll)` is the intended explicit durable-success sequence.
Persistence errors retain their I/O classification and commit state through `Error`.

Dropping a database attempts a synchronous persistence barrier, but applications should not use
drop as their success acknowledgement.

## Lifecycle And Concurrency

A database path may be opened by only one process at a time. `Database` and `Keyspace` handles are
thread-safe and cloneable within that process.

`Database::create` accepts an absent target or an admitted fresh directory; it never reuses a
versioned or foreign database. `Database::recover` accepts only an existing, versioned database.
Keyspace creation never doubles as lookup; use `create_keyspace`, `open_keyspace`, or
`keyspace_exists` according to the intended state transition.

## Memory usage

The required `StoragePolicy` caps material read output, retained topology, shared block-cache
weight, memtable payload and records, journal files and record workspaces, keyspace count, and
atomic-batch content. These are direct practical risk limits, not an estimate of every allocator
byte used by the process.

## Error handling

`Error` is opaque. Consumers branch on `Error::class`, `Error::commit_state`, and the bounded
recovery progress accessors instead of matching dependency or implementation variants.
`Database::health` reports the first retained autonomous-maintenance terminal while reads remain
available after a direct policy denial.

## Feature flags

### lz4

Enables the fixed `LZ4` storage configuration through Beryl's owned `lz4_flex` fork.

*Enabled by default.*

### test-faults

Enables deterministic white-box fault controls for the maintained test suites. Production
consumers must not enable this feature.

## Stable disk format

Every application keyspace uses one fixed persisted tree format: values below 1 KiB remain inline,
while values at or above 1 KiB use separated storage. Separated payloads use LZ4 when the `lz4`
feature is enabled and no compression otherwise. Recovery accepts exactly that feature-selected
format. There is no public configuration, alternate inline-only format, or migration API.

## Examples

The inherited standalone applications under `examples/` are reference snapshots outside this
fork's maintained verification scope. The example above and crate documentation define the current
maintained usage surface.

## License

All source code is licensed under MIT OR Apache-2.0.

All contributions are to be licensed as MIT OR Apache-2.0.
