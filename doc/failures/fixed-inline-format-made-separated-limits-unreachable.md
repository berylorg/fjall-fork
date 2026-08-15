# Scope

Fjall's fixed application-keyspace format during the bounded-storage API rework.

# Invalidated Approach

Phase 22 accepted `CreateOptions::default()` with key-value separation disabled while the public
policy, read design, and Beryl acceptance gate retained dedicated separated-value limits and
metadata-first acquisition requirements.

# Decisive Evidence

`CreateOptions::default()` set `kv_separation_opts` to `None`, and
`CreateOptions::validate_fixed_format` accepted only an exact encoding of that default. Production
could therefore neither create nor recover a separated application tree.

The Phase 23 exact/over-limit separated-read fixture could write a blob tree only through a
`test-faults` construction seam. Reopening it through ordinary `Database::recover` returned the
fixed-format `Unrecoverable` error before any read, proving that test-only coverage would not
represent the production boundary.

# Why It Failed

The accepted fixed format made `SeparatedValueReadLimits` and delayed separated-value acquisition
unreachable for application data. Large application values remained inline, contrary to the
storage-system contract that relies on a practical inline threshold and metadata-first acquisition
for larger values.

# Course Correction

Use one explicitly Fjall-owned fixed application-tree format with a 1 KiB separation threshold and
feature-selected compression. Keep the metadata tree nonseparated, expose no per-keyspace format
choice, and reject the withdrawn inline-only format without a compatibility or migration reader.

# Affected Authority

- `doc/design.md`
- `doc/systems/bounded-storage-limits/design.md`
- `doc/plan.md` Phase 23
- `doc/rework/bounded-storage-api/REWORK.md`
- Beryl root `doc/plan.md` Phase 42

# Remaining Risk

Databases created with the withdrawn work-in-progress inline-only application format are not valid
inputs to the corrected fork. Future fixed-format changes must preserve both compression modes,
format-first recovery classification, and mutation-free rejection of noncanonical persisted state.
