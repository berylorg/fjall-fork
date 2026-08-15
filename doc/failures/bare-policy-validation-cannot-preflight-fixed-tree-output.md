# Bare Policy Validation Cannot Preflight Fixed Tree Output

## Scope

Fjall grouped-policy acceptance before the final fixed keyspace configuration cutover.

## Invalidated Approach

Treat successful construction of the direct grouped limits as proof that every later metadata or
application tree configuration can produce durable output before any filesystem or catalog
mutation.

## Evidence

A zero encoded-block ceiling is a representable direct limit and reaches the dependency's metadata
output path before denial. `lsm_tree::Config::prepare_open` validates source topology but exposes no
mutation-free output-configuration preflight. Ingestion reaches its table writer and temporary-file
owner while applying the exact block policy.

Hard-coding a minimum block extent in Fjall would duplicate dependency-private format arithmetic,
and the final application algorithms are not fixed until the configurable administration surface
is removed.

## Course Correction

Phase 19 validates bare grouped relationships and translates each direct limit without formulas.
The final fixed-configuration cutover must obtain dependency-provided mutation-free validation or
preparation for metadata and application output, then invoke it before keyspace path or catalog
mutation.

## Affected Authority

- `doc/design.md`
- `doc/systems/bounded-storage-limits/design.md`
- `doc/plan.md` Phase 22
- `doc/rework/bounded-storage-api/REWORK.md`

## Remaining Risk

Until the fixed-configuration cutover closes this gap, an explicitly tiny but constructor-valid
block policy may reject later in an unpublished dependency output path. It must not be described as
fully applied configuration acceptance or hidden behind a guessed minimum.
