# Fresh Database Version Precedes The Metadata Tree

## Invalidated Approach

Create and synchronize the database `version` marker before opening the fixed metadata tree, then
return an ordinary error if metadata-tree creation fails.

## Evidence

`Database::create_new` creates the journal and publishes the synchronized database marker before
calling `lsm_tree::Config::open` for `keyspaces/0`. A returned tree-creation error can therefore
leave a root that classifies as an existing database even though required metadata state never
completed.

## Why It Failed

The version marker is the durable classification boundary used by later opening. Publishing it
before every required fresh-database component succeeds turns a pre-commit failure into an
incomplete committed root that ordinary recovery must reject.

## Course Correction

Fresh database creation becomes one staged candidate. It completes the journal, metadata tree,
runtime owners, and directory barriers before publishing and synchronizing the version marker as
the final commit. Returned pre-commit failures clean unpublished owned state with compound cleanup
provenance.

This correction is independent of recovered-database commit and remains a later plan phase.

## Affected Authority

The target is owned by `doc/design.md` and Phase 17 of `doc/plan.md`.
