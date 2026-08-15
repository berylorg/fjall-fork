# Scope

Application and fixed-metadata compaction progress.

# Invalidated Approach

Treat one completed compaction generation, or an empty worker-wake channel, as proof that every
eligible table has converged to one desired topology.

# Evidence

The inherited ignored `keyspace_ingest` unit test busy-spun on worker-channel emptiness and then
expected four ingested tables to become one. Replacing that predicate with the Phase 7 exact
compaction-generation wait made the test deterministic, but the generation completed successfully
while all four tables remained.

The focused command was:

`cargo +1.90.0 nextest run --locked -E 'test(keyspace::test::keyspace_ingest)'`

# Why It Failed

One Fjall compaction request owns one complete dependency strategy attempt. The strategy may
legitimately choose no candidate or perform only a bounded topology step. Neither channel state nor
one successful attempt proves arbitrary topology convergence.

# Course Correction

The inherited test now verifies ingestion with zero test workers and makes no compaction claim.
Phase 7 compaction tests assert exact request ownership, completion, and terminal provenance.
Any phase that requires topology debt to disappear, including fixed-metadata maintenance, must
define explicit debt observation and rearming instead of equating one generation with convergence.

# Remaining Follow-Up

Phase 8 must use the fixed metadata tree's actual debt/progress signal when deciding whether another
bounded compaction generation is required.
