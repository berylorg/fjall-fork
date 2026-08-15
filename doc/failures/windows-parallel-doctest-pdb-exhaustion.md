# Windows Parallel Doctest PDB Exhaustion

## Invalidated Approach

Run Fjall's complete all-feature doctest corpus with rustdoc's default test parallelism on the
Windows development host regardless of remaining disk capacity.

## Evidence

`cargo +1.90.0 test --locked --all-features --doc` started 82 doctests while the Fjall Cargo target
occupied 29.2 GB and the C: drive had 94 MB free. The run failed after 13 passes with Windows error
112 and linker `LNK1201`, `LNK1140`, and `LNK1318` PDB write or concurrency-limit failures.

The exact generated target resolved to `C:\Users\user\p\berylorg\fjall-fork\target`; no abandoned
`rustdoctest*` temporary directories remained. `cargo clean` recovered 27.2 GiB. Re-running
`cargo +1.90.0 test --locked --all-features --doc -- --test-threads=1` passed all 82 doctests.

## Why It Failed

Each Windows doctest links a separate executable and PDB. Parallel linking multiplied transient PDB
and disk demand until the host and linker limits were exhausted. The failures did not identify a
Fjall source, API, or doctest behavior defect.

## Course Correction

The prior serialized `cargo test --doc` instruction is superseded by Beryl's current Cargo policy.
Maintained executable tests use cargo-nextest, and the accepted documentation gate builds
all-feature Rustdoc without running a separate doctest suite. Reintroducing doctest execution would
require an explicit Operator override and must retain serialized Windows linking.

Before deleting generated artifacts, resolve and verify the repository-local Cargo target; never
remove source or durable database data to make space.

Also inspect the host temp directory for abandoned Fjall database roots after doctest or executable
test processes, including successful doctest runs on this Windows host. Never delete a broad
`.tmp*` pattern: require each direct child to contain Fjall's `keyspaces`, `journals`, or `version`
root marker, verify no Cargo, rustdoc, nextest, or Fjall test process remains, and delete only that
resolved marker-verified set.

## Affected Work

Historical Fjall Phase 14 used the serialized all-feature invocation. Phase 15 found 1,870
marker-verified abandoned Fjall test databases consuming about 115 GiB; clearing only those roots
restored enough capacity for both doctest modes. Each of two later successful serialized doctest
pairs left another 156 marker-verified roots, confirming that clean doctest process exit can still
leave this generated data behind. Current Phase 26 does not run that obsolete gate.
