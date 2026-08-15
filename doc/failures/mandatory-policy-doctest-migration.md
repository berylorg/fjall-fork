# Mandatory Policy API Left The Doctest Corpus Stale

## Scope

Fjall Rust API documentation after the mandatory `StoragePolicy` builder cut.

## Invalidated Approach

Updating only the crate-root example does not make the public documentation corpus compile after
`Database::builder`, `SingleWriterTxDatabase::builder`, and `OptimisticTxDatabase::builder` began
requiring an explicit policy.

## Evidence

`cargo +1.90.0 test --doc --locked` on 2026-07-22 ran 81 doctests. The updated
`src/lib.rs` example passed, while 80 older method examples failed because they still call the
removed one-argument builders without a `StoragePolicy`.

## Course Correction

Do not report the full doctest suite as green during the intervening storage-policy phases. The
already-planned public-API migration must update every method example to the final mandatory policy
shape and then run the complete default and all-feature doctest suites. Runtime policy phases still
update the crate-root example and documentation for each newly installed public dimension.

## Affected Work

The gap predates live application-keyspace admission and does not invalidate its runtime boundary.
Fjall Phase 9 closed it by migrating all 80 stale item examples and passing both locked doctest
configurations 81/81. This note remains the reason future mandatory public-API cuts must include the
complete Rust API documentation corpus.
