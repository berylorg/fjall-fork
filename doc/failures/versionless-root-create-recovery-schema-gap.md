# Versionless Root Creation And Recovery Schema Gap

## Invalidated Approach

Treat absence of the database `version` marker as sufficient evidence that the target is safe for
new-database creation.

## Why It Failed

Upstream Fjall ignored arbitrary non-journal root entries during recovery, so creating beside an
unrelated entry remained internally consistent. Phase 12 replaced that permissive inventory with a
closed schema that rejects every entry except Fjall-owned state and preserved `.DS_Store` or `._*`
metadata.

Keeping marker absence as the sole creation test allowed the first open to create durable Fjall
state beside a foreign entry, while the next open routed through recovery and rejected the same
entry. The fork could therefore create a database that its unchanged policy could not reopen.

## Course Correction

Opening classifies the root without following links or mutating it. Missing and metadata-only
versionless roots may initialize, a present `version` entry selects recovery, and every other
versionless inventory rejects before Fjall creates durable state. Partial initialization remains
uncommitted state; automatic cleanup or reuse requires a separate admitted protocol.

Phase 12 tests preserve the rejected inventory byte-for-byte, prove metadata-only initialization
and reopen, and retain the existing wrong-type and linked-root coverage.
