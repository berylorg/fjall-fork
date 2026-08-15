# Scope

Fjall Phase 10 migration of default sequence-recovery fixtures from the obsolete unchecked
zero-worker opening mode to the supported production worker lifecycle.

# Invalidated Approach

Mechanically replacing `worker_threads_unchecked(0)` with `worker_threads(1)` while retaining exact
foreground `seqno + 1` assertions, or suppressing worker startup while leaving the host-dependent
default worker count to size the bounded wake channel.

# Evidence

`cargo nextest run --locked --test worker_opening --test seqno_recovery --test recovery_staged
--test batch_recovery` failed `seqno_recovery::recover_seqno` after a background metadata
compaction advanced the shared sequence between foreground writes. The other 14 focused default
tests passed. Static review then showed that a suppressed default-sized worker pool could leave the
test named `full_wake_channel_does_not_lose_coordinator_owned_work` with capacity greater than the
two wakes it publishes.

# Why It Failed

Production maintenance publications legitimately share the database sequence counter. Exact
foreground-only increments were observable only because the obsolete zero-worker mode suppressed
all concurrent maintenance; they are not a production opening invariant. The old zero count also
produced a capacity-one channel through `pool_size.max(1)`, so startup suppression alone did not
preserve every fixture's deterministic topology.

# Course Correction

Keep the default sequence suite on one real worker and assert monotonic foreground progress,
non-regression across recovery, visibility coherence, and data preservation. Retain exact
foreground-only sequence accounting separately under the explicit test-only worker-suppression
opening boundary. Every migrated zero-worker fixture explicitly configures one worker before
suppression, preserving its former capacity-one wake channel; tests that intentionally need a
larger suppressed channel configure that positive count explicitly. No production zero-worker
configuration or compatibility opener is restored.

# Affected Authority

This correction remains inside Fjall `doc/plan.md` Phase 10. It does not change `doc/design.md`:
production still requires at least one worker, while deterministic suppression remains test-only.
