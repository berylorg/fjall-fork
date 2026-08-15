# Worker Lifetime Post-Start Accounting

## Invalidated Approach

The worker lifetime guard incremented the shared active-worker counter as the first instruction
inside each newly spawned thread and decremented it from `Drop` on every exit path.

## Why It Failed

Thread creation can succeed before the new thread is scheduled. A database dropped in that window
can observe an active count of zero, release the runtime, and stop sending close messages before the
worker begins. The worker then starts with self-owned channel handles and no database owner left to
coordinate its shutdown.

## Retained Lesson

Reserve each worker lifetime before calling the spawn API and move that reservation guard into the
thread. Dropping the spawn closure on creation failure and dropping the guard on every thread exit
then release exactly the same pre-spawn reservation, while immediate database drop always observes
all successfully requested workers.

## Partial Startup Extension

The first Phase 7 completion review found a second ownership gap: collecting all join handles into
one temporary vector and publishing that vector only after every spawn succeeds detaches earlier
workers when a later spawn fails. Dropping a Rust `JoinHandle` does not stop or join its thread.

Worker startup now registers each successful handle in the pool immediately. If a later spawn
fails, normal database teardown closes and joins every registered worker. The deterministic
`partial_worker_startup_rolls_back_every_started_worker` regression injects failure at the second
spawn, observes complete active-worker release, and proves the same database path can reopen.
