# Journal Progress Notification Cannot Reenter Its Wait Lock

## Scope

Journal-file backpressure, maintenance wake failure, and terminal notification.

## Invalidated Approach

Hold the journal-progress mutex while requesting keyspace rotation so a capacity check and later
condition-variable wait cannot lose a notification.

## Evidence

The first Phase 7 completion review found that a failed rotation wake is retained synchronously.
Terminal retention notifies journal waiters by acquiring the same non-reentrant mutex already held
by `apply_journal_backpressure`, deadlocking before the blocked mutation can observe the error.

The deterministic
`failed_rotation_wake_resolves_journal_backpressure_without_lock_reentry` regression exercises the
real full-capacity path and injected wake failure.

## Why It Failed

Lost-wake protection does not authorize invoking a callback that can recursively enter the same
mutex. Maintenance requests can synchronously publish terminal progress and must be treated as
reentrant external work.

## Course Correction

Backpressure releases the progress mutex around rotation requests, reacquires it, then rechecks
terminal state and journal capacity before waiting. Journal maintenance performed while the mutex
is already held uses a lock-aware notification helper. The condition-variable predicate remains
protected without recursive acquisition.

## Remaining Risk

Future work executed under the progress mutex must be audited for synchronous terminal publication
or any other path back to `notify_journal_progress`.
