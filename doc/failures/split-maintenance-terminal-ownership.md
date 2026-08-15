# Split Maintenance Terminal Ownership Cannot Preserve First Failure

## Scope

Fjall application flush and compaction progress, synchronous poison publication, worker panic
handling, and `Database::health`.

## Invalidated Approach

Store direct resource denial and non-resource background failure in separate `OnceLock` cells, keep
generic poison in a separate atomic flag, and choose among those states when health is queried.

That layout does not have one atomic first-terminal decision. A later non-resource failure can fill
its cell after a direct denial and override the denial. Conversely, worker panic handling can set
generic poison before retaining `MaintenanceWorkerPanicked`, permanently flattening the exact
panic outcome. The normal maintenance-request helper has the same ordering hazard if it retains a
raw wake failure before an ingestion caller can combine that failure with its committed
publication outcome.

## Evidence

The Phase 7 maintenance-progress review found the denial/failure override directly in
`Supervisor::current_maintenance_error`. The deterministic
`worker_panic_notifies_waiters_with_one_exact_terminal` test then returned `Error::Poisoned`
instead of the required retained `MaintenanceWorkerPanicked` when panic handling published poison
first. Ingestion-path review likewise showed that the existing match discarded a simultaneous
maintenance failure whenever the dependency result was already an error.

## Course Correction

Use one supervisor-owned `OnceLock<MaintenanceTerminal>` for denial, exact background failure, and
generic poison. Publish every terminal while holding the maintenance progress notification
boundary. Retain an exact worker panic before any defensive poison guard runs. Let callers that
own a committed primary outcome compose a raw wake failure before terminal retention. All later
terminal attempts leave the first classification unchanged, and the same publication wakes
generation and journal-progress waiters.

## Affected Work

Fjall Phase 7 owns the replacement and deterministic denial, failure, panic, synchronous-poison,
and simultaneous-waiter coverage. The target design in `doc/design.md` is unchanged.
