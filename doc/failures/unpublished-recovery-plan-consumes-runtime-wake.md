# Unpublished Recovery Plan Consumes A Runtime Wake

## Scope

Fjall recovered-maintenance ownership and the generic maintenance wake channel.

## Invalid Approach

Phase 15 initially installed the recovered plan's logical token in the runnable maintenance queue
while intentionally withholding its initial worker-channel wake until Phase 16.

## Evidence

`cargo nextest run --locked --test compaction_filter compaction_filter_recover --no-capture`
reliably timed out. A focused trace showed recovered metadata compaction complete, after which the
runtime rotation waiter made no progress.

The first runtime maintenance request published a generic wake. That wake claimed the unpublished
recovered token at the front of the queue. The worker correctly stopped after one recovered item,
leaving the runtime task queued without another wake.

## Course Correction

Installation retains the recovered plan as idle and does not put a token in the runnable queue.
The explicit initial-publication boundary now publishes the wake and, while holding the maintenance
state lock, makes the plan queued and appends its sole token. A worker cannot claim recovered work
before successful publication.

Phase 15 tests must distinguish installed ownership from runnable queued ownership and prove that
an unpublished plan cannot consume an ordinary runtime wake.
