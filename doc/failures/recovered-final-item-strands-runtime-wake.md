# Recovered Final Item Strands A Runtime Wake

## Scope

Fjall's shared maintenance queue, capacity-bounded worker wake channel, and recovered-plan yield
boundary.

## Invalid Approach

Recovered completion published another wake only while the recovered plan itself had work left.
It assumed an ordinary request queued during the active recovered item owned an independent wake.

## Evidence

The worker channel coalesces a `Full` send as success because an existing generic wake normally
drains the shared queue. A recovered worker deliberately stops after one recovered item. When an
ordinary task queued behind the final recovered token while the sole wake was already buffered, the
worker consumed that wake, completed the plan, yielded, and left the ordinary task queued without a
wake or terminal.

## Course Correction

Recovered completion now treats any remaining shared queue entry as requiring one handoff wake,
including after the plan reaches its final item. The wake is published while maintenance ownership
remains locked, so a buffered wake may safely coalesce and an empty channel receives the credit
needed by the ordinary queue.

Focused coverage fills the capacity-one channel with the plan wake, coalesces an ordinary flush
behind the plan, consumes the sole wake, completes the final recovered item, and proves the ordinary
queue receives and consumes one replacement wake.
