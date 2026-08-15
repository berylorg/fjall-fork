# Recovered Deletion Loop Skips Multiple Plan Items

## Scope

Fjall recovered-plan cursor ownership when a captured application keyspace disappears.

## Invalid Approach

Plan claim treated a missing or deleted keyspace as an inline skip, advanced the cursor, and
continued looping until it found a live task or exhausted the plan.

## Evidence

One generic worker wake could therefore terminally classify one or more deleted plan items and
execute a later live item in the same tick. That violated the plan's one-item progression boundary
and made the cursor delta depend on how many captured keyspaces disappeared.

## Course Correction

A missing or deleted current keyspace is now claimed as one explicit content-free recovered
terminal item. Normal recovered completion validates that the keyspace is still gone, advances
exactly one cursor position, and publishes the next wake while work remains. Abandonment retains the
same cursor just like any other active recovered item.

Focused coverage deletes the current captured keyspace, consumes one plan wake, and proves the
completed prefix advances by exactly one while the next item remains queued.
