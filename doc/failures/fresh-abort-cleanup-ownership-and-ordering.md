# Invalidated Approach

Fresh-database abort originally dropped the staged runtime before filesystem cleanup. The runtime
owned the only database-lock guard, so a failure after `version` publication could release
exclusion while abort was deleting the marker and prerequisite components.

The first cleanup ordering also removed the marker and components before one shared root-directory
synchronization.

# Why It Failed

A concurrent opener could acquire the database lock while the failed candidate still exposed a
published marker or was deleting state that recovery needed. Separately, a crash could persist
component deletion without persisting marker deletion, leaving a durable committed marker naming
an incomplete database.

Keeping an open handle alone is insufficient once the lock pathname can be removed: a waiter may
have opened the old file object, or a new file may appear at the same pathname.

# Correction

The staged candidate retains its own clone of the exact lock guard after runtime shutdown.
Published-marker removal crosses a dedicated database-root synchronization barrier before any
component is destroyed. Component and lock retirement have their own ordered barriers, and lock
acquisition compares the pathname's stable file identity before opening and after obtaining the OS
lock so a stale file object cannot authorize recovery.

# Reuse

When one durable marker commits a multi-object candidate, failed publication must retire and
synchronize that marker before destructive cleanup. The candidate's exclusion owner must outlive
every operation whose result could still be observed or modified by a concurrent opener.
