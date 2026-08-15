# Scope

Fjall database-lock acquisition and exact same-path database-generation identity.

# Invalidated Approach

Treat the lock path's file identity before `open` and after `try_lock` as proof that the acquired
file handle still names the current lock object.

# Evidence

`src/locked_file.rs::LockedFileGuard::try_acquire` captured both identities by reopening the path.
An A-to-B-to-A replacement can therefore make both path samples report A while the acquired and
locked handle still owns B.

# Why It Failed

Two path observations prove only that the path returned to the same object. They do not bind the
already-opened handle to either observation, so the guard can authorize a stale lock generation.

# Course Correction

After acquiring the OS lock, open the current path and compare identities derived from both open
file handles while both remain alive. Windows uses the volume serial and complete 128-bit
`FILE_ID_INFO` identifier; Unix uses device and inode. Retry only when those exact objects differ,
and retain the original opened handle as the complete lock owner.

# Affected Work

- `doc/design.md` exact database and generation identity.
- `doc/plan.md` Phase 20.
- Focused lock replacement and same-path recovery identity tests.

# Remaining Risk

The filesystem threat model remains persisted crash state and ordinary competing openers. This
correction does not claim protection from a hostile process that can rewrite database children in
place while Fjall holds its exclusive lock.
