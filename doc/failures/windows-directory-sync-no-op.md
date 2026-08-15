# Invalidated Approach

The Windows implementation of `fsync_directory` returned success without opening or flushing the
directory.

# Why It Failed

Fresh creation, abort, journal rotation, keyspace publication, and recovery use directory
synchronization as an ordered durability barrier for filesystem entries. Reporting success without
issuing the barrier made those cross-platform guarantees false on Windows.

# Correction

Windows now opens the directory for write access with `FILE_FLAG_BACKUP_SEMANTICS` and calls
`File::sync_all`, propagating failures from both operations. The exact platform API evidence and
local probes are retained under `doc/memory/topic/windows-filesystem-durability`.

# Reuse

An authoritative durability promise must either have a real implementation on every supported
platform or explicitly exclude a platform. A successful no-op is not a portable approximation of
an ordered persistence barrier.
