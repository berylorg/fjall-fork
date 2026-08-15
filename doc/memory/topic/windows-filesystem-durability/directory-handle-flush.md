# Reason For Investigation

Phase 17 completion review found that Fjall's Windows `fsync_directory` implementation returned
success without issuing a durability operation even though fresh-database commit and abort depend
on ordered directory-entry barriers.

# Outcome

Windows can execute the required barrier through stable Rust without another dependency. Open the
existing directory for write access with `OpenOptionsExt::custom_flags` set to
`FILE_FLAG_BACKUP_SEMANTICS` (`0x02000000`), then call `File::sync_all`. Microsoft documents that
the flag is required to obtain a directory handle, that `FlushFileBuffers` requires write access,
and that the flush sends buffered file information to the storage device. Rust documents
`sync_all` as synchronizing content and metadata.

A local Windows probe on 2026-07-24 confirmed that a read-only directory handle returns access
denied from `sync_all`, while write-only and read-write directory handles both synchronize
successfully. The write-only form also compiled and ran successfully with Rust 1.90.0. Fjall now
uses that form and propagates both directory-open and synchronization failures.

# Sources

- Microsoft, `CreateFileA function`, `FILE_FLAG_BACKUP_SEMANTICS` and directory remarks,
  <https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea>, accessed
  2026-07-24.
- Microsoft, `Directory Handles`,
  <https://learn.microsoft.com/en-us/windows/win32/fileio/obtaining-a-handle-to-a-directory>,
  accessed 2026-07-24.
- Microsoft, `FlushFileBuffers function`,
  <https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers>,
  accessed 2026-07-24.
- Rust standard library, `std::os::windows::fs::OpenOptionsExt`,
  <https://doc.rust-lang.org/std/os/windows/fs/trait.OpenOptionsExt.html>, accessed 2026-07-24.
- Rust standard library, `std::fs::File::sync_all`,
  <https://doc.rust-lang.org/std/fs/struct.File.html#method.sync_all>, accessed 2026-07-24.
- Local probes compiled with the active Rust toolchain and Rust 1.90.0 against the Fjall checkout
  directory on Windows; write-capable directory `sync_all` returned success in both probes.
