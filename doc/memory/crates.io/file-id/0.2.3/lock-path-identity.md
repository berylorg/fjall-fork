# Reason For Investigation

Phase 17 abort must delete a locked fresh-candidate lock file without allowing a recovery waiter
that opened the old file object to mistake a later replacement pathname for the lock it acquired.
Stable Rust 1.90 does not expose Windows' high-resolution file identity through
`std::fs::Metadata`.

# Outcome

`file-id` 0.2.3 provides the needed bounded, content-free identity value. On Windows,
`get_high_res_file_id` opens the path with `FILE_FLAG_BACKUP_SEMANTICS` and uses
`GetFileInformationByHandleEx(FileIdInfo)` to return the documented volume serial plus 128-bit file
identifier. On Unix, `get_file_id` returns device and inode.

The earlier conclusion that comparing the pathname before opening and after locking was sufficient
is invalid. An A-to-B-to-A replacement can make both pathname samples report A while Fjall opened
and locked B. Version 0.2.3 exposes identity only from a path; its existing-file helpers are private,
so it cannot bind the already-opened lock handle without copying its platform implementation or
changing the dependency. See `doc/failures/lock-path-revalidation-does-not-prove-opened-object.md`.

The crate has no enabled optional features, declares Rust 1.77, and is compatible with Fjall's Rust
1.90 floor. Cargo resolves `file-id` 0.2.3 and its Windows-only `windows-sys` 0.60.2 dependency.
The former local use site was `src/locked_file.rs`; Phase 20 must use an opened-handle identity
primitive instead.

# Sources

- crates.io package `file-id` 0.2.3, MIT OR Apache-2.0, inspected with
  `cargo info file-id@0.2.3` on 2026-07-24.
- docs.rs source for `file-id` 0.2.3 `src/lib.rs`,
  <https://docs.rs/crate/file-id/0.2.3/source/src/lib.rs>, accessed 2026-07-24.
- Published VCS metadata identifies
  `https://github.com/notify-rs/notify.git`, commit
  `a1d7c2d8f80786679d58ec6d5986a1d4278bc8cf`, subpath `file-id`.
- Microsoft, `FILE_ID_INFO structure`,
  <https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_id_info>, accessed
  2026-07-24. Microsoft specifies that the volume serial and 128-bit file ID together identify an
  open file on one computer.
- Fjall `Cargo.toml` and resolver-updated `Cargo.lock`; default features only for `file-id`, Windows
  target `x86_64-pc-windows-msvc`.
