# Reason For Investigation

Fjall Phase 20 needed to prove that the database lock acquired through an opened file handle still
names the current lock-path object, including an A-to-B-to-A path replacement.

# Outcome

`same-file` 1.0.6 can retain an existing `std::fs::File` through `Handle::from_file`, reopen a path
through `Handle::from_path`, compare the two handles, and return the retained file through
`Handle::as_file`. This closes the path-only A-to-B-to-A hole on Unix and ordinary Windows
filesystems.

It is not sufficient for Fjall's exact Windows identity contract. Its Windows implementation uses
the volume serial plus the 64-bit file index from `BY_HANDLE_FILE_INFORMATION` and explicitly notes
that ReFS uses 128-bit identifiers, so distinct objects can compare equal. Fjall must instead query
`FILE_ID_INFO` for both the already-locked file and a concurrently opened current-path handle while
both remain open. The `same-file` dependency and its low-resolution comparison must not be the
authority for Phase 20 acceptance.

No optional features exist. The rejected draft resolved `same-file` 1.0.6 from crates.io with its
Windows-only `winapi-util` dependency; the accepted dependency graph no longer includes it. The
rejected local use site was `src/locked_file.rs`.

# Sources

- crates.io package `same-file` 1.0.6, exact resolution and checksum recorded in `Cargo.lock`;
  manifest declaration inspected in `Cargo.toml`.
- Registry source `same-file-1.0.6/src/lib.rs`, especially `Handle::from_path`,
  `Handle::from_file`, `Handle::as_file`, and derived equality.
- Registry source `same-file-1.0.6/src/win.rs`, especially its `BY_HANDLE_FILE_INFORMATION`
  identity key and documented ReFS limitation.
- Registry source `same-file-1.0.6/src/unix.rs`, which compares device and inode while retaining
  both open files.
- Target platform and build variant: Windows `x86_64-pc-windows-msvc`, Fjall default and
  all-feature library builds, inspected 2026-07-27.
