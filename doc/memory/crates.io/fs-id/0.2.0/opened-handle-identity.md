# Reason For Investigation

Fjall Phase 20 must bind database-lock authority to the exact file object already opened and locked,
including Windows ReFS and an A-to-B-to-A replacement of the lock path. Fjall itself denies unsafe
code, Rust 1.90 keeps Windows by-handle metadata identity unstable, `file-id` accepts only paths,
and `same-file` uses a Windows identity that can collide on ReFS.

# Outcome

`fs-id` 0.2.0 supplies the required safe call boundary. `FileID::new(&File)` accepts an existing
open `std::fs::File`. On Windows its private implementation calls
`GetFileInformationByHandleEx(FileIdInfo)` and returns the volume serial plus the complete 128-bit
file ID. On Unix it calls `fstat64` and returns device plus inode. Fjall can therefore keep both the
locked handle and a current-path handle open, compare their exact identities, and retain the
original `File` as lock owner without introducing unsafe code into Fjall.

Cargo resolves crates.io `fs-id` 0.2.0 with checksum
`f1648c1b89e98d042d61b5c1ed0fbcd9dbd7815163864d20f8e7976a9b3af938`. The package declares Rust
1.66 and the Zlib license, has no optional features, and selects `winapi` on Windows, `libc` on
Unix, or `wasi` for the WASM target family. It passes Fjall's Rust 1.90 floor. The local use site is
`src/locked_file.rs`.

# Sources

- crates.io package `fs-id` 0.2.0 and its docs.rs API:
  <https://docs.rs/fs-id/0.2.0/fs_id/>.
- docs.rs `FileID` API, including the existing-file example and documented Windows
  `GetFileInformationByHandleEx` behavior:
  <https://docs.rs/fs-id/0.2.0/fs_id/struct.FileID.html>.
- Resolved registry sources `fs-id-0.2.0/src/lib.rs`, `src/windows.rs`, `src/unix.rs`, and
  normalized `Cargo.toml`, inspected 2026-07-27.
- Fjall `Cargo.toml`, resolver-updated `Cargo.lock`, and `src/locked_file.rs`; Windows
  `x86_64-pc-windows-msvc`, default and `test-faults` variants.
- Rust 1.90 compiler probe confirming `MetadataExt::volume_serial_number` and `file_index` remain
  behind the unstable `windows_by_handle` feature.
