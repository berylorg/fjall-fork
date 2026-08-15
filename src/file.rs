// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::path::Path;

pub const MAGIC_BYTES: &[u8] = &[b'F', b'J', b'L', 3];

pub const KEYSPACES_FOLDER: &str = "keyspaces";

pub const LOCK_FILE: &str = "lock";
pub const VERSION_MARKER: &str = "version";
pub(crate) const PENDING_VERSION_MARKER: &str = "version.pending";

pub const LSM_CURRENT_VERSION_MARKER: &str = "current";

#[cfg(not(target_os = "windows"))]
pub fn fsync_directory<P: AsRef<Path>>(path: P) -> std::io::Result<()> {
    let path = path.as_ref();

    let file = std::fs::File::open(path).inspect_err(|e| {
        log::error!("Failed to open directory at {}: {e:?}", path.display());
    })?;

    debug_assert!(file.metadata()?.is_dir());

    file.sync_all().inspect_err(|e| {
        log::error!("Failed to fsync directory at {}: {e:?}", path.display());
    })
}

#[cfg(target_os = "windows")]
pub fn fsync_directory<P: AsRef<Path>>(path: P) -> std::io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;

    // Required by CreateFile to obtain a directory handle.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

    let path = path.as_ref();
    let directory = std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .inspect_err(|error| {
            log::error!(
                "Failed to open directory for synchronization at {}: {error:?}",
                path.display()
            );
        })?;

    debug_assert!(directory.metadata()?.is_dir());
    directory.sync_all().inspect_err(|error| {
        log::error!(
            "Failed to synchronize directory at {}: {error:?}",
            path.display()
        );
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn directory_synchronization_is_operational() -> std::io::Result<()> {
        let directory = tempfile::tempdir()?;
        super::fsync_directory(directory.path())
    }
}
