// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::{
    fs::{File, OpenOptions},
    path::Path,
    sync::Arc,
};

struct LockedFileGuardInner(File);

impl Drop for LockedFileGuardInner {
    fn drop(&mut self) {
        log::debug!("Unlocking database lock");

        self.0
            .unlock()
            .inspect_err(|e| {
                log::warn!("Failed to unlock database lock: {e:?}");
            })
            .ok();
    }
}

#[derive(Clone)]
pub struct LockedFileGuard(Arc<LockedFileGuardInner>);

impl LockedFileGuard {
    pub fn create_new(path: &Path) -> crate::Result<Self> {
        log::debug!("Acquiring database lock at {}", path.display());

        let file = File::create_new(path)?;
        if let Err(error) = file.try_lock() {
            let primary = match error {
                std::fs::TryLockError::Error(error) => {
                    log::error!(
                        "Failed to acquire a newly created database lock at {}: {error:?}",
                        path.display()
                    );
                    crate::Error::io(error)
                }
                std::fs::TryLockError::WouldBlock => crate::Error::locked(),
            };
            drop(file);
            return Err(cleanup_created_lock(path, primary));
        }

        let locked_identity = match bind_newly_created_locked_file(file, path) {
            Ok(Some(locked_identity)) => locked_identity,
            Ok(None) => return Err(crate::Error::locked()),
            Err(error) => {
                return Err(cleanup_created_lock(path, crate::Error::io(error)));
            }
        };

        Ok(Self(Arc::new(LockedFileGuardInner(locked_identity))))
    }

    pub(crate) fn sync_all(&self) -> std::io::Result<()> {
        self.0 .0.sync_all()
    }

    pub fn try_acquire(path: &Path) -> crate::Result<Self> {
        const RETRIES: usize = 3;

        log::debug!("Acquiring database lock at {}", path.display());

        for i in 1..=RETRIES {
            let file = OpenOptions::new().read(true).write(true).open(path)?;

            match file.try_lock() {
                Ok(()) => {
                    if let Some(locked_identity) = bind_locked_file_to_path(file, path)? {
                        return Ok(Self(Arc::new(LockedFileGuardInner(locked_identity))));
                    }

                    log::warn!(
                        "Database lock identity changed while acquiring {}",
                        path.display()
                    );
                    if i == RETRIES {
                        return Err(crate::Error::locked());
                    }
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                Err(error) => {
                    drop(file);
                    match error {
                        std::fs::TryLockError::Error(error) => {
                            log::error!("Failed to acquire database lock - if this is expected, you can try opening again (maybe wait a little)");
                            return Err(crate::Error::io(error));
                        }
                        std::fs::TryLockError::WouldBlock => {
                            if i == RETRIES {
                                return Err(crate::Error::locked());
                            }
                            std::thread::sleep(std::time::Duration::from_millis(100));
                        }
                    }
                }
            }
        }

        unreachable!("the bounded database-lock retry loop must return")
    }
}

fn cleanup_created_lock(path: &Path, primary: crate::Error) -> crate::Error {
    let cleanup = std::fs::remove_file(path).and_then(|()| {
        let parent = path
            .parent()
            .ok_or_else(|| std::io::Error::other("database lock path has no parent directory"))?;
        crate::file::fsync_directory(parent)
    });
    match cleanup {
        Ok(()) => primary,
        Err(cleanup) => crate::Error::cleanup_failed(primary, cleanup),
    }
}

fn bind_newly_created_locked_file(file: File, path: &Path) -> std::io::Result<Option<File>> {
    #[cfg(feature = "test-faults")]
    crate::test_faults::maybe_fail_fresh_creation(
        crate::test_faults::FreshCreationFault::LockIdentityBinding,
    )?;
    bind_locked_file_to_path(file, path)
}

pub(crate) fn bind_locked_file_to_path(file: File, path: &Path) -> std::io::Result<Option<File>> {
    let current = File::open(path)?;
    let locked_identity = fs_id::FileID::new(&file)?;
    let current_identity = fs_id::FileID::new(&current)?;
    Ok((locked_identity == current_identity).then_some(file))
}

#[cfg(test)]
mod tests {
    use super::{bind_locked_file_to_path, LockedFileGuard};
    use std::fs::File;

    #[test]
    fn create_new_rejects_an_existing_lock_file() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("lock");

        File::create(&path)?;

        let error = match LockedFileGuard::create_new(&path) {
            Ok(_) => panic!("fresh lock creation must not adopt an existing file"),
            Err(error) => error,
        };
        assert_eq!(
            error.class(),
            crate::ErrorClass::Io(std::io::ErrorKind::AlreadyExists)
        );

        Ok(())
    }

    #[test]
    fn try_acquire_acquires_lock_on_existing_file() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("lock");

        File::create(&path)?;

        let _guard = LockedFileGuard::try_acquire(&path)?;

        Ok(())
    }

    #[test]
    fn opened_replacement_cannot_be_authorized_after_path_returns_to_original() -> crate::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("lock");
        let original_path = dir.path().join("original");
        let replacement_path = dir.path().join("replacement");

        File::create(&path)?;
        std::fs::rename(&path, &original_path)?;

        let replacement = File::create(&path)?;
        replacement.try_lock().map_err(|error| match error {
            std::fs::TryLockError::Error(error) => crate::Error::io(error),
            std::fs::TryLockError::WouldBlock => crate::Error::locked(),
        })?;
        std::fs::rename(&path, &replacement_path)?;
        std::fs::rename(&original_path, &path)?;

        assert!(bind_locked_file_to_path(replacement, &path)?.is_none());

        Ok(())
    }
}
