//! A SQLite dispatch lock dies with the adapter. This second lock follows
//! the actual submit process, including across adapter cancellation or SIGKILL.
use super::{AdapterRuntime, RuntimeError};
use std::{fs::File, io};

#[cfg(unix)]
mod unix {
    use sha2::{Digest, Sha256};
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::unix::{fs::OpenOptionsExt, io::AsRawFd};
    use std::path::{Path, PathBuf};

    fn path(db: &Path, guard: &str) -> io::Result<PathBuf> {
        let db = db.canonicalize()?;
        let digest = Sha256::new()
            .chain_update(db.as_os_str().as_encoded_bytes())
            .chain_update([0])
            .chain_update(guard)
            .finalize();
        // Fixed-size sibling even when the database basename approaches NAME_MAX.
        let id = format!("{digest:x}");
        Ok(db.with_file_name(format!(".pm-send-{}.lock", &id[..40])))
    }

    fn try_lock(file: &File) -> io::Result<bool> {
        // SAFETY: file owns a live descriptor for the duration of flock.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            return Ok(true);
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::WouldBlock {
            Ok(false)
        } else {
            Err(err)
        }
    }

    pub(super) fn start(db: &Path, guard: &str) -> io::Result<File> {
        let path = path(db, guard)?;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        let err = match try_lock(&file) {
            Ok(true) => return Ok(file),
            Ok(false) => io::ErrorKind::WouldBlock.into(),
            Err(err) => err,
        };
        // No worker has received this newly created descriptor yet.
        let _ = std::fs::remove_file(path);
        Err(err)
    }

    // Called only under the dispatch lock. No new sender can start for this
    // guard. Unlink only after acquiring the lock, never on future drop.
    pub(super) fn active(db: &Path, guard: &str) -> io::Result<bool> {
        let path = path(db, guard)?;
        let file = match OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(err),
        };
        if !try_lock(&file)? {
            return Ok(true);
        }
        std::fs::remove_file(path)?;
        Ok(false)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn long_database_names_use_bounded_distinct_attempt_locks() {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("a".repeat(200));
            let other = dir.path().join("b".repeat(200));
            File::create(&db).unwrap();
            File::create(&other).unwrap();
            let lock = path(&db, "first").unwrap();
            assert!(lock.file_name().unwrap().len() < 64);
            assert_eq!(lock.parent().unwrap(), dir.path().canonicalize().unwrap());
            assert_ne!(lock, path(&db, "second").unwrap());
            assert_ne!(lock, path(&other, "first").unwrap());
            let sender = start(&db, "first").unwrap();
            assert!(active(&db, "first").unwrap());
            drop(sender);
            assert!(!active(&db, "first").unwrap());
            assert!(!lock.exists());
        }

        #[test]
        fn preexisting_lock_fails_preparation_without_displacing_sender() {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("test.db");
            File::create(&db).unwrap();
            let sender = start(&db, "attempt").unwrap();
            assert_eq!(
                start(&db, "attempt").unwrap_err().kind(),
                io::ErrorKind::AlreadyExists
            );
            assert!(active(&db, "attempt").unwrap());
            drop(sender);
            assert!(!active(&db, "attempt").unwrap());
        }
    }
}

impl AdapterRuntime {
    pub(super) fn sender_active(&self, key: &str) -> Result<bool, RuntimeError> {
        #[cfg(unix)]
        if let Some(guard) = &self.adapter.submissions[key].dispatch_guard_id {
            return unix::active(&self.config.db_path, guard)
                .map_err(|_| RuntimeError::DispatchLock);
        }
        #[cfg(not(unix))]
        let _ = key;
        Ok(false)
    }

    pub(super) fn prepare_sender(&self, key: &str) -> io::Result<Option<File>> {
        #[cfg(unix)]
        {
            let guard = self.adapter.submissions[key]
                .dispatch_guard_id
                .as_deref()
                .ok_or(io::ErrorKind::InvalidInput)?;
            unix::start(&self.config.db_path, guard).map(Some)
        }
        #[cfg(not(unix))]
        {
            let _ = key;
            Ok(None)
        }
    }
}
