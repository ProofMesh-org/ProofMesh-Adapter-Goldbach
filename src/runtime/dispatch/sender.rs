//! A SQLite dispatch lock dies with the adapter. This second lock follows
//! the actual submit process, including across adapter cancellation or SIGKILL.
use super::{AdapterRuntime, RuntimeError};
use crate::http_client::{DispatchTarget, GatewayBridge, SubmitOutcome};

#[cfg(unix)]
mod unix {
    use sha2::{Digest, Sha256};
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::unix::{fs::OpenOptionsExt, io::AsRawFd};
    use std::path::{Path, PathBuf};

    fn path(db: &Path, guard: &str) -> io::Result<PathBuf> {
        let mut name = db.canonicalize()?.into_os_string();
        name.push(format!(".submit-{:x}", Sha256::digest(guard)));
        Ok(name.into())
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
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path(db, guard)?)?;
        if !try_lock(&file)? {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(file)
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

    pub(super) async fn submit_guarded(
        &self,
        bridge: &dyn GatewayBridge,
        target: &DispatchTarget,
    ) -> Result<SubmitOutcome, RuntimeError> {
        #[cfg(unix)]
        {
            let key = &target.submission_key;
            let guard = self.adapter.submissions[key]
                .dispatch_guard_id
                .as_deref()
                .ok_or(RuntimeError::DispatchLock)?;
            let file =
                unix::start(&self.config.db_path, guard).map_err(|_| RuntimeError::DispatchLock)?;
            let outcome = bridge.submit_with_lock(target, Some(file)).await;
            if self.sender_active(key)? {
                return Ok(SubmitOutcome::OutcomeUnknown);
            }
            Ok(outcome)
        }
        #[cfg(not(unix))]
        Ok(bridge.submit(target).await)
    }
}
