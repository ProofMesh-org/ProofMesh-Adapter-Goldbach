use crate::http_client::{parse_cli_rate_limit_hint, GoldbachCliBridge, TransportError};
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const SAFE_CLI_ENV_KEYS: [&str; 10] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
];

#[cfg(unix)]
fn kill_process_group(pid: u32) {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    const SIGKILL: i32 = 9;
    if let Ok(raw) = i32::try_from(pid) {
        if raw > 0 {
            // SAFETY: `process_group(0)` created a dedicated process group led by `raw`
            // and `child.wait()` has not yet reaped it, so the PGID cannot be recycled.
            unsafe {
                let _ = kill(-raw, SIGKILL);
            }
        }
    }
}

impl GoldbachCliBridge {
    pub(super) fn run_cli_blocking(
        &self,
        dir: &Path,
        args: &[&str],
        timeout: Duration,
        stdout_limit: u64,
        _submit_lock: Option<&std::fs::File>,
    ) -> Result<Vec<u8>, TransportError> {
        let mut cmd = Command::new(&self.cli);
        cmd.current_dir(dir)
            .env_clear()
            .env("GOLDBACH_SITE", self.site.as_str().trim_end_matches('/'))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .args(args);
        for key in SAFE_CLI_ENV_KEYS {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
            if let Some(file) = _submit_lock {
                use std::os::fd::AsRawFd;
                let fd = file.as_raw_fd();
                // SAFETY: file lives through spawn. Only async-signal-safe
                // fcntl runs after fork. Clear CLOEXEC in this child only.
                unsafe {
                    cmd.pre_exec(move || {
                        if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                            return Err(std::io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
            }
        }
        let mut child = cmd.spawn().map_err(|_| TransportError::CommandNotStarted)?;
        #[cfg(unix)]
        let pid = child.id();
        let stdout_pipe = child
            .stdout
            .take()
            .ok_or(TransportError::Command("missing stdout pipe"))?;
        let stderr_pipe = child
            .stderr
            .take()
            .ok_or(TransportError::Command("missing stderr pipe"))?;
        let out_handle = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout_pipe.take(stdout_limit + 1).read_to_end(&mut buf);
            buf
        });
        let err_handle = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stderr_pipe.take(64 * 1024).read_to_end(&mut buf);
            buf
        });
        let deadline = Instant::now() + timeout;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(None) => {
                    #[cfg(unix)]
                    kill_process_group(pid);
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = out_handle.join();
                    let _ = err_handle.join();
                    return Err(TransportError::Command("timed out"));
                }
                Err(_) => {
                    #[cfg(unix)]
                    kill_process_group(pid);
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = out_handle.join();
                    let _ = err_handle.join();
                    return Err(TransportError::Command("wait failed"));
                }
            }
        };
        // Stop any stray helper process still holding stdout/stderr open after leader exited.
        #[cfg(unix)]
        kill_process_group(pid);
        let stdout = out_handle
            .join()
            .map_err(|_| TransportError::Command("stdout reader panicked"))?;
        let stderr = err_handle
            .join()
            .map_err(|_| TransportError::Command("stderr reader panicked"))?;
        if stdout.len() as u64 > stdout_limit {
            return Err(TransportError::ResponseTooLarge {
                limit: stdout_limit,
            });
        }
        if !status.success() {
            if let Some(retry_after_secs) = parse_cli_rate_limit_hint(&stderr) {
                return Err(TransportError::RateLimited { retry_after_secs });
            }
            return Err(TransportError::Command("non-zero exit"));
        }
        Ok(stdout)
    }
}
