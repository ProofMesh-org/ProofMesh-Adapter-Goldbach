mod attempt;
mod checkout;
mod status;
mod submit;

use super::{
    parse_cli_rate_limit_hint, BoxFuture, CatalogueBundle, DispatchTarget, GatewayBridge,
    GoldbachCliBridge, QueryStatusOutcome, SubmitOutcome, TransportError,
    MAX_CATALOGUE_OUTPUT_BYTES,
};
use checkout::matches_lease;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::{Path, PathBuf};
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

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn optional_str<'a>(v: &'a Value, key: &str) -> Result<Option<&'a str>, ()> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        _ => Err(()),
    }
}

fn optional_u64(v: &Value, key: &str) -> Result<Option<u64>, ()> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n.as_u64().map(Some).ok_or(()),
        _ => Err(()),
    }
}

fn optional_bool(v: &Value, key: &str) -> Result<Option<bool>, ()> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        _ => Err(()),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct DispatchAttempt {
    submission_key: String,
    task_id: String,
    merge_version: u64,
    source_sha256: String,
    head: String,
    #[serde(default)]
    handle: Option<String>,
    #[serde(default)]
    previous_id: Option<String>,
    #[serde(default)]
    registration_id: Option<String>,
}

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
    pub fn new(cli: PathBuf, state_dir: PathBuf, site: Url) -> Result<Self, TransportError> {
        if !cli.is_absolute() || !state_dir.is_absolute() {
            return Err(TransportError::Command("invalid cli or state_dir path"));
        }
        let cli_canon = cli
            .canonicalize()
            .map_err(|_| TransportError::Command("invalid cli path"))?;
        let state_canon = state_dir
            .canonicalize()
            .map_err(|_| TransportError::Command("invalid state_dir path"))?;
        if !cli_canon.is_file() || !state_canon.is_dir() || cli_canon.starts_with(&state_canon) {
            return Err(TransportError::Command("invalid cli or state_dir path"));
        }
        Ok(Self {
            cli: cli_canon,
            state_dir: state_canon,
            site,
            submit_timeout: Duration::from_secs(300),
            status_timeout: Duration::from_secs(30),
            catalogue_timeout: Duration::from_secs(120),
            strict_desk: false,
        })
    }

    /// Require `catalogue-status` output to explicitly echo `"desk": "<problem>"`
    /// even when querying `"goldbach"` (always enabled in multi-desk deployments).
    pub fn with_strict_desk(mut self, strict: bool) -> Self {
        self.strict_desk = strict;
        self
    }

    /// Override per-command timeouts (useful for bounded tests).
    pub fn with_timeouts(
        mut self,
        catalogue_timeout: Duration,
        submit_timeout: Duration,
        status_timeout: Duration,
    ) -> Self {
        self.catalogue_timeout = catalogue_timeout.max(Duration::from_millis(50));
        self.submit_timeout = submit_timeout.max(Duration::from_millis(50));
        self.status_timeout = status_timeout.max(Duration::from_millis(50));
        self
    }

    /// Resolve a per-gap checkout directory strictly inside canonical `state_dir`.
    fn resolve_checkout_dir(&self, task_id: &str) -> Result<PathBuf, &'static str> {
        if task_id.len() > 200 || !crate::is_goldbach_gap_id(task_id) {
            return Err("invalid_checkout");
        }
        let candidate = self.state_dir.join(task_id);
        let meta = candidate.symlink_metadata().map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => "checkout_unmounted",
            _ => "invalid_checkout",
        })?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err("invalid_checkout");
        }
        let canon = candidate.canonicalize().map_err(|_| "invalid_checkout")?;
        if canon.parent() != Some(self.state_dir.as_path()) || !canon.is_dir() {
            return Err("invalid_checkout");
        }
        Ok(canon)
    }

    fn run_cli_blocking(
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

    fn read_catalogue_blocking(&self, problem: &str) -> Result<CatalogueBundle, TransportError> {
        if problem.is_empty()
            || !problem
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(TransportError::Command("invalid problem identifier"));
        }
        let work_dir = self
            .cli
            .parent()
            .ok_or(TransportError::Command("cli has no parent dir"))?;
        let bytes = self.run_cli_blocking(
            work_dir,
            &["catalogue-status", "--problem", problem],
            self.catalogue_timeout,
            MAX_CATALOGUE_OUTPUT_BYTES,
            None,
        )?;
        let manifest: Value = serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)?;
        if !crate::gateway_catalogue::manifest_matches_desk(&manifest, problem, self.strict_desk) {
            return Err(TransportError::Decode);
        }
        let active = manifest["gaps"]
            .as_array()
            .cloned()
            .ok_or(TransportError::Decode)?;
        Ok((manifest.clone(), manifest, active))
    }
}

impl GatewayBridge for GoldbachCliBridge {
    fn checkout_ready(&self, task_id: &str) -> bool {
        self.resolve_checkout_dir(task_id).is_ok()
    }

    fn check_checkout(&self, target: &DispatchTarget) -> Result<(), &'static str> {
        let dir = self.resolve_checkout_dir(&target.task_id)?;
        if !matches_lease(&dir, target) {
            return Err("lease_mismatch");
        }
        Ok(())
    }

    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        let this = self.clone();
        let problem = problem.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || this.read_catalogue_blocking(&problem))
                .await
                .map_err(|_| TransportError::Command("blocking task panicked"))?
        })
    }

    fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        self.submit_with_lock(target, None)
    }

    fn submit_with_lock<'a>(
        &'a self,
        target: &'a DispatchTarget,
        lock: Option<std::fs::File>,
    ) -> BoxFuture<'a, SubmitOutcome> {
        let this = self.clone();
        let target = target.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || this.submit_blocking(&target, lock.as_ref()))
                .await
                .unwrap_or(SubmitOutcome::OutcomeUnknown)
        })
    }

    fn query_status<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome> {
        let this = self.clone();
        let target = target.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || this.query_status_blocking(&target))
                .await
                .unwrap_or(QueryStatusOutcome::Unavailable)
        })
    }
}
