mod attempt;
mod catalogue;
mod checkout;
mod process;
mod status;
mod submit;

use super::{
    BoxFuture, CatalogueBundle, DispatchTarget, GatewayBridge, GoldbachCliBridge,
    QueryStatusOutcome, SubmitOutcome, TransportError,
};
use checkout::matches_lease;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::time::Duration;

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
