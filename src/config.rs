//! Runtime configuration with strict origin validation and cross-domain
//! credential isolation.
//!
//! `PROOFMESH_TOKEN` is sent ONLY to `PROOFMESH_BASE_URL` and NEVER reused for
//! `GOLDBACH_SITE`. `PROOFMESH_REPORT_SECRET` is used ONLY to sign
//! `POST /api/internal/proofmesh/distributions` requests.

mod environment;
mod validation;

pub(crate) use validation::is_v4_project_path;
pub use validation::{validate_endpoint_url, validate_origin};

use reqwest::Url;
use std::fmt;
use std::path::PathBuf;
use thiserror::Error;

pub const DEFAULT_MAX_LIST_PAGES: usize = 2_000;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("missing required configuration: {0}")]
    Missing(&'static str),
    #[error("invalid configuration for {0}: {1}")]
    Invalid(&'static str, &'static str),
}

#[derive(Clone)]
pub struct RuntimeConfig {
    /// Local SQLite database file path (shared by `Adapter` checkpoint + cutover tables).
    pub db_path: PathBuf,
    /// ProofMesh Host origin (e.g. `https://proofmesh.example`).
    pub proofmesh_base_url: Url,
    /// Bearer token for ProofMesh Host `/api/v4/projects` (NEVER sent to Goldbach site).
    pub proofmesh_token: Option<String>,
    /// Only for the configured project's Host admin roster and settlement endpoints.
    pub settlement_token: Option<String>,
    /// Optional explicit ProofMesh Host endpoint for pushing settled/reversed score-ledger events.
    pub settlement_sink_url: Option<Url>,
    /// External Goldbach main site origin (default `https://www.goldbach.tech`).
    pub goldbach_site: Url,
    /// Optional bearer token strictly for Goldbach site (NEVER falls back to `PROOFMESH_TOKEN`).
    pub goldbach_token: Option<String>,
    /// Optional path to the operator-installed `goldbach` CLI binary (must be absolute).
    pub goldbach_cli: Option<PathBuf>,
    /// Optional directory holding per-gap gateway checkouts for CLI submit/status.
    pub gateway_state_dir: Option<PathBuf>,
    /// HMAC-SHA256 secret for `POST /api/internal/proofmesh/distributions` (`PROOFMESH_REPORT_SECRET`).
    pub report_secret: Option<Vec<u8>>,
    /// Per-member signer UID (`X-PM-Uid`) for distributions reporting.
    pub report_signer_uid: Option<u64>,
    /// ProofMesh project ID to sync gaps into and poll deliveries from.
    pub project_id: String,
    /// Bench ID bound to the project for Lean 4 work creation (e.g. `lean4`).
    pub bench_id: String,
    /// Manifest version bound to the project for Lean 4 work creation (e.g. `0.1.0`).
    pub manifest_version: String,
    /// Work kind registered in the bench manifest (e.g. `theorem`).
    pub work_kind: String,
    /// Desk identifier for `(desk, submission_id)` scoping; must not contain `:`.
    pub desk: String,
    /// Ordered CLI problem slugs. Empty preserves the single-desk configuration.
    pub desks: Vec<String>,
    /// Required Goldbach handle binding in multi-desk v4 mode (`PROOFMESH_GOLDBACH_ACCOUNT`).
    pub goldbach_account: Option<String>,
    /// Maximum paginated list pages fetched per Host list scan before failing loud.
    pub max_list_pages: usize,
    /// Writer ID & monotonic epoch for `Adapter` single-writer fencing.
    pub writer_id: String,
    pub writer_epoch: u64,
    /// Two-tier sync intervals (seconds).
    pub full_sync_interval_secs: f64,
    pub priority_sync_interval_secs: f64,
    /// Explicit rollback to the legacy Lean catalogue -> v4 work mirror.
    pub v4_static_mirror: bool,
    /// Maximum gaps imported per sync tick and minimum points filter.
    pub import_max: usize,
    pub import_min_points: i64,
    /// Daemon tick interval (seconds).
    pub daemon_interval_secs: u64,
    /// Reflux congestion stall threshold (seconds).
    pub congestion_threshold_secs: f64,
    /// Task breaker thresholds.
    pub breaker_false_threshold: i64,
    pub breaker_lease_threshold: i64,
    pub breaker_auto_pause: bool,
}

impl RuntimeConfig {
    pub fn problems(&self) -> Vec<&str> {
        if self.desks.is_empty() {
            vec!["goldbach"]
        } else {
            self.desks.iter().map(String::as_str).collect()
        }
    }
}

impl fmt::Debug for RuntimeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeConfig")
            .field("db_path", &self.db_path)
            .field("proofmesh_base_url", &self.proofmesh_base_url.as_str())
            .field(
                "proofmesh_token",
                &self.proofmesh_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "settlement_token",
                &self.settlement_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "settlement_sink_url",
                &self.settlement_sink_url.as_ref().map(Url::as_str),
            )
            .field("goldbach_site", &self.goldbach_site.as_str())
            .field(
                "goldbach_token",
                &self.goldbach_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "report_secret",
                &self.report_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("report_signer_uid", &self.report_signer_uid)
            .field("project_id", &self.project_id)
            .field("desk", &self.desk)
            .field("desks", &self.desks)
            .field("goldbach_account", &self.goldbach_account)
            .field("max_list_pages", &self.max_list_pages)
            .field("writer_id", &self.writer_id)
            .field("writer_epoch", &self.writer_epoch)
            .finish()
    }
}

#[cfg(test)]
mod tests;
