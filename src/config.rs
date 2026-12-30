//! Runtime configuration with strict origin validation and cross-domain
//! credential isolation.
//!
//! `PROOFMESH_TOKEN` is sent ONLY to `PROOFMESH_BASE_URL` and NEVER reused for
//! `GOLDBACH_SITE`. `PROOFMESH_REPORT_SECRET` is used ONLY to sign
//! `POST /api/internal/proofmesh/distributions` requests.

use reqwest::Url;
use std::env;
use std::fmt;
use std::net::IpAddr;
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

/// Validate an HTTP origin: HTTPS required; plaintext HTTP permitted ONLY for
/// literal loopback addresses (`localhost`, `127.0.0.1`, `[::1]`). Rejects
/// userinfo, query strings, fragments, non-root paths, and hostname spoofing
/// such as `http://127.evil.example`.
pub fn validate_origin(raw: &str) -> Option<Url> {
    let url = Url::parse(raw.trim()).ok()?;
    let loopback = match url.host_str() {
        Some("localhost") => true,
        Some(host) => host
            .trim_matches(|c| c == '[' || c == ']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    };
    let allowed_scheme = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    if !allowed_scheme
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return None;
    }
    Some(url)
}

/// Validate a full endpoint URL (allows a non-root path, e.g. for an explicit
/// settlement sink endpoint), still enforcing HTTPS or literal loopback and
/// forbidding userinfo/query/fragment.
pub fn validate_endpoint_url(raw: &str) -> Option<Url> {
    let url = Url::parse(raw.trim()).ok()?;
    let loopback = match url.host_str() {
        Some("localhost") => true,
        Some(host) => host
            .trim_matches(|c| c == '[' || c == ']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    };
    let allowed_scheme = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    if !allowed_scheme
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    Some(url)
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

pub(crate) fn is_v4_project_path(url: &Url) -> bool {
    url.path_segments()
        .is_some_and(|parts| parts.take(3).eq(["api", "v4", "projects"]))
}

impl RuntimeConfig {
    pub(crate) fn host_origin(&self) -> String {
        self.proofmesh_base_url.origin().ascii_serialization()
    }

    pub(crate) fn validate_settlement_target(&self) -> Result<(), ConfigError> {
        if let Some(token) = &self.settlement_token {
            if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(ConfigError::Invalid(
                    "PROOFMESH_SETTLEMENT_TOKEN",
                    "expected a nonempty bearer token",
                ));
            }
            if self.settlement_sink_url.is_none() {
                return Err(ConfigError::Missing("PROOFMESH_SETTLEMENT_SINK_URL"));
            }
        }
        let Some(url) = &self.settlement_sink_url else {
            return Ok(());
        };
        if url.origin() != self.proofmesh_base_url.origin() {
            return Err(ConfigError::Invalid(
                "PROOFMESH_SETTLEMENT_SINK_URL",
                "must share origin with PROOFMESH_BASE_URL to prevent token leakage",
            ));
        }
        if self.settlement_token.is_some() || is_v4_project_path(url) {
            let id = self.project_id.as_str();
            if validate_origin(self.proofmesh_base_url.as_str()).is_none()
                || validate_endpoint_url(url.as_str()).is_none()
                || !(1..=128).contains(&id.len())
                || !id.as_bytes()[0].is_ascii_alphanumeric()
                || id.contains("..")
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_:.".contains(&b))
                || !url
                    .path_segments()
                    .is_some_and(|parts| parts.eq(["api", "v4", "projects", id, "settlements"]))
            {
                return Err(ConfigError::Invalid(
                    "PROOFMESH_SETTLEMENT_SINK_URL",
                    "expected the current project's v4 settlements endpoint",
                ));
            }
        }
        Ok(())
    }

    pub fn problems(&self) -> Vec<&str> {
        if self.desks.is_empty() {
            vec!["goldbach"]
        } else {
            self.desks.iter().map(String::as_str).collect()
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.project_id.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "PROOFMESH_PROJECT_ID",
                "must be non-empty",
            ));
        }
        if self.desk.trim().is_empty() || self.desk.contains(':') {
            return Err(ConfigError::Invalid(
                "PROOFMESH_GOLDBACH_DESK",
                "must be non-empty and must not contain ':'",
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for slug in self.problems() {
            if slug.is_empty()
                || slug.len() > 80
                || !seen.insert(slug)
                || !slug.split('-').all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
            {
                return Err(ConfigError::Invalid(
                    "PROOFMESH_GOLDBACH_DESKS",
                    "expected distinct lowercase problem slugs",
                ));
            }
        }
        let account = self.goldbach_account.as_deref();
        if account.is_some_and(|v| v.trim().is_empty()) {
            return Err(ConfigError::Invalid(
                "PROOFMESH_GOLDBACH_ACCOUNT",
                "must not be blank when set",
            ));
        }
        if self.problems() != ["goldbach"] && account.is_none_or(|v| v.trim().is_empty()) {
            return Err(ConfigError::Invalid(
                "PROOFMESH_GOLDBACH_ACCOUNT",
                "required in multi-desk mode to bind lease handles",
            ));
        }
        if self.max_list_pages == 0 {
            return Err(ConfigError::Invalid(
                "PROOFMESH_ADAPTER_MAX_LIST_PAGES",
                "must be >= 1",
            ));
        }
        if self.writer_id.trim().is_empty() || self.writer_epoch == 0 {
            return Err(ConfigError::Invalid(
                "PROOFMESH_WRITER_EPOCH",
                "writer_id must be non-empty and writer_epoch >= 1",
            ));
        }
        self.validate_settlement_target()?;
        if let Some(cli) = &self.goldbach_cli {
            if !cli.is_absolute() {
                return Err(ConfigError::Invalid(
                    "PROOFMESH_RUST_GOLDBACH_CLI",
                    "must be an absolute path",
                ));
            }
        }
        if let Some(dir) = &self.gateway_state_dir {
            if !dir.is_absolute() {
                return Err(ConfigError::Invalid(
                    "PROOFMESH_RUST_GOLDBACH_STATE_DIR",
                    "must be an absolute path",
                ));
            }
        }
        if self.report_secret.as_ref().is_some_and(|s| s.is_empty()) {
            return Err(ConfigError::Invalid(
                "PROOFMESH_REPORT_SECRET",
                "must not be empty when set",
            ));
        }
        if !self.full_sync_interval_secs.is_finite()
            || self.full_sync_interval_secs <= 0.
            || !self.priority_sync_interval_secs.is_finite()
            || self.priority_sync_interval_secs <= 0.
        {
            return Err(ConfigError::Invalid(
                "PROOFMESH_RUST_GOLDBACH_SYNC_INTERVAL_SECS",
                "must be positive and finite",
            ));
        }
        Ok(())
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        if env::var_os("PROOFMESH_GOLDBACH_TASK_GATEWAY").is_some_and(|v| !v.is_empty()) {
            return Err(ConfigError::Invalid(
                "PROOFMESH_GOLDBACH_TASK_GATEWAY",
                "retired: remove this variable and use the v4 delivery mode",
            ));
        }
        let proofmesh_raw = env::var("PROOFMESH_BASE_URL")
            .map_err(|_| ConfigError::Missing("PROOFMESH_BASE_URL"))?;
        let proofmesh_base_url = validate_origin(&proofmesh_raw).ok_or(ConfigError::Invalid(
            "PROOFMESH_BASE_URL",
            "must be https origin or literal loopback http origin without path/credentials",
        ))?;

        let goldbach_raw =
            env::var("GOLDBACH_SITE").unwrap_or_else(|_| "https://www.goldbach.tech".into());
        let goldbach_site = validate_origin(&goldbach_raw).ok_or(ConfigError::Invalid(
            "GOLDBACH_SITE",
            "must be https origin or literal loopback http origin without path/credentials",
        ))?;

        let settlement_sink_url = match env::var("PROOFMESH_SETTLEMENT_SINK_URL") {
            Ok(raw) if !raw.trim().is_empty() => {
                Some(validate_endpoint_url(&raw).ok_or(ConfigError::Invalid(
                    "PROOFMESH_SETTLEMENT_SINK_URL",
                    "must be https or literal loopback http URL without credentials",
                ))?)
            }
            _ => None,
        };

        let db_path = PathBuf::from(
            env::var("PROOFMESH_ADAPTER_DB_PATH")
                .unwrap_or_else(|_| "./goldbach-adapter.sqlite3".into()),
        );
        let goldbach_cli = env::var("PROOFMESH_RUST_GOLDBACH_CLI")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from);
        let gateway_state_dir = env::var("PROOFMESH_RUST_GOLDBACH_STATE_DIR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from);

        // STRICT isolation: GOLDBACH_TOKEN never falls back to PROOFMESH_TOKEN.
        let proofmesh_token = non_empty_env("PROOFMESH_TOKEN");
        // Only an absent setting opts into the legacy single-token mode.
        let settlement_token = match env::var("PROOFMESH_SETTLEMENT_TOKEN") {
            Ok(value) => Some(value),
            Err(env::VarError::NotPresent) => None,
            Err(env::VarError::NotUnicode(_)) => {
                return Err(ConfigError::Invalid(
                    "PROOFMESH_SETTLEMENT_TOKEN",
                    "must be UTF-8",
                ));
            }
        };
        let goldbach_token = non_empty_env("GOLDBACH_TOKEN");
        let report_secret = non_empty_env("PROOFMESH_REPORT_SECRET").map(String::into_bytes);
        let report_signer_uid = env::var("PROOFMESH_REPORT_SIGNER_UID")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok());
        let goldbach_account = match env::var("PROOFMESH_GOLDBACH_ACCOUNT") {
            Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(ConfigError::Invalid(
                        "PROOFMESH_GOLDBACH_ACCOUNT",
                        "must not be blank when set",
                    ));
                }
                Some(trimmed.to_string())
            }
            Err(_) => None,
        };
        let max_list_pages = match env::var("PROOFMESH_ADAPTER_MAX_LIST_PAGES") {
            Ok(raw) if !raw.trim().is_empty() => raw.trim().parse::<usize>().map_err(|_| {
                ConfigError::Invalid("PROOFMESH_ADAPTER_MAX_LIST_PAGES", "must be >= 1")
            })?,
            _ => DEFAULT_MAX_LIST_PAGES,
        };

        let config = Self {
            db_path,
            proofmesh_base_url,
            proofmesh_token,
            settlement_token,
            settlement_sink_url,
            goldbach_site,
            goldbach_token,
            goldbach_cli,
            gateway_state_dir,
            report_secret,
            report_signer_uid,
            project_id: non_empty_env("PROOFMESH_PROJECT_ID").unwrap_or_else(|| "goldbach".into()),
            bench_id: non_empty_env("PROOFMESH_BENCH_ID").unwrap_or_else(|| "lean4".into()),
            manifest_version: non_empty_env("PROOFMESH_MANIFEST_VERSION")
                .unwrap_or_else(|| "0.1.0".into()),
            work_kind: non_empty_env("PROOFMESH_WORK_KIND").unwrap_or_else(|| "theorem".into()),
            desks: non_empty_env("PROOFMESH_GOLDBACH_DESKS")
                .map(|list| list.split(',').map(|s| s.trim().to_string()).collect())
                .unwrap_or_default(),
            goldbach_account,
            max_list_pages,
            desk: non_empty_env("PROOFMESH_GOLDBACH_DESK").unwrap_or_else(|| "goldbach".into()),
            writer_id: non_empty_env("PROOFMESH_WRITER_ID")
                .unwrap_or_else(|| "goldbach-adapter".into()),
            writer_epoch: parse_u64_env("PROOFMESH_WRITER_EPOCH", 1),
            full_sync_interval_secs: parse_u64_env(
                "PROOFMESH_RUST_GOLDBACH_SYNC_INTERVAL_SECS",
                300,
            ) as f64,
            priority_sync_interval_secs: parse_u64_env(
                "PROOFMESH_RUST_GOLDBACH_PRIORITY_INTERVAL_SECS",
                15,
            ) as f64,
            import_max: parse_u64_env("PROOFMESH_RUST_GOLDBACH_IMPORT_MAX", 25) as usize,
            import_min_points: parse_i64_env("PROOFMESH_RUST_GOLDBACH_IMPORT_MIN_POINTS", 0),
            daemon_interval_secs: parse_u64_env("PROOFMESH_ADAPTER_DAEMON_INTERVAL_SECS", 15)
                .max(1),
            congestion_threshold_secs: parse_u64_env("PROOFMESH_REFLUX_THRESHOLD_SECS", 7200)
                as f64,
            breaker_false_threshold: parse_i64_env("PROOFMESH_BREAKER_FALSE_THRESHOLD", 10),
            breaker_lease_threshold: parse_i64_env("PROOFMESH_BREAKER_LEASE_THRESHOLD", 5),
            breaker_auto_pause: parse_bool_env("PROOFMESH_BREAKER_AUTO_PAUSE", false),
        };
        config.validate()?;
        Ok(config)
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

fn non_empty_env(key: &str) -> Option<String> {
    env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn parse_u64_env(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn parse_i64_env(key: &str, default: i64) -> i64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn parse_bool_env(key: &str, default: bool) -> bool {
    env::var(key)
        .ok()
        .and_then(|v| match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" => Some(true),
            "0" | "false" | "no" => Some(false),
            _ => None,
        })
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_validation_blocks_ssrf_spoofing_credentials_and_plaintext() {
        assert!(validate_origin("https://www.goldbach.tech").is_some());
        assert!(validate_origin("http://127.0.0.1:8080").is_some());
        assert!(validate_origin("http://[::1]:8080").is_some());
        assert!(validate_origin("http://localhost:8080").is_some());

        assert!(validate_origin("http://127.evil.example").is_none());
        assert!(validate_origin("http://goldbach.tech").is_none());
        assert!(validate_origin("https://user:pass@goldbach.tech").is_none());
        assert!(validate_origin("https://goldbach.tech/api").is_none());
        assert!(validate_origin("https://goldbach.tech?a=1").is_none());
        assert!(validate_origin("https://goldbach.tech#frag").is_none());
    }

    #[test]
    fn debug_redacts_all_credentials() {
        let cfg = RuntimeConfig {
            db_path: PathBuf::from("/tmp/test.sqlite3"),
            proofmesh_base_url: Url::parse("https://pm.example").unwrap(),
            proofmesh_token: Some("pmt_super_secret_host_token".into()),
            settlement_token: Some("test-settlement-only".into()),
            settlement_sink_url: None,
            goldbach_site: Url::parse("https://www.goldbach.tech").unwrap(),
            goldbach_token: Some("gb_super_secret_site_token".into()),
            goldbach_cli: None,
            gateway_state_dir: None,
            report_secret: Some(b"hmac_super_secret".to_vec()),
            report_signer_uid: Some(42),
            project_id: "goldbach".into(),
            bench_id: "lean4".into(),
            manifest_version: "0.1.0".into(),
            work_kind: "theorem".into(),
            desk: "goldbach".into(),
            desks: vec![],
            goldbach_account: None,
            max_list_pages: DEFAULT_MAX_LIST_PAGES,
            writer_id: "w1".into(),
            writer_epoch: 1,
            full_sync_interval_secs: 300.,
            priority_sync_interval_secs: 15.,
            import_max: 25,
            import_min_points: 0,
            daemon_interval_secs: 15,
            congestion_threshold_secs: 7200.,
            breaker_false_threshold: 10,
            breaker_lease_threshold: 5,
            breaker_auto_pause: false,
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("pmt_super_secret_host_token"));
        assert!(!rendered.contains("test-settlement-only"));
        assert!(!rendered.contains("gb_super_secret_site_token"));
        assert!(!rendered.contains("hmac_super_secret"));
        assert!(rendered.contains("[redacted]"));
    }

    #[test]
    fn settlement_sink_rejects_cross_origin_url() {
        let mut cfg = RuntimeConfig {
            db_path: PathBuf::from("/tmp/test.sqlite3"),
            proofmesh_base_url: Url::parse("https://pm.example").unwrap(),
            proofmesh_token: Some("pmt_secret".into()),
            settlement_token: None,
            settlement_sink_url: Some(
                Url::parse("https://evil.example/api/v4/projects/goldbach/settlements").unwrap(),
            ),
            goldbach_site: Url::parse("https://www.goldbach.tech").unwrap(),
            goldbach_token: None,
            goldbach_cli: None,
            gateway_state_dir: None,
            report_secret: None,
            report_signer_uid: None,
            project_id: "goldbach".into(),
            bench_id: "lean4".into(),
            manifest_version: "0.1.0".into(),
            work_kind: "theorem".into(),
            desk: "goldbach".into(),
            desks: vec![],
            goldbach_account: None,
            max_list_pages: DEFAULT_MAX_LIST_PAGES,
            writer_id: "w1".into(),
            writer_epoch: 1,
            full_sync_interval_secs: 300.,
            priority_sync_interval_secs: 15.,
            import_max: 25,
            import_min_points: 0,
            daemon_interval_secs: 15,
            congestion_threshold_secs: 7200.,
            breaker_false_threshold: 10,
            breaker_lease_threshold: 5,
            breaker_auto_pause: false,
        };
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::Invalid(
                "PROOFMESH_SETTLEMENT_SINK_URL",
                "must share origin with PROOFMESH_BASE_URL to prevent token leakage",
            ))
        );
        cfg.settlement_sink_url =
            Some(Url::parse("https://pm.example/api/v4/projects/goldbach/settlements").unwrap());
        assert!(cfg.validate().is_ok());
        cfg.settlement_token = Some("settle-only".into());
        assert!(cfg.validate().is_ok());
        for bad in [
            "https://other.example/api/v4/projects/goldbach/settlements",
            "https://pm.example/api/v4/projects/elsewhere/settlements",
            "https://pm.example/api/v4/projects/goldbach/work",
            "https://pm.example/api/v4/projects/goldbach/settlements?extra=1",
            "https://pm.example/api/v4/projects/goldbach/settlements#fragment",
            "https://user@pm.example/api/v4/projects/goldbach/settlements",
            "https://pm.example/custom-sink",
        ] {
            let mut invalid = cfg.clone();
            invalid.settlement_sink_url = Some(Url::parse(bad).unwrap());
            assert!(invalid.validate().is_err(), "{bad}");
        }
        for bad in ["", " ", "contains a space", "a\nb"] {
            let mut invalid = cfg.clone();
            invalid.settlement_token = Some(bad.into());
            assert!(invalid.validate().is_err());
        }
        cfg.settlement_sink_url = None;
        assert!(cfg.validate().is_err());
        cfg.settlement_token = None;
        cfg.settlement_sink_url = Some(Url::parse("https://pm.example/custom-sink").unwrap());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validates_multi_desk_account_and_max_list_pages() {
        let mut cfg = RuntimeConfig {
            db_path: PathBuf::from("/tmp/test.sqlite3"),
            proofmesh_base_url: Url::parse("https://pm.example").unwrap(),
            proofmesh_token: Some("pmt_secret".into()),
            settlement_token: None,
            settlement_sink_url: None,
            goldbach_site: Url::parse("https://www.goldbach.tech").unwrap(),
            goldbach_token: None,
            goldbach_cli: None,
            gateway_state_dir: None,
            report_secret: None,
            report_signer_uid: None,
            project_id: "goldbach".into(),
            bench_id: "lean4".into(),
            manifest_version: "0.1.0".into(),
            work_kind: "theorem".into(),
            desk: "goldbach".into(),
            desks: vec!["goldbach".into(), "erdos".into()],
            goldbach_account: None,
            max_list_pages: DEFAULT_MAX_LIST_PAGES,
            writer_id: "w1".into(),
            writer_epoch: 1,
            full_sync_interval_secs: 300.,
            priority_sync_interval_secs: 15.,
            import_max: 25,
            import_min_points: 0,
            daemon_interval_secs: 15,
            congestion_threshold_secs: 7200.,
            breaker_false_threshold: 10,
            breaker_lease_threshold: 5,
            breaker_auto_pause: false,
        };
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::Invalid(
                "PROOFMESH_GOLDBACH_ACCOUNT",
                "required in multi-desk mode to bind lease handles",
            ))
        );
        cfg.goldbach_account = Some("   ".into());
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::Invalid(
                "PROOFMESH_GOLDBACH_ACCOUNT",
                "must not be blank when set",
            ))
        );
        cfg.goldbach_account = Some("team".into());
        assert!(cfg.validate().is_ok());

        cfg.max_list_pages = 0;
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::Invalid(
                "PROOFMESH_ADAPTER_MAX_LIST_PAGES",
                "must be >= 1",
            ))
        );
    }
}
