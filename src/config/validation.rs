use super::{ConfigError, RuntimeConfig};
use reqwest::Url;
use std::net::IpAddr;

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
}
