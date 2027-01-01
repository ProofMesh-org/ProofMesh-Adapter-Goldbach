use super::{
    validate_endpoint_url, validate_origin, ConfigError, RuntimeConfig, DEFAULT_MAX_LIST_PAGES,
};
use std::env;
use std::path::PathBuf;

impl RuntimeConfig {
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
            v4_static_mirror: parse_bool_env("PROOFMESH_GOLDBACH_V4_STATIC_MIRROR", false),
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
