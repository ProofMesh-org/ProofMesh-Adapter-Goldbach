//! HTTP clients and gateway transport bound strictly to real upstream contracts.
//!
//! Security & durability invariants:
//! - Redirects are disabled (`reqwest::redirect::Policy::none()`).
//! - Automatic HTTP retries are disabled (`reqwest::retry::never()`); no `POST`
//!   is ever blindly retried by the transport layer.
//! - Every response is streamed with a hard byte cap BEFORE JSON parsing.
//! - Error values never echo raw response bodies or credentials.
//! - `ProofMeshHostClient` calls project and authorized task gateway routes (plus an
//!   explicitly configured settlement sink URL when provided).
//! - `GoldbachSiteClient` calls ONLY real upstream endpoints:
//!   `GET /api/task?lemma=<id>` and signed `POST /api/internal/proofmesh/distributions`.

use crate::cutover_store::ScoreLedgerEvent;
use crate::goldbach_report::{
    parse_report_response, sign_headers, ReportOutcome, Roster, DISTRIBUTIONS_PATH,
};
use reqwest::{Client, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::future::Future;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type CatalogueBundle = (Value, Value, Vec<Value>);

pub const MAX_API_RESPONSE_BYTES: u64 = 1024 * 1024;
pub const MAX_CATALOGUE_OUTPUT_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_REPORT_RESPONSE_BYTES: u64 = 64 * 1024;
pub const MAX_REPORT_REQUEST_BYTES: usize = 64 * 1024;
const MAX_RETRY_AFTER_SECS: f64 = 3600.0;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("http client build failed")]
    ClientInit,
    #[error("invalid endpoint URL")]
    InvalidUrl,
    #[error("network transport failure")]
    Network,
    #[error("rate limited (retry_after_secs={retry_after_secs:?})")]
    RateLimited { retry_after_secs: f64 },
    #[error("http status {status}")]
    HttpStatus {
        status: u16,
        retry_after_ms: Option<u64>,
    },
    #[error("response exceeded byte limit ({limit} bytes)")]
    ResponseTooLarge { limit: u64 },
    #[error("request body exceeded byte limit ({limit} bytes)")]
    RequestTooLarge { limit: usize },
    #[error("malformed response payload")]
    Decode,
    #[error("gateway command failed: {0}")]
    Command(&'static str),
}

fn build_client() -> Result<Client, TransportError> {
    Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| TransportError::ClientInit)
}

/// Stream response bytes with a hard ceiling before buffering into RAM.
async fn read_body_capped(
    mut response: reqwest::Response,
    limit: u64,
) -> Result<Vec<u8>, TransportError> {
    if response.content_length().is_some_and(|len| len > limit) {
        return Err(TransportError::ResponseTooLarge { limit });
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| TransportError::Network)?
    {
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err(TransportError::ResponseTooLarge { limit });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

fn parse_delay_seconds(raw: &str) -> Option<f64> {
    match raw.parse::<u64>() {
        Ok(seconds) => Some((seconds.max(1) as f64).min(MAX_RETRY_AFTER_SECS)),
        // A decimal delay can exceed u64. Check the entire token for trailing junk.
        Err(_) if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) => {
            Some(MAX_RETRY_AFTER_SECS)
        }
        Err(_) => None,
    }
}

/// Parse `Retry-After` (delta seconds or HTTP-date) clamped to `[1, 3600]` secs.
pub fn parse_retry_after_secs(raw: &str, now_secs: f64) -> f64 {
    let raw = raw.trim();
    if let Some(seconds) = parse_delay_seconds(raw) {
        return seconds;
    }
    httpdate::parse_http_date(raw)
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs_f64() - now_secs).clamp(1.0, MAX_RETRY_AFTER_SECS))
        .unwrap_or(60.0)
}

fn header_retry_after_secs(response: &reqwest::Response, now_secs: f64) -> Option<f64> {
    let raw = response.headers().get("retry-after")?.to_str().ok()?;
    Some(parse_retry_after_secs(raw, now_secs))
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default()
}

/// Exact request body for `POST /api/v4/projects/{project}/work` (`pm_domain::projects::NewWork`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NewWorkRequest {
    pub work_id: String,
    pub bench_id: String,
    pub manifest_version: String,
    pub kind: String,
    pub title: String,
    pub spec: Value,
    pub source: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DispatchGuardRequest {
    pub guard_id: String,
    pub delivery_id: String,
    pub work_version: u64,
    pub lease_epoch: u64,
    pub manifest_version: String,
    pub bench_id: String,
    pub kind: String,
    pub content_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_level: Option<String>,
}

/// Public HTTP client for ProofMesh Host `/api/v4/projects`.
#[derive(Clone)]
pub struct ProofMeshHostClient {
    base_url: Url,
    token: Option<String>,
    client: Client,
}

impl ProofMeshHostClient {
    pub fn identity_digest(&self) -> String {
        let origin = self.base_url.origin().ascii_serialization();
        let prefix = self.base_url.path().trim_end_matches('/');
        format!(
            "{:x}",
            Sha256::digest(format!("{origin}{prefix}").as_bytes())
        )
    }
    pub fn new(base_url: Url, token: Option<String>) -> Result<Self, TransportError> {
        Ok(Self {
            base_url,
            token,
            client: build_client()?,
        })
    }

    fn endpoint(&self, path: &str) -> Result<Url, TransportError> {
        self.base_url
            .join(path)
            .map_err(|_| TransportError::InvalidUrl)
    }

    async fn send_json(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
    ) -> Result<Value, TransportError> {
        // The Planner detail includes the entire 2 MiB Lean module as escaped JSON.
        let limit = if url.path().starts_with("/api/admin/goldbach/") {
            5 * 1024 * 1024
        } else {
            MAX_API_RESPONSE_BYTES
        };
        let mut req = self.client.request(method, url);
        if let Some(tok) = &self.token {
            req = req.bearer_auth(tok);
        }
        if let Some(payload) = body {
            req = req.header("Content-Type", "application/json").json(payload);
        }
        let response = req.send().await.map_err(|_| TransportError::Network)?;
        let status = response.status();
        let now = now_secs();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let secs = header_retry_after_secs(&response, now).unwrap_or(60.0);
            return Err(TransportError::RateLimited {
                retry_after_secs: secs,
            });
        }
        if !status.is_success() {
            let retry_after_ms =
                header_retry_after_secs(&response, now).map(|s| (s * 1000.0).round() as u64);
            return Err(TransportError::HttpStatus {
                status: status.as_u16(),
                retry_after_ms,
            });
        }
        let bytes = read_body_capped(response, limit).await?;
        serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)
    }

    pub async fn task_gateway(&self, gap: Option<&str>) -> Result<Value, TransportError> {
        let path = match gap {
            None => "/api/admin/goldbach".to_string(),
            Some(id) if crate::is_goldbach_gap_id(id) => format!("/api/admin/goldbach/{id}"),
            _ => return Err(TransportError::InvalidUrl),
        };
        self.send_json(Method::GET, self.endpoint(&path)?, None)
            .await
    }

    /// `GET /api/v4/projects/{project}`
    pub async fn get_project(&self, project_id: &str) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}"))?;
        self.send_json(Method::GET, url, None).await
    }

    /// `GET /api/v4/projects/{project}/roster`
    pub async fn get_project_roster(&self, project_id: &str) -> Result<Roster, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}/roster"))?;
        let value = self.send_json(Method::GET, url, None).await?;
        let items = value
            .get("members")
            .or_else(|| value.get("items"))
            .and_then(Value::as_array)
            .ok_or(TransportError::Decode)?;
        let mut roster = Roster::new();
        for item in items {
            let Some(member_id) = item["member_id"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let Some(uid) = item["github_id"]
                .as_u64()
                .filter(|&uid| uid > 0 && uid <= i64::MAX as u64)
                .or_else(|| {
                    item["uid"]
                        .as_u64()
                        .filter(|&uid| uid > 0 && uid <= i64::MAX as u64)
                })
            else {
                continue;
            };
            let Some(login) = item["login"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            roster.insert(member_id.to_string(), (uid, login.to_string()));
        }
        Ok(roster)
    }

    /// `GET /api/v4/projects/{project}/work?limit=...[&after=...]`
    pub async fn list_work(
        &self,
        project_id: &str,
        after: Option<&str>,
        limit: u16,
    ) -> Result<Value, TransportError> {
        let mut url = self.endpoint(&format!("/api/v4/projects/{project_id}/work"))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("limit", &limit.clamp(1, 50).to_string());
            if let Some(cursor) = after {
                pairs.append_pair("after", cursor);
            }
        }
        self.send_json(Method::GET, url, None).await
    }

    /// `POST /api/v4/projects/{project}/work`
    pub async fn create_work(
        &self,
        project_id: &str,
        work: &NewWorkRequest,
    ) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}/work"))?;
        let payload = serde_json::to_value(work).map_err(|_| TransportError::Decode)?;
        self.send_json(Method::POST, url, Some(&payload)).await
    }

    /// `GET /api/v4/projects/{project}/work/{work}`
    pub async fn get_work(&self, project_id: &str, work_id: &str) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}/work/{work_id}"))?;
        self.send_json(Method::GET, url, None).await
    }

    /// Atomically pin the exact Host work and delivery generation for one send.
    /// A malformed success response is treated as failure because the guard may
    /// nevertheless exist; callers must retain its ID and attempt release.
    pub async fn acquire_dispatch_guard(
        &self,
        project_id: &str,
        work_id: &str,
        request: &DispatchGuardRequest,
    ) -> Result<(), TransportError> {
        let url = self.endpoint(&format!(
            "/api/v4/projects/{project_id}/work/{work_id}/dispatch-guard"
        ))?;
        let payload = serde_json::to_value(request).map_err(|_| TransportError::Decode)?;
        let response = self.send_json(Method::POST, url, Some(&payload)).await?;
        if response["guard_id"].as_str() == Some(request.guard_id.as_str())
            && response["active"] == true
        {
            Ok(())
        } else {
            Err(TransportError::Decode)
        }
    }

    /// Idempotently release a known guard after submit outcome is durable.
    pub async fn release_dispatch_guard(
        &self,
        project_id: &str,
        work_id: &str,
        guard_id: &str,
    ) -> Result<(), TransportError> {
        let url = self.endpoint(&format!(
            "/api/v4/projects/{project_id}/work/{work_id}/dispatch-guard/release"
        ))?;
        let response = self
            .send_json(Method::POST, url, Some(&json!({"guard_id": guard_id})))
            .await?;
        if response["guard_id"].as_str() == Some(guard_id) && response["active"] == false {
            Ok(())
        } else {
            Err(TransportError::Decode)
        }
    }

    /// `GET /api/v4/projects/{project}/deliveries?limit=...[&after=...]`
    pub async fn list_deliveries(
        &self,
        project_id: &str,
        after: Option<&str>,
        limit: u16,
    ) -> Result<Value, TransportError> {
        let mut url = self.endpoint(&format!("/api/v4/projects/{project_id}/deliveries"))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("limit", &limit.clamp(1, 50).to_string());
            if let Some(cursor) = after {
                pairs.append_pair("after", cursor);
            }
        }
        self.send_json(Method::GET, url, None).await
    }

    /// `GET /api/v4/projects/{project}/deliveries/{delivery}` (authoritative recheck)
    pub async fn get_delivery(
        &self,
        project_id: &str,
        delivery_id: &str,
    ) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!(
            "/api/v4/projects/{project_id}/deliveries/{delivery_id}"
        ))?;
        self.send_json(Method::GET, url, None).await
    }

    /// Push one idempotent settled/reversed ledger event to an explicitly configured
    /// ProofMesh Host settlement sink endpoint (`PROOFMESH_SETTLEMENT_SINK_URL`).
    ///
    /// Enforces same-origin against `self.base_url` before sending `PROOFMESH_TOKEN`.
    pub async fn push_settlement_event(
        &self,
        sink_url: &Url,
        event: &ScoreLedgerEvent,
    ) -> Result<Value, TransportError> {
        if sink_url.origin() != self.base_url.origin() {
            return Err(TransportError::InvalidUrl);
        }
        let payload = json!({
            "event_id": event.event_id,
            "source": event.source,
            "member_id": event.member_id,
            "subject": event.subject,
            "points": event.points,
            "reversal_of": event.reversal_of,
            "idempotency_key": event.idempotency_key,
            "created_at": event.created_at,
        });
        self.send_json(Method::POST, sink_url.clone(), Some(&payload))
            .await
    }
}

/// Public HTTP client for the external Goldbach main site (`GOLDBACH_SITE`).
///
/// Only calls verified upstream endpoints:
/// - `GET /api/task?lemma=<gap_id>`
/// - `POST /api/internal/proofmesh/distributions` (HMAC-SHA256 signed)
#[derive(Clone)]
pub struct GoldbachSiteClient {
    base_url: Url,
    token: Option<String>,
    client: Client,
}

impl GoldbachSiteClient {
    pub fn new(base_url: Url, token: Option<String>) -> Result<Self, TransportError> {
        Ok(Self {
            base_url,
            token,
            client: build_client()?,
        })
    }

    /// `GET /api/task?lemma=<gap_id>` (exact upstream `pm-host::host_sync::PublicReader::detail`).
    pub async fn fetch_task_detail(&self, gap_id: &str) -> Result<Value, TransportError> {
        self.fetch_desk_task("goldbach", gap_id).await
    }

    pub async fn fetch_desk_task(
        &self,
        problem: &str,
        gap_id: &str,
    ) -> Result<Value, TransportError> {
        let path = match problem {
            "goldbach" => "/api/task".to_owned(),
            slug if !slug.is_empty()
                && slug
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') =>
            {
                format!("/problems/{slug}/api/task")
            }
            _ => return Err(TransportError::InvalidUrl),
        };
        let mut url = self
            .base_url
            .join(&path)
            .map_err(|_| TransportError::InvalidUrl)?;
        url.query_pairs_mut().append_pair("lemma", gap_id);
        let mut req = self.client.get(url);
        if let Some(tok) = &self.token {
            req = req.bearer_auth(tok);
        }
        let response = req.send().await.map_err(|_| TransportError::Network)?;
        let status = response.status();
        let now = now_secs();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let secs = header_retry_after_secs(&response, now).unwrap_or(60.0);
            return Err(TransportError::RateLimited {
                retry_after_secs: secs,
            });
        }
        if !status.is_success() {
            let retry_after_ms =
                header_retry_after_secs(&response, now).map(|s| (s * 1000.0).round() as u64);
            return Err(TransportError::HttpStatus {
                status: status.as_u16(),
                retry_after_ms,
            });
        }
        let bytes = read_body_capped(response, MAX_API_RESPONSE_BYTES).await?;
        serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)
    }

    /// `POST /api/internal/proofmesh/distributions` signed with `X-PM-Uid`,
    /// `X-PM-Time`, and `X-PM-Signature` (exact upstream `proofmesh_report.rs`).
    pub async fn post_distribution(
        &self,
        signer_uid: u64,
        secret: &[u8],
        sign_time: u64,
        frozen_body: &str,
    ) -> Result<ReportOutcome, TransportError> {
        if frozen_body.len() > MAX_REPORT_REQUEST_BYTES {
            return Err(TransportError::RequestTooLarge {
                limit: MAX_REPORT_REQUEST_BYTES,
            });
        }
        let url = self
            .base_url
            .join(DISTRIBUTIONS_PATH)
            .map_err(|_| TransportError::InvalidUrl)?;
        let (time_header, signature) =
            sign_headers(secret, "POST", DISTRIBUTIONS_PATH, sign_time, frozen_body);
        let response = self
            .client
            .post(url)
            .header("X-PM-Uid", signer_uid.to_string())
            .header("X-PM-Time", time_header)
            .header("X-PM-Signature", signature)
            .header("Content-Type", "application/json")
            .body(frozen_body.to_owned())
            .send()
            .await
            .map_err(|_| TransportError::Network)?;
        let status = response.status();
        let now = now_secs();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let secs = header_retry_after_secs(&response, now).unwrap_or(60.0);
            return Err(TransportError::RateLimited {
                retry_after_secs: secs,
            });
        }
        if !status.is_success() {
            let retry_after_ms =
                header_retry_after_secs(&response, now).map(|s| (s * 1000.0).round() as u64);
            return Err(TransportError::HttpStatus {
                status: status.as_u16(),
                retry_after_ms,
            });
        }
        let bytes = read_body_capped(response, MAX_REPORT_RESPONSE_BYTES).await?;
        let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)?;
        parse_report_response(&parsed).map_err(|_| TransportError::Decode)
    }
}

/// Verified outcome returned by a gateway submission attempt.
#[derive(Clone, Debug, PartialEq)]
pub enum SubmitOutcome {
    /// Gateway returned a verified official receipt bound to `source_sha256`.
    Accepted {
        receipt_id: String,
        source_sha256: String,
        run_id: Option<u64>,
        version: Option<u64>,
        total_points: Option<f64>,
    },
    /// Gateway explicitly confirmed the submission was NOT registered.
    ConfirmedAbsent {
        http_status: u16,
        retry_after_ms: Option<u64>,
    },
    /// Network timeout, non-zero CLI exit, or malformed response: MUST reconcile
    /// via `query_status` before any retry is permitted.
    OutcomeUnknown,
}

/// Verified outcome returned by an authoritative gateway status query.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryStatusOutcome {
    Found {
        receipt_id: String,
        source_sha256: String,
        run_id: Option<u64>,
        version: Option<u64>,
        total_points: Option<f64>,
    },
    NotFound,
    Rejected {
        reason: String,
    },
    Unavailable,
}

/// Request metadata passed to `GatewayBridge::submit` and `query_status`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DispatchTarget {
    /// Expected official lease desk and required gateway account handle.
    pub binding: Option<(String, String)>,
    /// Whether `submit` may invoke `goldbach claim` before staging (`task_gateway` only).
    pub allow_claim: bool,
    /// Prior reconciled receipt IDs for this track that must never satisfy recovery.
    pub previous_receipt_ids: BTreeSet<String>,
    pub submission_key: String,
    pub task_id: String,
    pub delivery_id: String,
    pub merge_version: u64,
    pub source_sha256: String,
    pub content: String,
    pub model: String,
    pub harness: String,
}

/// Abstraction over the external Goldbach CLI / controlled gateway boundary
/// (`catalogue-status`, `status --json`, `submit`).
///
/// Async methods keep blocking CLI subprocesses off the Tokio worker pool
/// (via `tokio::task::spawn_blocking` in `GoldbachCliBridge`).
pub trait GatewayBridge: Send + Sync {
    /// Read the Goldbach catalogue publication (`manifest`, `registry`, `active` rows).
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>>;
    /// Defer before recording an attempt if the operator has not mounted the checkout.
    fn checkout_ready(&self, _task_id: &str) -> bool {
        true
    }
    /// Submit a verified delivery once. Ambiguous failures MUST return `OutcomeUnknown`.
    fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome>;
    /// Authoritatively query whether an in-flight / uncertain submission exists remotely.
    fn query_status<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome>;
}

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

/// Extract upstream retry window (seconds) from CLI stderr on a 429 exit.
pub fn parse_cli_rate_limit_hint(stderr: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(stderr).ok()?.to_ascii_lowercase();
    if !text.contains("429") {
        return None;
    }
    for token in ["retry-after", "retry_after", "retry after", "retry in"] {
        if let Some(at) = text.find(token) {
            let digits: String = text[at + token.len()..]
                .chars()
                .skip_while(|c| !c.is_ascii_digit())
                .take_while(|c| c.is_ascii_digit())
                .collect();
            return Some(parse_delay_seconds(&digits).unwrap_or(60.0));
        }
    }
    Some(60.0)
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

/// Validate a relative path within `checkout` without traversal or symlink escape.
fn safe_checkout_subpath(checkout: &Path, rel: &str) -> Option<PathBuf> {
    if rel.is_empty() || rel.contains('\0') {
        return None;
    }
    let rel_path = Path::new(rel);
    if rel_path.is_absolute() {
        return None;
    }
    let mut joined = checkout.to_path_buf();
    for comp in rel_path.components() {
        match comp {
            Component::Normal(part) => joined.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if joined == checkout {
        return None;
    }
    Some(joined)
}

/// Read a bounded regular non-symlink file inside `checkout` and return its bytes.
fn read_regular_bounded(checkout: &Path, path: &Path, limit: u64) -> Option<Vec<u8>> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > limit {
        return None;
    }
    let canon = path.canonicalize().ok()?;
    if !canon.starts_with(checkout) {
        return None;
    }
    let file = std::fs::File::open(&canon).ok()?;
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= limit).then_some(bytes)
}

static ATTEMPT_NONCE: AtomicU64 = AtomicU64::new(1);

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

/// Verify `.git` inside `checkout` is a real non-symlink directory contained in `checkout`.
fn verified_git_dir(checkout: &Path) -> Option<PathBuf> {
    let git_dir = checkout.join(".git");
    let meta = std::fs::symlink_metadata(&git_dir).ok()?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return None;
    }
    let canon_checkout = checkout.canonicalize().ok()?;
    let canon_git = git_dir.canonicalize().ok()?;
    if canon_git.parent() != Some(canon_checkout.as_path()) || !canon_git.is_dir() {
        return None;
    }
    Some(canon_git)
}

fn git_head_sha(checkout: &Path) -> Option<String> {
    verified_git_dir(checkout)?;
    let out = run_git(
        checkout,
        &[
            std::ffi::OsStr::new("rev-parse"),
            std::ffi::OsStr::new("HEAD"),
        ],
    )?;
    if !out.status.success() {
        return None;
    }
    let sha = std::str::from_utf8(&out.stdout).ok()?.trim();
    if sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(sha.to_ascii_lowercase())
    } else {
        None
    }
}

fn read_dispatch_attempt(checkout: &Path) -> Option<DispatchAttempt> {
    let git_dir = verified_git_dir(checkout)?;
    let bytes = read_regular_bounded(
        checkout,
        &git_dir.join("pm-dispatch-attempt.json"),
        MAX_API_RESPONSE_BYTES,
    )?;
    serde_json::from_slice(&bytes).ok()
}

fn write_dispatch_attempt(checkout: &Path, attempt: &DispatchAttempt) -> Result<(), ()> {
    use std::io::Write;
    let git_dir = verified_git_dir(checkout).ok_or(())?;
    let target = git_dir.join("pm-dispatch-attempt.json");
    match std::fs::symlink_metadata(&target) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => return Err(()),
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(()),
    }
    let bytes = serde_json::to_vec(attempt).map_err(|_| ())?;
    let seq = ATTEMPT_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp = git_dir.join(format!(
        ".pm-dispatch-attempt.{}.{seq}.tmp",
        std::process::id()
    ));
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|_| ())?;
    if out.write_all(&bytes).is_err() || out.sync_all().is_err() {
        drop(out);
        let _ = std::fs::remove_file(&tmp);
        return Err(());
    }
    drop(out);
    match std::fs::symlink_metadata(&target) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => {
            let _ = std::fs::remove_file(&tmp);
            return Err(());
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(());
        }
    }
    if std::fs::rename(&tmp, &target).is_err() {
        let _ = std::fs::remove_file(&tmp);
        return Err(());
    }
    Ok(())
}

fn read_goldbach_requested(checkout: &Path) -> Option<Value> {
    let git_dir = verified_git_dir(checkout)?;
    let bytes = read_regular_bounded(
        checkout,
        &git_dir.join("goldbach-requested.json"),
        MAX_API_RESPONSE_BYTES,
    )?;
    serde_json::from_slice(&bytes).ok()
}

fn attempt_confirms_receipt(
    dir: &Path,
    target: &DispatchTarget,
    attempt: Option<&DispatchAttempt>,
    remote: &Value,
    id: &str,
) -> bool {
    let Some(attempt) = attempt else {
        return false;
    };
    if attempt.submission_key != target.submission_key
        || attempt.task_id != target.task_id
        || attempt.merge_version != target.merge_version
        || attempt.source_sha256 != target.source_sha256
        || attempt.head.is_empty()
    {
        return false;
    }
    if let Some((_, account)) = &target.binding {
        let acct = account.trim();
        let handle = attempt.handle.as_deref();
        if acct.is_empty() || handle.is_none_or(|h| !h.eq_ignore_ascii_case(acct)) {
            return false;
        }
    }
    if git_head_sha(dir).as_deref() != Some(attempt.head.as_str()) {
        return false;
    }
    if hash_checkout_proof(dir).as_deref() != Some(target.source_sha256.as_str()) {
        return false;
    }
    let Ok(remote_head) = optional_str(remote, "head") else {
        return false;
    };
    let Ok(remote_commit) = optional_str(remote, "commit") else {
        return false;
    };
    if remote_head.is_some_and(|h| !h.eq_ignore_ascii_case(&attempt.head))
        || remote_commit.is_some_and(|c| !c.eq_ignore_ascii_case(&attempt.head))
    {
        return false;
    }
    let reg_matches = attempt.registration_id.as_deref() == Some(id);
    let head = attempt.head.as_str();
    let requested_matches = read_goldbach_requested(dir).is_some_and(|req| {
        let req_head = req["head"].as_str();
        req["uploaded"] == true
            && req_head.is_some_and(|h| h.eq_ignore_ascii_case(head))
            && req["submission_id"].as_str().map(str::trim) == Some(id)
    });
    reg_matches || requested_matches
}

/// Inspect `.git/goldbach-lease.json` inside `checkout` for a declared `gap.file`.
fn checkout_lease(checkout: &Path) -> Option<Value> {
    let git_dir = verified_git_dir(checkout)?;
    let lease_bytes = read_regular_bounded(
        checkout,
        &git_dir.join("goldbach-lease.json"),
        MAX_API_RESPONSE_BYTES,
    )?;
    serde_json::from_slice(&lease_bytes).ok()
}

fn matches_lease(dir: &Path, target: &DispatchTarget) -> bool {
    let Some((problem, account)) = &target.binding else {
        return true;
    };
    if account.trim().is_empty() {
        return false;
    }
    let Some(lease) = checkout_lease(dir) else {
        return false;
    };
    lease["problem"] == *problem
        && lease["gap"]["id"] == target.task_id
        && lease["handle"]
            .as_str()
            .is_some_and(|v| !v.trim().is_empty() && v.eq_ignore_ascii_case(account.trim()))
        && lease_declared_proof_file(dir).is_some()
}

fn lease_declared_proof_file(checkout: &Path) -> Option<PathBuf> {
    let lease = checkout_lease(checkout)?;
    let rel = lease["gap"]["file"].as_str()?;
    safe_checkout_subpath(checkout, rel)
}

/// Hash the proof file actually present on disk in `checkout` (checking lease
/// `gap.file` first, then staged `proof.lean`).
fn hash_checkout_proof(checkout: &Path) -> Option<String> {
    let candidate =
        lease_declared_proof_file(checkout).unwrap_or_else(|| checkout.join("proof.lean"));
    let bytes = read_regular_bounded(checkout, &candidate, MAX_CATALOGUE_OUTPUT_BYTES)?;
    Some(sha256_hex(&bytes))
}

/// Verify or stage `target.content` inside `checkout` and return the verified
/// SHA-256 computed from the file on disk.
fn verify_or_stage_checkout_proof(checkout: &Path, target: &DispatchTarget) -> Result<String, u16> {
    if sha256_hex(target.content.as_bytes()) != target.source_sha256 {
        return Err(422);
    }
    if let Some(lease_file) = lease_declared_proof_file(checkout) {
        let Some(disk_bytes) =
            read_regular_bounded(checkout, &lease_file, MAX_CATALOGUE_OUTPUT_BYTES)
        else {
            return Err(409);
        };
        let disk_sha = sha256_hex(&disk_bytes);
        if disk_sha != target.source_sha256 {
            return Err(409);
        }
        return Ok(disk_sha);
    }
    let staged_path = checkout.join("proof.lean");
    if let Ok(meta) = std::fs::symlink_metadata(&staged_path) {
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(409);
        }
    }
    let tmp_path = checkout.join(format!(".proof.lean.tmp.{}", std::process::id()));
    if std::fs::write(&tmp_path, target.content.as_bytes()).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(500);
    }
    if std::fs::rename(&tmp_path, &staged_path).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(500);
    }
    let Some(disk_bytes) = read_regular_bounded(checkout, &staged_path, MAX_CATALOGUE_OUTPUT_BYTES)
    else {
        return Err(409);
    };
    let disk_sha = sha256_hex(&disk_bytes);
    if disk_sha != target.source_sha256 {
        return Err(409);
    }
    Ok(disk_sha)
}

fn run_git(dir: &Path, args: &[&std::ffi::OsStr]) -> Option<std::process::Output> {
    let path = std::env::var_os("PATH")
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| std::ffi::OsString::from("/usr/local/bin:/usr/bin:/bin"));
    Command::new("git")
        .current_dir(dir)
        .env_clear()
        .env("PATH", path)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=ProofMesh",
            "-c",
            "user.email=proofmesh@localhost",
        ])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .ok()
}

fn git_path_status(dir: &Path, rel: &Path) -> Option<Vec<u8>> {
    let out = run_git(
        dir,
        &[
            std::ffi::OsStr::new("status"),
            std::ffi::OsStr::new("--porcelain"),
            std::ffi::OsStr::new("--ignored=matching"),
            std::ffi::OsStr::new("--"),
            rel.as_os_str(),
        ],
    )?;
    out.status.success().then_some(out.stdout)
}

/// Prepare the single assigned file in an operator-provisioned dedicated
/// checkout. Allows updating clean tracked stubs or prior committed merge
/// versions and completing interrupted commits, while never clobbering
/// uncommitted user edits, staging unrelated changes, or pushing Git.
fn stage_task_file(dir: &Path, target: &DispatchTarget) -> bool {
    use std::io::Write;
    if target.content.is_empty() || sha256_hex(target.content.as_bytes()) != target.source_sha256 {
        return false;
    }
    let Some(file) = lease_declared_proof_file(dir) else {
        return false;
    };
    let Ok(rel) = file.strip_prefix(dir) else {
        return false;
    };
    if !rel.starts_with("lean")
        || rel.components().count() < 3
        || rel.extension().is_none_or(|ext| ext != "lean")
        || rel
            .components()
            .any(|c| c.as_os_str().to_str().is_none_or(|s| s.starts_with('.')))
    {
        return false;
    }
    let Some(parent) = file.parent() else {
        return false;
    };
    if parent.canonicalize().ok().as_deref() != Some(parent) || !parent.starts_with(dir) {
        return false;
    }
    let Some(status_before) = git_path_status(dir, rel) else {
        return false;
    };
    if status_before.starts_with(b"!!") {
        return false;
    }
    let dirty = !status_before.is_empty();

    enum StageWrite {
        Create,
        Replace,
        CommitOnly,
    }
    let write_mode = match file.symlink_metadata() {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return false;
            }
            let matches = hash_checkout_proof(dir).as_deref() == Some(&target.source_sha256);
            match (dirty, matches) {
                (false, true) => return true,
                (true, false) => return false,
                (true, true) => StageWrite::CommitOnly,
                (false, false) => StageWrite::Replace,
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && !dirty => StageWrite::Create,
        Err(_) => return false,
    };

    match write_mode {
        StageWrite::Replace => {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let tmp = parent.join(format!(".pm-stage-{}-{nonce}.tmp", std::process::id()));
            let Ok(mut out) = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
            else {
                return false;
            };
            if out.write_all(target.content.as_bytes()).is_err() || out.sync_all().is_err() {
                drop(out);
                let _ = std::fs::remove_file(&tmp);
                return false;
            }
            drop(out);
            if !file
                .symlink_metadata()
                .is_ok_and(|m| !m.file_type().is_symlink() && m.is_file())
                || std::fs::rename(&tmp, &file).is_err()
            {
                let _ = std::fs::remove_file(&tmp);
                return false;
            }
        }
        StageWrite::Create => {
            let Ok(mut out) = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&file)
            else {
                return false;
            };
            if out.write_all(target.content.as_bytes()).is_err() || out.sync_all().is_err() {
                drop(out);
                let _ = std::fs::remove_file(&file);
                return false;
            }
        }
        StageWrite::CommitOnly => {}
    }

    let add_ok = run_git(
        dir,
        &[
            std::ffi::OsStr::new("add"),
            std::ffi::OsStr::new("--"),
            rel.as_os_str(),
        ],
    )
    .is_some_and(|out| out.status.success());
    if !add_ok {
        return false;
    }
    let Some(status_after_add) = git_path_status(dir, rel) else {
        return false;
    };
    if !status_after_add.is_empty() {
        let commit_ok = run_git(
            dir,
            &[
                std::ffi::OsStr::new("commit"),
                std::ffi::OsStr::new("--only"),
                std::ffi::OsStr::new("-m"),
                std::ffi::OsStr::new("Submit verified Lean proof"),
                std::ffi::OsStr::new("--"),
                rel.as_os_str(),
            ],
        )
        .is_some_and(|out| out.status.success());
        if !commit_ok {
            return false;
        }
    }
    git_path_status(dir, rel).is_some_and(|s| s.is_empty())
        && hash_checkout_proof(dir).as_deref() == Some(&target.source_sha256)
}

/// Production CLI bridge invoking the operator-configured absolute `goldbach` binary
/// with an empty environment (plus safe proxy/TLS vars and `GOLDBACH_SITE`) and null stdin.
#[derive(Clone, Debug)]
pub struct GoldbachCliBridge {
    cli: PathBuf,
    state_dir: PathBuf,
    site: Url,
    submit_timeout: Duration,
    status_timeout: Duration,
    catalogue_timeout: Duration,
    strict_desk: bool,
    require_git_checkout: bool,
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
            require_git_checkout: false,
        })
    }

    /// Require `catalogue-status` output to explicitly echo `"desk": "<problem>"`
    /// even when querying `"goldbach"` (always enabled in multi-desk deployments).
    pub fn with_strict_desk(mut self, strict: bool) -> Self {
        self.strict_desk = strict;
        self
    }

    /// Require per-gap checkout directories to contain a real non-symlink `.git`
    /// directory before `checkout_ready` returns true (`task_gateway` mode).
    pub fn with_require_git_checkout(mut self, require: bool) -> Self {
        self.require_git_checkout = require;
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
    fn resolve_checkout_dir(&self, task_id: &str) -> Option<PathBuf> {
        if task_id.len() > 200 || !crate::is_goldbach_gap_id(task_id) {
            return None;
        }
        let candidate = self.state_dir.join(task_id);
        let meta = std::fs::symlink_metadata(&candidate).ok()?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return None;
        }
        let canon = candidate.canonicalize().ok()?;
        if canon.parent() != Some(self.state_dir.as_path()) || !canon.is_dir() {
            return None;
        }
        Some(canon)
    }

    fn run_cli_blocking(
        &self,
        dir: &Path,
        args: &[&str],
        timeout: Duration,
        stdout_limit: u64,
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
        }
        let mut child = cmd
            .spawn()
            .map_err(|_| TransportError::Command("spawn failed"))?;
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

    fn submit_blocking(&self, target: &DispatchTarget) -> SubmitOutcome {
        let Some(dir) = self.resolve_checkout_dir(&target.task_id) else {
            let unmounted_valid_gap = target.task_id.len() <= 200
                && crate::is_goldbach_gap_id(&target.task_id)
                && std::fs::symlink_metadata(self.state_dir.join(&target.task_id))
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
            return if unmounted_valid_gap {
                SubmitOutcome::ConfirmedAbsent {
                    http_status: 503,
                    retry_after_ms: Some(30_000),
                }
            } else {
                SubmitOutcome::ConfirmedAbsent {
                    http_status: 400,
                    retry_after_ms: None,
                }
            };
        };
        if target.content.is_empty()
            || sha256_hex(target.content.as_bytes()) != target.source_sha256
        {
            return SubmitOutcome::ConfirmedAbsent {
                http_status: 422,
                retry_after_ms: None,
            };
        }
        if target.allow_claim {
            if let Some((problem, account)) = &target.binding {
                if account.trim().is_empty() {
                    return SubmitOutcome::ConfirmedAbsent {
                        http_status: 409,
                        retry_after_ms: None,
                    };
                }
                // Only the opt-in Planner gateway may claim. A missing mount,
                // an existing lease or unrecognised checkout never triggers a claim.
                if let Some(git) = verified_git_dir(&dir) {
                    if git
                        .join("goldbach-lease.json")
                        .symlink_metadata()
                        .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
                        && self
                            .run_cli_blocking(
                                &dir,
                                &["claim", &target.task_id, "--problem", problem],
                                self.submit_timeout,
                                MAX_API_RESPONSE_BYTES,
                            )
                            .is_err()
                    {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                }
            }
        }
        if !matches_lease(&dir, target) {
            return SubmitOutcome::ConfirmedAbsent {
                http_status: 409,
                retry_after_ms: None,
            };
        }
        if lease_declared_proof_file(&dir).is_some() && !stage_task_file(&dir, target) {
            return SubmitOutcome::ConfirmedAbsent {
                http_status: 409,
                retry_after_ms: None,
            };
        }
        let disk_sha = match verify_or_stage_checkout_proof(&dir, target) {
            Ok(sha) => sha,
            Err(status) => {
                return SubmitOutcome::ConfirmedAbsent {
                    http_status: status,
                    retry_after_ms: None,
                };
            }
        };

        // Persist attempt provenance (submission key, version, SHA, Git HEAD,
        // handle, and prior submission ID) atomically before invoking `submit`.
        let mut active_attempt = if verified_git_dir(&dir).is_some() {
            if let Some(head) = git_head_sha(&dir) {
                let prior = read_dispatch_attempt(&dir);
                let mut previous_id = match prior {
                    Some(prev)
                        if prev.submission_key == target.submission_key
                            && prev.task_id == target.task_id
                            && prev.merge_version == target.merge_version
                            && prev.source_sha256 == target.source_sha256 =>
                    {
                        prev.previous_id
                    }
                    Some(prev) => prev.registration_id.or(prev.previous_id),
                    None => None,
                };
                if previous_id.is_none() {
                    if let Some(req) = read_goldbach_requested(&dir) {
                        let req_head = req["head"].as_str().unwrap_or("");
                        if !req_head.is_empty() && !req_head.eq_ignore_ascii_case(&head) {
                            previous_id = req["submission_id"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string);
                        }
                    }
                }
                let attempt = DispatchAttempt {
                    submission_key: target.submission_key.clone(),
                    task_id: target.task_id.clone(),
                    merge_version: target.merge_version,
                    source_sha256: target.source_sha256.clone(),
                    head,
                    handle: target.binding.as_ref().map(|(_, a)| a.trim().to_string()),
                    previous_id,
                    registration_id: None,
                };
                if write_dispatch_attempt(&dir, &attempt).is_err() {
                    return SubmitOutcome::ConfirmedAbsent {
                        http_status: 409,
                        retry_after_ms: None,
                    };
                }
                Some(attempt)
            } else {
                None
            }
        } else {
            None
        };

        let args = [
            "submit",
            "--model",
            &target.model,
            "--harness",
            &target.harness,
        ];
        match self.run_cli_blocking(&dir, &args, self.submit_timeout, MAX_API_RESPONSE_BYTES) {
            Ok(bytes) => {
                let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
                    return SubmitOutcome::OutcomeUnknown;
                };
                let (Ok(submitted), Ok(verdict), Ok(version), Ok(source_sha), Ok(content_sha)) = (
                    optional_bool(&v, "submitted"),
                    optional_str(&v, "verdict"),
                    optional_u64(&v, "version"),
                    optional_str(&v, "source_sha256"),
                    optional_str(&v, "content_sha256"),
                ) else {
                    return SubmitOutcome::OutcomeUnknown;
                };
                if version.is_some_and(|n| n == 0 || n != target.merge_version)
                    || source_sha.is_some_and(|s| s != target.source_sha256)
                    || content_sha.is_some_and(|s| s != target.source_sha256)
                    || (submitted == Some(true) && verdict.is_some_and(|v| v != "ACCEPTED"))
                {
                    return SubmitOutcome::OutcomeUnknown;
                }
                if v["verdict"].as_str() == Some("REJECTED")
                    || v["submitted"] == false
                    || v["conflict"] == true
                    || v["rejected"] == true
                {
                    return SubmitOutcome::OutcomeUnknown;
                }
                let submission_id = v["submission_id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if target.binding.is_some() {
                    // Official desk submit normally returns a registration, not a verdict.
                    // Record fresh registration ID atomically, then stay query-only until
                    // an ACCEPTED verdict names the exact task.
                    if verdict != Some("ACCEPTED")
                        || v["gap"].as_str() != Some(target.task_id.as_str())
                    {
                        if let (Some(id), Some(attempt)) = (submission_id, active_attempt.as_mut())
                        {
                            if v["gap"].as_str() == Some(target.task_id.as_str())
                                && !target.previous_receipt_ids.contains(id)
                                && attempt.previous_id.as_deref() != Some(id)
                            {
                                attempt.registration_id = Some(id.to_string());
                                let _ = write_dispatch_attempt(&dir, attempt);
                            }
                        }
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    let Some(id) = submission_id else {
                        return SubmitOutcome::OutcomeUnknown;
                    };
                    if target.previous_receipt_ids.contains(id) {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    let reported_sha = source_sha
                        .or(content_sha)
                        .map(str::to_string)
                        .unwrap_or(disk_sha);
                    let resolved_version = version
                        .filter(|&ver| ver > 0)
                        .or_else(|| (target.merge_version > 0).then_some(target.merge_version));
                    if reported_sha != target.source_sha256
                        || resolved_version != Some(target.merge_version)
                    {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    return SubmitOutcome::Accepted {
                        receipt_id: id.to_string(),
                        source_sha256: reported_sha,
                        run_id: v["run_id"].as_u64().filter(|&r| r > 0),
                        version: resolved_version,
                        total_points: v["points"].as_f64().filter(|p| p.is_finite() && *p > 0.0),
                    };
                }
                if v["submitted"] == true
                    && v["verdict"]
                        .as_str()
                        .is_none_or(|verdict| verdict == "ACCEPTED")
                    && v["gap"].as_str() == Some(target.task_id.as_str())
                    && v["verdict"].as_str() != Some("REJECTED")
                    && version.is_none_or(|ver| ver == target.merge_version)
                {
                    if let Some(id) = submission_id {
                        if target.previous_receipt_ids.contains(id) {
                            return SubmitOutcome::OutcomeUnknown;
                        }
                        return SubmitOutcome::Accepted {
                            receipt_id: id.to_string(),
                            source_sha256: target.source_sha256.clone(),
                            run_id: v["run_id"].as_u64().filter(|&r| r > 0),
                            version: (target.merge_version > 0).then_some(target.merge_version),
                            total_points: v["points"]
                                .as_f64()
                                .filter(|p| p.is_finite() && *p > 0.0),
                        };
                    }
                }
                if let Some(id) = submission_id {
                    if target.previous_receipt_ids.contains(id) {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    if v["verdict"].as_str() != Some("ACCEPTED") {
                        if let Some(attempt) = active_attempt.as_mut() {
                            if v["gap"].as_str() == Some(target.task_id.as_str())
                                && attempt.previous_id.as_deref() != Some(id)
                            {
                                attempt.registration_id = Some(id.to_string());
                                let _ = write_dispatch_attempt(&dir, attempt);
                            }
                        }
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    let Some(reported_sha) = v["source_sha256"]
                        .as_str()
                        .or_else(|| v["content_sha256"].as_str())
                    else {
                        return SubmitOutcome::OutcomeUnknown;
                    };
                    let Some(version) = v["version"].as_u64().filter(|&ver| ver > 0) else {
                        return SubmitOutcome::OutcomeUnknown;
                    };
                    if v["gap"].as_str() != Some(target.task_id.as_str())
                        || reported_sha != target.source_sha256
                        || source_sha.is_some_and(|sha| sha != target.source_sha256)
                        || content_sha.is_some_and(|sha| sha != target.source_sha256)
                        || version != target.merge_version
                    {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    SubmitOutcome::Accepted {
                        receipt_id: id.to_string(),
                        source_sha256: reported_sha.to_string(),
                        run_id: v["run_id"].as_u64().filter(|&r| r > 0),
                        version: Some(version),
                        total_points: v["points"].as_f64().filter(|p| p.is_finite() && *p > 0.0),
                    }
                } else {
                    SubmitOutcome::OutcomeUnknown
                }
            }
            Err(_) => SubmitOutcome::OutcomeUnknown,
        }
    }

    fn query_status_blocking(&self, target: &DispatchTarget) -> QueryStatusOutcome {
        let Some(dir) = self.resolve_checkout_dir(&target.task_id) else {
            // Unmounted / missing / invalid checkout directory MUST NOT return
            // `NotFound`, which would authorize a duplicate submission retry.
            return QueryStatusOutcome::Unavailable;
        };
        if !matches_lease(&dir, target) {
            return QueryStatusOutcome::Unavailable;
        }
        let Ok(bytes) = self.run_cli_blocking(
            &dir,
            &["status", "--json"],
            self.status_timeout,
            MAX_API_RESPONSE_BYTES,
        ) else {
            return QueryStatusOutcome::Unavailable;
        };
        let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
            return QueryStatusOutcome::Unavailable;
        };
        let (
            Ok(submitted),
            Ok(verdict),
            Ok(state),
            Ok(version_field),
            Ok(source_sha),
            Ok(content_sha),
            Ok(gap_field),
            Ok(remote_handle),
            Ok(explicit_conflict),
            Ok(explicit_rejected),
        ) = (
            optional_bool(&v, "submitted"),
            optional_str(&v, "verdict"),
            optional_str(&v, "state"),
            optional_u64(&v, "version"),
            optional_str(&v, "source_sha256"),
            optional_str(&v, "content_sha256"),
            optional_str(&v, "gap"),
            optional_str(&v, "handle"),
            optional_bool(&v, "conflict"),
            optional_bool(&v, "rejected"),
        )
        else {
            return QueryStatusOutcome::Unavailable;
        };
        if gap_field.is_some_and(|gap| gap != target.task_id) {
            return QueryStatusOutcome::Unavailable;
        }
        if let (Some((_, account)), Some(handle)) = (&target.binding, remote_handle) {
            if account.trim().is_empty() || !handle.eq_ignore_ascii_case(account.trim()) {
                return QueryStatusOutcome::Unavailable;
            }
        }
        let attempt = read_dispatch_attempt(&dir);
        let submission_id = v["submission_id"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match submission_id {
            Some(id) => {
                // Reject stale prior-version receipts BEFORE classifying as
                // Found, Rejected, or NotFound.
                let (prev_id, reg_id) = match attempt.as_ref() {
                    Some(a) => (a.previous_id.as_deref(), a.registration_id.as_deref()),
                    None => (None, None),
                };
                if target.previous_receipt_ids.contains(id)
                    || prev_id == Some(id)
                    || reg_id.is_some_and(|reg| reg != id)
                {
                    return QueryStatusOutcome::Unavailable;
                }
                // Live `goldbach-proofs-cli status --json` reports `state: "accepted"`
                // (sometimes without an uppercase `verdict` field); honor either an
                // explicit `ACCEPTED` verdict or an unambiguous `state: "accepted"`
                // with no contradictory verdict.
                let accepted = match verdict {
                    Some(v_str) => v_str.eq_ignore_ascii_case("ACCEPTED"),
                    None => state.is_some_and(|s| s.eq_ignore_ascii_case("accepted")),
                };
                let verdict_rejected =
                    verdict.is_some_and(|v_str| v_str.eq_ignore_ascii_case("REJECTED"));
                let state_lower = state.map(str::to_ascii_lowercase);
                let state_rejected = state_lower.as_deref() == Some("rejected");
                let state_not_found = matches!(
                    state_lower.as_deref(),
                    Some("released" | "expired" | "error")
                );
                let in_flight_state = matches!(
                    state_lower.as_deref(),
                    Some(
                        "working"
                            | "submitting"
                            | "submitted"
                            | "checking"
                            | "kernel_verified"
                            | "pending"
                            | "claiming"
                            | "claimed"
                    )
                );
                let in_flight_verdict = verdict.is_some_and(|v_str| {
                    matches!(
                        v_str.to_ascii_lowercase().as_str(),
                        "working" | "submitting" | "submitted" | "checking" | "pending"
                    )
                });
                let is_rejected = verdict_rejected
                    || state_rejected
                    || explicit_conflict == Some(true)
                    || explicit_rejected == Some(true);

                if accepted
                    && (submitted == Some(false)
                        || is_rejected
                        || state_not_found
                        || in_flight_state)
                {
                    return QueryStatusOutcome::Unavailable;
                }
                if is_rejected {
                    if source_sha.is_some_and(|sha| sha != target.source_sha256)
                        || content_sha.is_some_and(|sha| sha != target.source_sha256)
                        || version_field.is_some_and(|ver| ver != target.merge_version)
                    {
                        return QueryStatusOutcome::Unavailable;
                    }
                    let reason = optional_str(&v, "reason")
                        .ok()
                        .flatten()
                        .or_else(|| optional_str(&v, "error").ok().flatten())
                        .or(verdict)
                        .or(state)
                        .unwrap_or(if explicit_conflict == Some(true) {
                            "conflict"
                        } else {
                            "rejected"
                        })
                        .to_string();
                    return QueryStatusOutcome::Rejected { reason };
                }
                if state_not_found {
                    if source_sha.is_some_and(|sha| sha != target.source_sha256)
                        || content_sha.is_some_and(|sha| sha != target.source_sha256)
                        || version_field.is_some_and(|ver| ver != target.merge_version)
                    {
                        return QueryStatusOutcome::Unavailable;
                    }
                    return QueryStatusOutcome::NotFound;
                }
                if in_flight_state || in_flight_verdict || !accepted || submitted == Some(false) {
                    return QueryStatusOutcome::Unavailable;
                }

                let explicit_sha = source_sha.or(content_sha).map(str::to_string);
                let explicit_version = version_field.filter(|&ver| ver > 0);
                let (observed_sha, version) = match (explicit_sha, explicit_version) {
                    (Some(sha), Some(ver)) => (sha, ver),
                    (opt_sha, opt_ver) => {
                        if !attempt_confirms_receipt(&dir, target, attempt.as_ref(), &v, id) {
                            return QueryStatusOutcome::Unavailable;
                        }
                        let sha = opt_sha.unwrap_or_else(|| target.source_sha256.clone());
                        let ver = opt_ver.unwrap_or(target.merge_version);
                        if ver == 0 {
                            return QueryStatusOutcome::Unavailable;
                        }
                        (sha, ver)
                    }
                };
                if gap_field != Some(target.task_id.as_str())
                    || observed_sha != target.source_sha256
                    || source_sha.is_some_and(|sha| sha != target.source_sha256)
                    || content_sha.is_some_and(|sha| sha != target.source_sha256)
                    || version != target.merge_version
                {
                    return QueryStatusOutcome::Unavailable;
                }
                QueryStatusOutcome::Found {
                    receipt_id: id.to_string(),
                    source_sha256: observed_sha,
                    run_id: v["run_id"]
                        .as_u64()
                        .filter(|&r| r > 0)
                        .or_else(|| v["verification_run_id"].as_u64().filter(|&r| r > 0)),
                    version: Some(version),
                    total_points: v["points"]
                        .as_f64()
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .or_else(|| {
                            v["points_awarded"]
                                .as_f64()
                                .filter(|p| p.is_finite() && *p > 0.0)
                        })
                        .or_else(|| {
                            v["points_locked"]
                                .as_f64()
                                .filter(|p| p.is_finite() && *p > 0.0)
                        }),
                }
            }
            None => {
                let state_lower = state.map(str::to_ascii_lowercase);
                let in_flight = matches!(
                    state_lower.as_deref(),
                    Some(
                        "working"
                            | "submitting"
                            | "submitted"
                            | "checking"
                            | "kernel_verified"
                            | "pending"
                            | "claiming"
                    )
                ) || submitted == Some(true);
                if in_flight {
                    return QueryStatusOutcome::Unavailable;
                }
                if explicit_conflict == Some(true)
                    || explicit_rejected == Some(true)
                    || verdict.is_some_and(|v_str| v_str.eq_ignore_ascii_case("REJECTED"))
                    || state_lower.as_deref() == Some("rejected")
                {
                    let reason = optional_str(&v, "reason")
                        .ok()
                        .flatten()
                        .or_else(|| optional_str(&v, "error").ok().flatten())
                        .or(verdict)
                        .or(state)
                        .unwrap_or(if explicit_conflict == Some(true) {
                            "conflict"
                        } else {
                            "rejected"
                        })
                        .to_string();
                    return QueryStatusOutcome::Rejected { reason };
                }
                let clearly_absent = submitted == Some(false)
                    || matches!(
                        state_lower.as_deref(),
                        Some(
                            "not_found"
                                | "none"
                                | "unsubmitted"
                                | "open"
                                | "idle"
                                | "released"
                                | "expired"
                                | "claimed"
                        )
                    );
                if clearly_absent {
                    QueryStatusOutcome::NotFound
                } else {
                    QueryStatusOutcome::Unavailable
                }
            }
        }
    }
}

impl GatewayBridge for GoldbachCliBridge {
    fn checkout_ready(&self, task_id: &str) -> bool {
        self.resolve_checkout_dir(task_id)
            .is_some_and(|dir| !self.require_git_checkout || verified_git_dir(&dir).is_some())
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
        let this = self.clone();
        let target = target.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || this.submit_blocking(&target))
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
