//! HTTP clients and gateway transport bound strictly to real upstream contracts.
//!
//! Security & durability invariants:
//! - Redirects are disabled (`reqwest::redirect::Policy::none()`).
//! - Automatic HTTP retries are disabled (`reqwest::retry::never()`); no `POST`
//!   is ever blindly retried by the transport layer.
//! - Every response is streamed with a hard byte cap BEFORE JSON parsing.
//! - Error values never echo raw response bodies or credentials.
//! - `ProofMeshHostClient` calls project delivery/work routes (plus an explicitly
//!   configured settlement sink URL when provided).
//! - `GoldbachSiteClient` calls ONLY real upstream endpoints:
//!   `GET /api/task?lemma=<id>` and signed `POST /api/internal/proofmesh/distributions`.

mod cli;
mod host;
mod settlement;
mod site;

use reqwest::{Client, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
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
        code: Option<String>,
        retry_after_ms: Option<u64>,
    },
    #[error("response exceeded byte limit ({limit} bytes)")]
    ResponseTooLarge { limit: u64 },
    #[error("request body exceeded byte limit ({limit} bytes)")]
    RequestTooLarge { limit: usize },
    #[error("malformed response payload")]
    Decode,
    #[error("missing or mismatched Host settlement acknowledgement")]
    SettlementAck,
    #[error("gateway command did not start")]
    CommandNotStarted,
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
    /// The submit command provably never started. Only local, fixed reason codes
    /// belong here. Once started, any ambiguity requires a status query.
    LocalPreconditionFailed { reason: &'static str },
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
    /// Read-only preflight before consuming an attempt or acquiring a Host guard.
    fn check_checkout(&self, target: &DispatchTarget) -> Result<(), &'static str> {
        self.checkout_ready(&target.task_id)
            .then_some(())
            .ok_or("checkout_unmounted")
    }
    /// Submit a verified delivery once. Ambiguous failures MUST return `OutcomeUnknown`.
    fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome>;
    /// Process bridges must move the lock into any detached worker and
    /// inherit it across exec. In-process sends hold it until completion.
    fn submit_with_lock<'a>(
        &'a self,
        target: &'a DispatchTarget,
        lock: Option<std::fs::File>,
    ) -> BoxFuture<'a, SubmitOutcome> {
        Box::pin(async move {
            let _lock = lock;
            self.submit(target).await
        })
    }
    /// Authoritatively query whether an in-flight / uncertain submission exists remotely.
    fn query_status<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome>;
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
}
