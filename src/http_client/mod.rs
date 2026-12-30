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
mod gateway;
mod host;
mod retry;
mod settlement;
mod site;
mod transport;

pub use gateway::{
    BoxFuture, CatalogueBundle, DispatchTarget, GatewayBridge, QueryStatusOutcome, SubmitOutcome,
};
use retry::{header_retry_after_secs, now_secs};
pub use retry::{parse_cli_rate_limit_hint, parse_retry_after_secs};
use transport::{build_client, read_body_capped};

use reqwest::{Client, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error;

pub const MAX_API_RESPONSE_BYTES: u64 = 1024 * 1024;
pub const MAX_CATALOGUE_OUTPUT_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_REPORT_RESPONSE_BYTES: u64 = 64 * 1024;
pub const MAX_REPORT_REQUEST_BYTES: usize = 64 * 1024;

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
