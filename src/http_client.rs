//! HTTP clients and gateway transport bound strictly to real upstream contracts.
//!
//! Security & durability invariants:
//! - Redirects are disabled (`reqwest::redirect::Policy::none()`).
//! - Automatic HTTP retries are disabled (`reqwest::retry::never()`); no `POST`
//!   is ever blindly retried by the transport layer.
//! - Every response is streamed with a hard byte cap BEFORE JSON parsing.
//! - Error values never echo raw response bodies or credentials.
//! - `ProofMeshHostClient` calls ONLY real `/api/v4/projects` routes (plus an
//!   explicitly configured settlement sink URL when provided).
//! - `GoldbachSiteClient` calls ONLY real upstream endpoints:
//!   `GET /api/task?lemma=<id>` and signed `POST /api/internal/proofmesh/distributions`.

use crate::cutover_store::ScoreLedgerEvent;
use crate::goldbach_report::{
    parse_report_response, sign_headers, ReportOutcome, DISTRIBUTIONS_PATH,
};
use reqwest::{Client, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub const MAX_API_RESPONSE_BYTES: u64 = 1024 * 1024;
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

/// Parse `Retry-After` (delta seconds or HTTP-date) clamped to `[1, 3600]` secs.
pub fn parse_retry_after_secs(raw: &str, now_secs: f64) -> f64 {
    let raw = raw.trim();
    if let Ok(seconds) = raw.parse::<u64>() {
        return (seconds.max(1) as f64).min(MAX_RETRY_AFTER_SECS);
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

/// Public HTTP client for ProofMesh Host `/api/v4/projects`.
#[derive(Clone)]
pub struct ProofMeshHostClient {
    base_url: Url,
    token: Option<String>,
    client: Client,
}

impl ProofMeshHostClient {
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
        let bytes = read_body_capped(response, MAX_API_RESPONSE_BYTES).await?;
        serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)
    }

    /// `GET /api/v4/projects/{project}`
    pub async fn get_project(&self, project_id: &str) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}"))?;
        self.send_json(Method::GET, url, None).await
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
    pub async fn push_settlement_event(
        &self,
        sink_url: &Url,
        event: &ScoreLedgerEvent,
    ) -> Result<Value, TransportError> {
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
        let mut url = self
            .base_url
            .join("/api/task")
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
    Unavailable,
}

/// Request metadata passed to `GatewayBridge::submit` and `query_status`.
#[derive(Clone, Debug)]
pub struct DispatchTarget {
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
pub trait GatewayBridge: Send + Sync {
    /// Read the Goldbach catalogue publication (`manifest`, `registry`, `active` rows).
    fn read_catalogue(&self, problem: &str) -> Result<(Value, Value, Vec<Value>), TransportError>;
    /// Submit a verified delivery once. Ambiguous failures MUST return `OutcomeUnknown`.
    fn submit(&self, target: &DispatchTarget) -> SubmitOutcome;
    /// Authoritatively query whether an in-flight / uncertain submission exists remotely.
    fn query_status(&self, target: &DispatchTarget) -> QueryStatusOutcome;
}

/// Production CLI bridge invoking the operator-configured absolute `goldbach` binary
/// with an empty environment and null stdin (matching upstream `gateway_status.rs`).
#[derive(Clone, Debug)]
pub struct GoldbachCliBridge {
    cli: PathBuf,
    state_dir: PathBuf,
    site: Url,
}

impl GoldbachCliBridge {
    pub fn new(cli: PathBuf, state_dir: PathBuf, site: Url) -> Result<Self, TransportError> {
        if !cli.is_absolute() || !cli.is_file() || !state_dir.is_absolute() {
            return Err(TransportError::Command("invalid cli or state_dir path"));
        }
        Ok(Self {
            cli,
            state_dir,
            site,
        })
    }

    fn run_cli(
        &self,
        dir: &Path,
        args: &[&str],
        timeout: Duration,
    ) -> Result<Vec<u8>, TransportError> {
        let mut cmd = Command::new(&self.cli);
        cmd.current_dir(dir)
            .env_clear()
            .env("GOLDBACH_SITE", self.site.as_str().trim_end_matches('/'))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .args(args);
        let mut child = cmd
            .spawn()
            .map_err(|_| TransportError::Command("spawn failed"))?;
        let stdout_pipe = child
            .stdout
            .take()
            .ok_or(TransportError::Command("missing stdout pipe"))?;
        let stderr_pipe = child
            .stderr
            .take()
            .ok_or(TransportError::Command("missing stderr pipe"))?;
        let limit = MAX_API_RESPONSE_BYTES;
        let out_handle = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout_pipe.take(limit + 1).read_to_end(&mut buf);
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
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(None) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = out_handle.join();
                    let _ = err_handle.join();
                    return Err(TransportError::Command("timed out"));
                }
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(TransportError::Command("wait failed"));
                }
            }
        };
        let stdout = out_handle
            .join()
            .map_err(|_| TransportError::Command("stdout reader panicked"))?;
        let stderr = err_handle
            .join()
            .map_err(|_| TransportError::Command("stderr reader panicked"))?;
        if stdout.len() as u64 > limit {
            return Err(TransportError::ResponseTooLarge { limit });
        }
        if !status.success() {
            let err_text = String::from_utf8_lossy(&stderr).to_ascii_lowercase();
            if err_text.contains("429") {
                return Err(TransportError::RateLimited {
                    retry_after_secs: 60.0,
                });
            }
            return Err(TransportError::Command("non-zero exit"));
        }
        Ok(stdout)
    }
}

impl GatewayBridge for GoldbachCliBridge {
    fn read_catalogue(&self, problem: &str) -> Result<(Value, Value, Vec<Value>), TransportError> {
        let work_dir = self
            .cli
            .parent()
            .ok_or(TransportError::Command("cli has no parent dir"))?;
        let bytes = self.run_cli(
            work_dir,
            &["catalogue-status", "--problem", problem],
            Duration::from_secs(120),
        )?;
        let manifest: Value = serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)?;
        let active = manifest["gaps"].as_array().cloned().unwrap_or_default();
        Ok((manifest.clone(), manifest, active))
    }

    fn submit(&self, target: &DispatchTarget) -> SubmitOutcome {
        let dir = self.state_dir.join(&target.task_id);
        if !dir.is_dir() {
            return SubmitOutcome::ConfirmedAbsent {
                http_status: 400,
                retry_after_ms: None,
            };
        }
        match self.run_cli(
            &dir,
            &[
                "submit",
                "--model",
                &target.model,
                "--harness",
                &target.harness,
            ],
            Duration::from_secs(300),
        ) {
            Ok(bytes) => {
                let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
                    return SubmitOutcome::OutcomeUnknown;
                };
                if let Some(id) = v["submission_id"].as_str().filter(|s| !s.trim().is_empty()) {
                    SubmitOutcome::Accepted {
                        receipt_id: id.to_string(),
                        source_sha256: target.source_sha256.clone(),
                        run_id: v["run_id"].as_u64(),
                        version: v["version"].as_u64(),
                        total_points: v["points"].as_f64(),
                    }
                } else {
                    SubmitOutcome::OutcomeUnknown
                }
            }
            Err(_) => SubmitOutcome::OutcomeUnknown,
        }
    }

    fn query_status(&self, target: &DispatchTarget) -> QueryStatusOutcome {
        let dir = self.state_dir.join(&target.task_id);
        if !dir.is_dir() {
            return QueryStatusOutcome::NotFound;
        }
        let Ok(bytes) = self.run_cli(&dir, &["status", "--json"], Duration::from_secs(30)) else {
            return QueryStatusOutcome::Unavailable;
        };
        let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
            return QueryStatusOutcome::Unavailable;
        };
        match v["submission_id"].as_str().filter(|s| !s.trim().is_empty()) {
            Some(id) => QueryStatusOutcome::Found {
                receipt_id: id.to_string(),
                source_sha256: target.source_sha256.clone(),
                run_id: v["run_id"].as_u64(),
                version: v["version"].as_u64(),
                total_points: v["points"].as_f64(),
            },
            None if v["state"].as_str() == Some("working") => QueryStatusOutcome::NotFound,
            None => QueryStatusOutcome::Unavailable,
        }
    }
}
