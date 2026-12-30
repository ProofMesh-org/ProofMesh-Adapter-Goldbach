//! End-to-end cutover, crash-recovery, settlement/reversal (#949), and HTTP
//! security tests for `pm-goldbach-adapter`.
//!
//! All HTTP mocks implement ONLY real upstream contracts:
//! - ProofMesh Host: `/api/v4/projects/{project}`, `/work`, `/deliveries`,
//!   `/deliveries/{delivery}`, plus optional explicit settlement sink.
//! - Goldbach site: `/api/task?lemma=...` and HMAC-SHA256 signed
//!   `/api/internal/proofmesh/distributions`.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
    Json, Router,
};
use pm_goldbach_adapter::{
    adapter::{
        Adapter, AdapterError, DispatchGuardPhase, GatewayFact, ProjectGrant, SubmissionStatus,
    },
    config::RuntimeConfig,
    cutover_store::StoreError,
    goldbach_report::{
        apply_report_result, sign_headers, ApplyOutcome, ReportOutcome, Roster, DISTRIBUTIONS_PATH,
    },
    http_client::{
        parse_cli_rate_limit_hint, parse_retry_after_secs, BoxFuture, CatalogueBundle,
        DispatchGuardRequest, DispatchTarget, GatewayBridge, GoldbachSiteClient,
        ProofMeshHostClient, QueryStatusOutcome, SubmitOutcome, TransportError,
    },
    problem_pass::StagedProblemPass,
    runtime::{AdapterRuntime, RuntimeError, MAX_REPORT_ATTEMPTS},
    task_breaker::TaskFailureFacts,
};
use reqwest::Url;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use tokio::sync::{oneshot, Notify};

const HOST_TOKEN: &str = "pmt_host_only_secret_token_123456";
const REPORT_SECRET: &[u8] = b"hmac_distribution_secret_123456";
const SIGNER_UID: u64 = 9001;
const EVEN_CONTENT: &str = "theorem even_prime : True := True.intro";
const CRASH_CONTENT: &str = "theorem crash_gap : True := True.intro";
const MID_CONTENT: &str = "theorem mid : True := True.intro";

#[derive(Default)]
struct MockHostState {
    requests: usize,
    works: Vec<Value>,
    deliveries: Vec<Value>,
    work_overrides: HashMap<String, Value>,
    delivery_overrides: HashMap<String, Value>,
    change_after_read: Option<Value>,
    change_after_work_reads: Option<(usize, Value)>,
    change_after_guard: Option<Value>,
    fail_work_reads: usize,
    fail_work_after_guard: bool,
    active_guards: HashMap<String, Value>,
    /// Durable guard -> (project, work) binding, retained after release as a
    /// tombstone so repeated releases stay idempotent and wrong bindings fail.
    guard_bindings: HashMap<String, (String, String)>,
    guard_acquires: usize,
    guard_acquire_attempts: usize,
    guard_releases: usize,
    guard_release_replays: usize,
    guard_release_unknown: usize,
    invalid_guard_requests: usize,
    invalid_guard_releases: usize,
    fail_acquire_503: bool,
    acquire_wrong_guard_id: bool,
    acquire_inactive: bool,
    fail_guard_release: bool,
    fail_guard_release_work: Option<String>,
    fail_settlement_pushes: usize,
    hide_delivery_list: bool,
    roster: Vec<Value>,
    fail_roster: bool,
    settlement_events: Vec<Value>,
    settlement_token: Option<&'static str>,
    settlement_reply: Option<(StatusCode, Value)>,
    settlement_attempts: usize,
    settlement_reject_keys: HashMap<String, (StatusCode, Value)>,
    saw_bad_auth: bool,
}

fn content_digest(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

// Match the asymmetric v4 responses. Only detail carries the body and
// review note. Only the list supplies is_current and review_failure_class.
fn list_delivery(mut delivery: Value) -> Value {
    let fields = delivery.as_object_mut().unwrap();
    fields.remove("content");
    fields.remove("root");
    fields.remove("review_note");
    delivery
}

fn delivery_detail(mut delivery: Value) -> Value {
    let fields = delivery.as_object_mut().unwrap();
    fields.entry("lease_epoch").or_insert(json!(1));
    fields.entry("manifest_version").or_insert(json!("0.1.0"));
    fields.remove("is_current");
    fields.remove("review_failure_class");
    fields.remove("root");
    delivery
}

fn revision_delivery(work: &str, version: u64, class: Option<&str>) -> Value {
    json!({
        "project_id": "goldbach",
        "delivery_id": format!("del-{work}-{version}"),
        "work_id": work,
        "version": version,
        "bench_id": "lean4",
        "manifest_version": "0.1.0",
        "kind": "theorem",
        "author_id": "alice",
        "review_status": "needs_revision",
        "review_failure_class": class,
        "evidence_level": "l1_draft",
        "content_sha256": content_digest("draft"),
        "is_current": false,
        "verification_status": "unverified"
    })
}

fn accepted_delivery(
    project: &str,
    work: &str,
    delivery: &str,
    version: u64,
    content: &str,
) -> Value {
    json!({
        "project_id": project,
        "work_id": work,
        "delivery_id": delivery,
        "kind": "theorem",
        "version": version,
        "review_status": "accepted",
        "evidence_level": "l2_merged",
        "content_sha256": content_digest(content),
        "is_current": true,
        "content": content
    })
}

fn current_work(state: &MockHostState, project: &str, work: &str) -> Value {
    if let Some(override_value) = state.work_overrides.get(work) {
        return override_value.clone();
    }
    let delivery =
        state.deliveries.iter().rev().find(|d| {
            d["project_id"] == project && d["work_id"] == work && d["is_current"] == true
        });
    let version = delivery.and_then(|d| d["version"].as_u64()).unwrap_or(1);
    let delivery_id = delivery.and_then(|d| d["delivery_id"].as_str());
    json!({
        "project_id": project,
        "work_id": work,
        "work_version": version,
        "enabled": true, "lease_epoch": 1, "manifest_version":"0.1.0",
        "delivery_id": delivery_id,
        "status": "ACCEPTED",
        "bench_id": "lean4",
        "kind": "theorem",
        "manifest": {"delivery_kinds": {"theorem": {}}},
        "spec": {"task_id": work}
    })
}

/// Expected frozen batch identity for the distributions request endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ExpectedDistribution {
    desk: String,
    gap: String,
    submission_id: String,
    run_id: u64,
    version: u64,
    total: u64,
}

#[derive(Default)]
struct MockGoldbachState {
    verdict_status: String,
    awards: Vec<(u64, u64)>,
    distribution_calls: usize,
    force_429: bool,
    force_500: bool,
    force_oversized: bool,
    force_redirect: bool,
    saw_host_token_leak: bool,
    saw_invalid_hmac: bool,
    /// Optional exact frozen request identity to compare every POST against.
    expected_distribution: Option<ExpectedDistribution>,
    /// Most recent distributions request body (even if contract validation failed).
    last_distribution_body: Option<Value>,
    /// Every distributions request body that passed HMAC authentication.
    distribution_bodies: Vec<Value>,
    /// Contract violations observed on authenticated distributions requests.
    distribution_validation_errors: Vec<String>,
}

async fn spawn_router(app: Router) -> (String, oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    (format!("http://{addr}"), tx)
}

#[test]
fn retry_after_preserves_dates_and_rejects_malformed_deltas() {
    for (raw, expected) in [
        ("0", 1.0),
        ("+45", 45.0),
        ("000000000000000000000000007", 7.0),
        ("3601", 3600.0),
        ("18446744073709551615", 3600.0),
        ("Thu, 01 Jan 1970 00:02:30 GMT", 120.0),
        ("", 60.0),
        ("18446744073709551616oops", 60.0),
        (" 18446744073709551616 ", 3600.0),
    ] {
        assert_eq!(parse_retry_after_secs(raw, 30.0), expected, "{raw:?}");
    }
}

#[test]
fn retry_after_cli_caps_overflowing_digits() {
    assert_eq!(parse_cli_rate_limit_hint(b"429 Retry in 45s"), Some(45.0));
    assert_eq!(
        parse_cli_rate_limit_hint(b"429 Retry-After: unknown"),
        Some(60.0)
    );
    assert_eq!(
        parse_cli_rate_limit_hint(b"429 Retry-After: 18446744073709551616"),
        Some(3600.0)
    );
}

#[tokio::test]
async fn retry_after_caps_overflowing_host_header() {
    let app = Router::new().route(
        "/api/v4/projects/demo",
        get(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "18446744073709551616")],
            )
        }),
    );
    let (url, _shutdown) = spawn_router(app).await;
    let client = ProofMeshHostClient::new(Url::parse(&url).unwrap(), None).unwrap();
    let err = client.get_project("demo").await.unwrap_err();
    assert!(
        matches!(
            err,
            TransportError::RateLimited {
                retry_after_secs: 3600.0
            }
        ),
        "{err:?}"
    );
}

fn check_host_bearer(headers: &HeaderMap, state: &mut MockHostState) -> bool {
    check_expected_bearer(headers, state, HOST_TOKEN)
}

fn check_expected_bearer(headers: &HeaderMap, state: &mut MockHostState, expected: &str) -> bool {
    state.requests += 1;
    let ok = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        == Some(&format!("Bearer {expected}"));
    if !ok {
        state.saw_bad_auth = true;
    }
    ok
}

fn mock_host_router(state: Arc<Mutex<MockHostState>>) -> Router {
    Router::new()
        .route(
            "/api/v4/projects/{project}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path(project): Path<String>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    Json(json!({
                        "project_id": project,
                        "title": "Goldbach",
                        "visibility": "private",
                        "benches": []
                    }))
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>, headers: HeaderMap| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    Json(json!({"items": guard.works})).into_response()
                },
            )
            .post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let mut work = body.clone();
                    work["project_id"] = json!("goldbach");
                    work["work_version"] = json!(1);
                    work["lease_epoch"] = json!(0);
                    work["enabled"] = json!(true);
                    work["status"] = json!("ACCEPTED");
                    work["claimable"] = json!(false);
                    work["verification_status"] = json!("unverified");
                    guard.works.push(work);
                    Json(json!({"ok": true, "work_id": body["work_id"]})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work/{work}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((project, work)): Path<(String, String)>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if guard.fail_work_reads > 0 {
                        guard.fail_work_reads -= 1;
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    let snapshot = current_work(&guard, &project, &work);
                    if let Some((remaining, next)) = guard.change_after_work_reads.take() {
                        if remaining <= 1 {
                            if next["manifest_version"] != snapshot["manifest_version"] {
                                guard.deliveries[0]["manifest_version"] =
                                    next["manifest_version"].clone();
                            }
                            guard.work_overrides.insert(work.clone(), next);
                        } else {
                            guard.change_after_work_reads = Some((remaining - 1, next));
                        }
                    }
                    if let Some(next) = guard.change_after_read.take() {
                        // Rotate both snapshots together to exercise cross-read equality.
                        if next["manifest_version"] != snapshot["manifest_version"] {
                            guard.deliveries[0]["manifest_version"] =
                                next["manifest_version"].clone();
                        }
                        guard.work_overrides.insert(work, next);
                    }
                    Json(snapshot).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work/{work}/dispatch-guard",
            post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((project, work)): Path<(String, String)>,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    guard.guard_acquire_attempts += 1;
                    if guard.fail_acquire_503 {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    let id = body["guard_id"].as_str().unwrap_or_default().to_owned();
                    // A guard identity is a client-generated UUID. Reject
                    // malformed requests before any snapshot/binding check.
                    if uuid::Uuid::parse_str(&id).is_err() {
                        guard.invalid_guard_requests += 1;
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    let snapshot = current_work(&guard, &project, &work);
                    let current_delivery = guard.deliveries.iter().rev().find(|delivery| {
                        delivery["project_id"] == project
                            && delivery["work_id"] == work
                            && delivery["is_current"] == true
                    });
                    if snapshot["enabled"] != true
                        || snapshot["status"] != "ACCEPTED"
                        || body["delivery_id"] != snapshot["delivery_id"]
                        || body["work_version"] != snapshot["work_version"]
                        || body["lease_epoch"] != snapshot["lease_epoch"]
                        || body["manifest_version"] != snapshot["manifest_version"]
                        || body["bench_id"] != snapshot["bench_id"]
                        || body["kind"] != snapshot["kind"]
                        || current_delivery.is_none_or(|delivery| {
                            delivery["delivery_id"] != body["delivery_id"]
                                || delivery["content_sha256"] != body["content_sha256"]
                        })
                    {
                        return StatusCode::CONFLICT.into_response();
                    }
                    guard.guard_acquires += 1;
                    guard.active_guards.insert(id.clone(), body);
                    guard
                        .guard_bindings
                        .insert(id.clone(), (project.clone(), work.clone()));
                    if guard.fail_work_after_guard {
                        guard.fail_work_after_guard = false;
                        guard.fail_work_reads = guard.fail_work_reads.saturating_add(1);
                    }
                    if let Some(next) = guard.change_after_guard.take() {
                        if next["manifest_version"] != snapshot["manifest_version"] {
                            guard.deliveries[0]["manifest_version"] =
                                next["manifest_version"].clone();
                        }
                        guard.work_overrides.insert(work.clone(), next);
                    }
                    // Ambiguous success failures: the guard may exist even
                    // though the client cannot accept the response.
                    if guard.acquire_inactive {
                        return Json(json!({"guard_id": id, "active": false})).into_response();
                    }
                    if guard.acquire_wrong_guard_id {
                        return Json(json!({
                            "guard_id": format!("{id}-mismatch"),
                            "active": true
                        }))
                        .into_response();
                    }
                    Json(json!({"guard_id":id,"active":true})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work/{work}/dispatch-guard/release",
            post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((project, work)): Path<(String, String)>,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let id = body["guard_id"].as_str().unwrap_or_default().to_owned();
                    if id.is_empty() {
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    if guard.fail_guard_release
                        || guard.fail_guard_release_work.as_deref() == Some(work.as_str())
                    {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    match guard.guard_bindings.get(&id).cloned() {
                        Some((bound_project, bound_work)) => {
                            // Release is bound to the project/work that acquired
                            // the guard; a mismatched binding is never released.
                            if bound_project != project || bound_work != work {
                                guard.invalid_guard_releases += 1;
                                return StatusCode::CONFLICT.into_response();
                            }
                            guard.guard_releases += 1;
                            if guard.active_guards.remove(&id).is_none() {
                                // Repeated release of the tombstoned guard is
                                // idempotent and returns the same shape.
                                guard.guard_release_replays += 1;
                            }
                            Json(json!({"guard_id": id, "active": false})).into_response()
                        }
                        None => {
                            // Releasing a guard this mock never issued is
                            // idempotent success (already released / never
                            // created), matching Host tombstone semantics.
                            guard.guard_releases += 1;
                            guard.guard_release_unknown += 1;
                            Json(json!({"guard_id": id, "active": false})).into_response()
                        }
                    }
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/deliveries",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>, headers: HeaderMap| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let items: Vec<_> = if guard.hide_delivery_list {
                        vec![]
                    } else {
                        guard
                            .deliveries
                            .iter()
                            .cloned()
                            .map(list_delivery)
                            .collect()
                    };
                    Json(json!({"items": items})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/deliveries/{delivery}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((_project, delivery)): Path<(String, String)>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    match guard
                        .deliveries
                        .iter()
                        .find(|d| d["delivery_id"].as_str() == Some(delivery.as_str()))
                        .cloned()
                    {
                        Some(d) => Json(delivery_detail(
                            guard
                                .delivery_overrides
                                .get(&delivery)
                                .cloned()
                                .unwrap_or(d),
                        ))
                        .into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/roster",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path(project): Path<String>| async move {
                    let mut guard = st.lock().unwrap();
                    let expected = guard.settlement_token.unwrap_or(HOST_TOKEN);
                    if !check_expected_bearer(&headers, &mut guard, expected) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if guard.fail_roster {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    Json(json!({
                        "project_id": project,
                        "members": guard.roster
                    }))
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/settlements",
            post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    let expected = guard.settlement_token.unwrap_or(HOST_TOKEN);
                    guard.settlement_attempts += 1;
                    if !check_expected_bearer(&headers, &mut guard, expected) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if guard.fail_settlement_pushes > 0 {
                        guard.fail_settlement_pushes -= 1;
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    if ["idempotency_key", "subject"]
                        .iter()
                        .any(|field| body[field].as_str().is_none_or(|s| s.len() > 256))
                    {
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    if let Some(key) = body["idempotency_key"].as_str() {
                        if let Some((status, error)) = guard.settlement_reject_keys.get(key) {
                            return (*status, Json(error.clone())).into_response();
                        }
                    }
                    let prior = guard
                        .settlement_events
                        .iter()
                        .find(|event| event["idempotency_key"] == body["idempotency_key"]);
                    if prior.is_some_and(|event| event != &body) {
                        return StatusCode::CONFLICT.into_response();
                    }
                    let duplicate = prior.is_some();
                    let ack = json!({
                        "event_id": body["event_id"],
                        "idempotency_key": body["idempotency_key"],
                        "deduplicated": duplicate,
                    });
                    if !duplicate {
                        guard.settlement_events.push(body);
                    }
                    if let Some((status, reply)) = guard.settlement_reply.take() {
                        return (status, Json(reply)).into_response();
                    }
                    Json(ack).into_response()
                },
            ),
        )
        .with_state(state)
}

/// Contract validation for `POST /api/internal/proofmesh/distributions`.
///
/// This deliberately hardcodes the published contract (`contract_version = 1`)
/// instead of importing `REPORT_CONTRACT_VERSION`, so a constant/builder drift
/// makes the mock reject the request and fails the e2e test.
fn validate_distribution_request(
    headers: &HeaderMap,
    body: &Value,
    expected: Option<&ExpectedDistribution>,
) -> Result<(), String> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if media_type != "application/json" {
        return Err(format!(
            "Content-Type must be application/json, got {content_type:?}"
        ));
    }
    let object = body
        .as_object()
        .ok_or("request body is not a JSON object")?;
    let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
    keys.sort_unstable();
    let expected_keys = [
        "contract_version",
        "desk",
        "gap",
        "members",
        "run_id",
        "submission_id",
        "total",
        "version",
    ];
    if keys != expected_keys {
        return Err(format!(
            "request body keys drifted: got {keys:?}, expected {expected_keys:?}"
        ));
    }
    if object.get("contract_version").and_then(Value::as_u64) != Some(1) {
        return Err(format!(
            "contract_version must be 1, got {:?}",
            object.get("contract_version")
        ));
    }
    let desk = object
        .get("desk")
        .and_then(Value::as_str)
        .filter(|desk| !desk.is_empty() && !desk.contains(':'))
        .ok_or("desk must be a non-empty string without ':'")?;
    let gap = object
        .get("gap")
        .and_then(Value::as_str)
        .filter(|gap| !gap.trim().is_empty())
        .ok_or("gap must be a non-empty string")?;
    let submission_id = object
        .get("submission_id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or("submission_id must be a non-empty string")?;
    let run_id = object
        .get("run_id")
        .and_then(Value::as_u64)
        .filter(|run_id| *run_id > 0)
        .ok_or("run_id must be a positive integer")?;
    let version = object
        .get("version")
        .and_then(Value::as_u64)
        .filter(|version| *version > 0)
        .ok_or("version must be a positive integer")?;
    let total = object
        .get("total")
        .and_then(Value::as_u64)
        .filter(|total| *total > 0)
        .ok_or("total must be a positive integer in 1e-6 point units")?;
    let members = object
        .get("members")
        .and_then(Value::as_array)
        .filter(|members| !members.is_empty())
        .ok_or("members must be a non-empty array")?;
    let mut uids = std::collections::BTreeSet::new();
    let mut weight_sum: u128 = 0;
    for member in members {
        let member = member
            .as_object()
            .ok_or("each member must be a JSON object")?;
        let mut member_keys: Vec<&str> = member.keys().map(String::as_str).collect();
        member_keys.sort_unstable();
        if member_keys != ["login", "uid", "weight"] {
            return Err(format!(
                "member keys drifted: got {member_keys:?}, expected [\"login\", \"uid\", \"weight\"]"
            ));
        }
        let uid = member
            .get("uid")
            .and_then(Value::as_u64)
            .filter(|uid| *uid > 0)
            .ok_or("member uid must be a positive integer")?;
        if !uids.insert(uid) {
            return Err(format!("duplicate member uid {uid}"));
        }
        member
            .get("login")
            .and_then(Value::as_str)
            .filter(|login| !login.trim().is_empty())
            .ok_or("member login must be a non-empty string")?;
        let weight = member
            .get("weight")
            .and_then(Value::as_u64)
            .filter(|weight| *weight > 0)
            .ok_or("member weight must be a positive integer")?;
        weight_sum = weight_sum
            .checked_add(weight as u128)
            .ok_or("member weight sum overflow")?;
    }
    if weight_sum > total as u128 {
        return Err(format!(
            "member weight sum {weight_sum} exceeds total {total}"
        ));
    }
    if let Some(expected) = expected {
        if desk != expected.desk
            || gap != expected.gap
            || submission_id != expected.submission_id
            || run_id != expected.run_id
            || version != expected.version
            || total != expected.total
        {
            return Err(format!(
                "batch identity drift: got desk={desk} gap={gap} submission_id={submission_id} \
                 run_id={run_id} version={version} total={total}, expected {expected:?}"
            ));
        }
    }
    Ok(())
}

fn mock_goldbach_router(state: Arc<Mutex<MockGoldbachState>>) -> Router {
    Router::new()
        .route(
            "/api/task",
            get(
                |State(st): State<Arc<Mutex<MockGoldbachState>>>,
                 headers: HeaderMap,
                 Query(params): Query<HashMap<String, String>>| async move {
                    let mut guard = st.lock().unwrap();
                    if headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.contains(HOST_TOKEN))
                    {
                        guard.saw_host_token_leak = true;
                    }
                    if guard.force_redirect {
                        return Redirect::temporary("http://127.0.0.1/redirected").into_response();
                    }
                    let lemma = params.get("lemma").cloned().unwrap_or_default();
                    let status = if lemma == "L-retired-gap" {
                        "proved"
                    } else if lemma == "L-grace-gap" {
                        "grace_period"
                    } else {
                        "open"
                    };
                    Json(json!({
                        "id": lemma,
                        "status": status,
                        "proved": status == "proved",
                        "grace_period": status == "grace_period",
                        "module": "Conjectures.Goldbach.EvenPrime",
                        "file": "lean/Conjectures/Goldbach/EvenPrime.lean",
                        "statement": "True",
                        "imports": ["Mathlib"]
                    }))
                    .into_response()
                },
            ),
        )
        .route(
            DISTRIBUTIONS_PATH,
            post(
                |State(st): State<Arc<Mutex<MockGoldbachState>>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    let mut guard = st.lock().unwrap();
                    if headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.contains(HOST_TOKEN))
                    {
                        guard.saw_host_token_leak = true;
                    }
                    if guard.force_redirect {
                        return Redirect::temporary("http://127.0.0.1/redirected").into_response();
                    }
                    if guard.force_429 {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            [(header::RETRY_AFTER, "30")],
                            Json(json!({"error": "rate_limited"})),
                        )
                            .into_response();
                    }
                    if guard.force_500 {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({"error": "upstream_error"})),
                        )
                            .into_response();
                    }
                    if guard.force_oversized {
                        let big = "x".repeat(70 * 1024);
                        return (StatusCode::OK, big).into_response();
                    }

                    // Verify upstream X-PM-Uid / X-PM-Time / X-PM-Signature HMAC-SHA256.
                    let uid = headers
                        .get("x-pm-uid")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let time_str = headers
                        .get("x-pm-time")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let sig = headers
                        .get("x-pm-signature")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let body_str = std::str::from_utf8(&body).unwrap_or("");
                    let expected = time_str.parse::<u64>().ok().map(|t| {
                        sign_headers(REPORT_SECRET, "POST", DISTRIBUTIONS_PATH, t, body_str)
                    });
                    if uid != SIGNER_UID.to_string()
                        || expected.as_ref().map(|(_, s)| s.as_str()) != Some(sig)
                    {
                        guard.saw_invalid_hmac = true;
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    guard.distribution_calls += 1;

                    // Validate the authenticated request against the published
                    // distributions contract; reject drift with HTTP 400.
                    let parsed_body: Value = match serde_json::from_str(body_str) {
                        Ok(value) => value,
                        Err(error) => {
                            guard
                                .distribution_validation_errors
                                .push(format!("invalid JSON request body: {error}"));
                            return (
                                StatusCode::BAD_REQUEST,
                                Json(json!({"error": "invalid_distribution_request"})),
                            )
                                .into_response();
                        }
                    };
                    guard.last_distribution_body = Some(parsed_body.clone());
                    guard.distribution_bodies.push(parsed_body.clone());
                    let validation = validate_distribution_request(
                        &headers,
                        &parsed_body,
                        guard.expected_distribution.as_ref(),
                    );
                    if let Err(error) = validation {
                        guard.distribution_validation_errors.push(error);
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"error": "invalid_distribution_request"})),
                        )
                            .into_response();
                    }

                    let response: Response = match guard.verdict_status.as_str() {
                        "posted" => {
                            let awards: Vec<Value> = guard
                                .awards
                                .iter()
                                .map(|(u, p)| json!({"uid": u, "points": p}))
                                .collect();
                            Json(json!({"status": "posted", "awards": awards})).into_response()
                        }
                        "reversed" => Json(json!({"status": "reversed"})).into_response(),
                        "no_credit" => {
                            Json(json!({"status": "no_credit", "awards": []})).into_response()
                        }
                        _ => Json(json!({"status": "pending"})).into_response(),
                    };
                    response
                },
            ),
        )
        .with_state(state)
}

struct MockGatewayBridge {
    submit_mode: Mutex<SubmitOutcome>,
    query_mode: Mutex<QueryStatusOutcome>,
    catalogue_calls: AtomicUsize,
    submit_calls: AtomicUsize,
    query_calls: AtomicUsize,
}

impl MockGatewayBridge {
    fn new(submit_mode: SubmitOutcome, query_mode: QueryStatusOutcome) -> Self {
        Self {
            submit_mode: Mutex::new(submit_mode),
            query_mode: Mutex::new(query_mode),
            catalogue_calls: AtomicUsize::new(0),
            submit_calls: AtomicUsize::new(0),
            query_calls: AtomicUsize::new(0),
        }
    }
}

impl GatewayBridge for MockGatewayBridge {
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async move {
            self.catalogue_calls.fetch_add(1, Ordering::SeqCst);
            let rev = "0123456789abcdef0123456789abcdef01234567";
            let row = json!({
                "id": if problem=="erdos" {"L-erdos-test"} else {"L-even-prime"},
                "status": "open",
                "points": 5,
                "readiness": "ready"
            });
            let manifest = json!({
                "desk": problem,
                "catalogue_revision": rev,
                "gaps": [row.clone()]
            });
            let registry = json!({
                "catalogue_revision": rev,
                "gaps": []
            });
            Ok((manifest, registry, vec![row]))
        })
    }

    fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        Box::pin(async {
            self.submit_calls.fetch_add(1, Ordering::SeqCst);
            self.submit_mode.lock().unwrap().clone()
        })
    }

    fn query_status<'a>(
        &'a self,
        _target: &'a DispatchTarget,
    ) -> BoxFuture<'a, QueryStatusOutcome> {
        Box::pin(async {
            self.query_calls.fetch_add(1, Ordering::SeqCst);
            self.query_mode.lock().unwrap().clone()
        })
    }
}

struct PausedGatewayBridge {
    started: Arc<Notify>,
    resume: Arc<Notify>,
    calls: AtomicUsize,
}

impl GatewayBridge for PausedGatewayBridge {
    fn read_catalogue<'a>(
        &'a self,
        _problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async { Err(TransportError::Network) })
    }
    fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            self.resume.notified().await;
            SubmitOutcome::Accepted {
                receipt_id: "paused-submit-receipt".into(),
                source_sha256: content_digest(EVEN_CONTENT),
                run_id: Some(1),
                version: Some(1),
                total_points: Some(1.0),
            }
        })
    }
    fn query_status<'a>(
        &'a self,
        _target: &'a DispatchTarget,
    ) -> BoxFuture<'a, QueryStatusOutcome> {
        Box::pin(async { QueryStatusOutcome::Unavailable })
    }
}

fn test_config(db_path: std::path::PathBuf, host_url: &str, site_url: &str) -> RuntimeConfig {
    RuntimeConfig {
        db_path,
        proofmesh_base_url: Url::parse(host_url).unwrap(),
        proofmesh_token: Some(HOST_TOKEN.into()),
        settlement_token: None,
        settlement_sink_url: Some(
            Url::parse(&format!("{host_url}/api/v4/projects/goldbach/settlements")).unwrap(),
        ),
        goldbach_site: Url::parse(site_url).unwrap(),
        goldbach_token: None, // Explicitly unset: must NOT receive HOST_TOKEN!
        goldbach_cli: None,
        gateway_state_dir: None,
        report_secret: Some(REPORT_SECRET.to_vec()),
        report_signer_uid: Some(SIGNER_UID),
        project_id: "goldbach".into(),
        bench_id: "lean4".into(),
        manifest_version: "0.1.0".into(),
        work_kind: "theorem".into(),
        desk: "D1".into(),
        desks: vec!["goldbach".into()],
        goldbach_account: None,
        max_list_pages: pm_goldbach_adapter::config::DEFAULT_MAX_LIST_PAGES,
        writer_id: "adapter-1".into(),
        writer_epoch: 1,
        full_sync_interval_secs: 300.,
        priority_sync_interval_secs: 15.,
        import_max: 25,
        import_min_points: 1,
        daemon_interval_secs: 15,
        congestion_threshold_secs: 60.,
        breaker_false_threshold: 10,
        breaker_lease_threshold: 5,
        breaker_auto_pause: true,
    }
}

#[tokio::test]
async fn full_cutover_sync_dispatch_posted_reversed_corrected_and_host_push() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("adapter.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();

    // Seed cluster roster (alice=101, bob=102).
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-1".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    // 1. Two-tier sync: Full at 1000 imports `L-even-prime` via `POST /api/v4/projects/goldbach/work`,
    //    Priority runs at 1005 (does not duplicate work), then Idle at 1010!
    let sync1 = rt.sync_tick(&bridge, 1000.0).await.unwrap();
    assert_eq!(sync1["tier"], "full");
    assert_eq!(sync1["imported"], 1);
    assert_eq!(host_state.lock().unwrap().works.len(), 1);
    assert_eq!(
        host_state.lock().unwrap().works[0]["work_id"],
        "L-even-prime"
    );

    let sync2 = rt.sync_tick(&bridge, 1005.0).await.unwrap();
    assert_eq!(sync2["tier"], "priority");
    assert_eq!(host_state.lock().unwrap().works.len(), 1);

    let sync3 = rt.sync_tick(&bridge, 1010.0).await.unwrap();
    assert_eq!(sync3["state"], "idle");

    // 2. Host records an accepted `l2_merged` delivery using real `pm-data` schema (`review_status`).
    host_state.lock().unwrap().deliveries.push(json!({
        "project_id": "goldbach",
        "delivery_id": "del-1",
        "work_id": "L-even-prime",
        "version": 1,
        "bench_id": "lean4",
        "manifest_version": "0.1.0",
        "kind": "theorem",
        "author_id": "alice",
        "review_status": "accepted",
        "evidence_level": "l2_merged",
        "content_sha256": content_digest(EVEN_CONTENT),
        "is_current": true,
        "verification_status": "unverified",
        "content": EVEN_CONTENT
    }));
    let ingest = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingest["ingested"], 1);
    assert_eq!(ingest["rechecked"], 1);

    // Re-polling the exact same delivery list on a later tick must deduplicate cleanly
    // without EventIdConflict (stable event position stored in SQLite).
    let ingest_replay = rt.ingest_deliveries_tick(2_500).await.unwrap();
    assert_eq!(ingest_replay["ingested"], 0);
    assert_eq!(ingest_replay["rechecked"], 0);

    // 3. Reconcile & dispatch submits once with persist-before-send and stages pass.
    let dispatch = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(dispatch["sent"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    {
        let host = host_state.lock().unwrap();
        assert_eq!(host.guard_acquires, 1);
        assert_eq!(host.guard_releases, 1);
        assert!(host.active_guards.is_empty());
    }
    assert!(rt.store.load_staged_pass("D1", "R-1").unwrap().is_some());

    // 4. First settlement (`posted`): exact `{desk}:{submission_id}:settle:{member}` keys!
    let settle1 = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle1["applied"], 1);
    assert_eq!(settle1["host_events_pushed"], 2);
    let events1 = rt.store.list_ledger_events().unwrap();
    assert_eq!(events1.len(), 2);
    assert!(events1
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:alice" && (e.points - 3.0).abs() < 1e-9));
    assert!(events1
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:bob" && (e.points - 2.0).abs() < 1e-9));
    assert!(events1.iter().all(|e| e.host_pushed_at.is_some()));

    // Finalized batch is NOT re-polled on normal settle ticks.
    let calls_before = gb_state.lock().unwrap().distribution_calls;
    let settle_noop = rt.settle_tick(&[], 1110.0).await.unwrap();
    assert_eq!(settle_noop["applied"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, calls_before);

    // 5. Unbind `alice` from live roster, then Goldbach site reverses `R-1`.
    // Frozen UID attribution must preserve `alice`!
    rt.store
        .save_roster(&BTreeMap::from([("bob".into(), (102, "bob-gh".into()))]))
        .unwrap();
    gb_state.lock().unwrap().verdict_status = "reversed".into();

    let settle_rev = rt.settle_tick(&[("D1", "R-1")], 1200.0).await.unwrap();
    assert_eq!(settle_rev["reversed"], 1);
    assert_eq!(settle_rev["host_events_pushed"], 2);

    let events2 = rt.store.list_ledger_events().unwrap();
    assert_eq!(events2.len(), 4);
    let reversals: Vec<_> = events2.iter().filter(|e| e.source == "reversal").collect();
    assert_eq!(reversals.len(), 2);
    for rev in &reversals {
        let orig_id = rev.reversal_of.as_ref().unwrap();
        assert_eq!(rev.idempotency_key, format!("reversal:{orig_id}"));
    }
    let balances_after_rev = rt.store.member_balances().unwrap();
    assert!(balances_after_rev["alice"].abs() < 1e-9);
    assert!(balances_after_rev["bob"].abs() < 1e-9);

    // 6. Corrected `posted` after `reversed` allocates `:g2` (even with `alice` unbound!).
    {
        let mut g = gb_state.lock().unwrap();
        g.verdict_status = "posted".into();
        g.awards = vec![(101, 4), (102, 1)];
    }
    let settle_g2 = rt.settle_tick(&[("D1", "R-1")], 1300.0).await.unwrap();
    assert_eq!(settle_g2["applied"], 1);
    assert_eq!(settle_g2["host_events_pushed"], 2);
    let events3 = rt.store.list_ledger_events().unwrap();
    assert!(events3
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:alice:g2" && (e.points - 4.0).abs() < 1e-9));
    assert!(events3
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:bob:g2" && (e.points - 1.0).abs() < 1e-9));

    // Second reversal + second correction allocates `:g3` (no collision with `:g2`!).
    gb_state.lock().unwrap().verdict_status = "reversed".into();
    assert_eq!(
        rt.settle_tick(&[("D1", "R-1")], 1400.0).await.unwrap()["reversed"],
        1
    );
    {
        let mut g = gb_state.lock().unwrap();
        g.verdict_status = "posted".into();
        g.awards = vec![(101, 5), (102, 0)];
    }
    assert_eq!(
        rt.settle_tick(&[("D1", "R-1")], 1500.0).await.unwrap()["applied"],
        1
    );
    let events4 = rt.store.list_ledger_events().unwrap();
    assert!(events4
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:alice:g3" && (e.points - 5.0).abs() < 1e-9));
    let final_balances = rt.store.member_balances().unwrap();
    assert!((final_balances["alice"] - 5.0).abs() < 1e-9);
    assert!(final_balances["bob"].abs() < 1e-9);

    // 7. Desk isolation: `(D2, R-1)` is completely isolated from `(D1, R-1)`.
    let d2_roster: Roster = BTreeMap::from([("carol".into(), (101, "carol-gh".into()))]);
    let d2_pass = StagedProblemPass {
        receipt_key: "R-1".into(),
        task_id: "L-even-prime".into(),
        desk: Some("D2".into()),
        ratio_vector: BTreeMap::from([("carol".into(), 1.0)]),
        captured_at: 1500.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "carol".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&d2_pass, 1500.0).unwrap();
    apply_report_result(
        &rt.store,
        "D2",
        "R-1",
        &ReportOutcome::Posted {
            awards: vec![(101, 9)],
        },
        &d2_roster,
        1510.0,
    )
    .unwrap();
    let d2_events = rt.store.list_ledger_events().unwrap();
    assert!(d2_events
        .iter()
        .any(|e| e.idempotency_key == "D2:R-1:settle:carol" && (e.points - 9.0).abs() < 1e-9));

    // Security assertions: no token leaked to Goldbach site, all HMACs valid, all Host auth valid.
    assert!(!gb_state.lock().unwrap().saw_host_token_leak);
    assert!(!gb_state.lock().unwrap().saw_invalid_hmac);
    assert!(!host_state.lock().unwrap().saw_bad_auth);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 10);
}

#[tokio::test]
async fn crash_recovery_reconciles_dispatching_and_never_blind_retries() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![json!({
            "project_id": "goldbach",
            "delivery_id": "del-crash",
            "work_id": "L-crash-gap",
            "version": 1,
            "bench_id": "lean4",
            "manifest_version": "0.1.0",
            "kind": "theorem",
            "author_id": "alice",
            "review_status": "accepted",
            "evidence_level": "l2_merged",
            "content_sha256": content_digest(CRASH_CONTENT),
            "is_current": true,
            "verification_status": "unverified",
            "content": CRASH_CONTENT
        })],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("crash.sqlite3");

    // Run 1: ingest, recheck, and submit returning OutcomeUnknown (ambiguous timeout).
    let mut rt1 = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    rt1.ingest_deliveries_tick(1_000).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let r1 = rt1
        .reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    assert_eq!(r1["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);

    // Run 2 (still unavailable): MUST query status and NEVER re-POST!
    let r2 = rt1
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(r2["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);

    // Simulate SIGKILL mid-dispatch by restarting a brand-new AdapterRuntime from disk
    // while gateway now reports the receipt was actually registered remotely.
    drop(rt1);
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-recovered".into(),
        source_sha256: content_digest(CRASH_CONTENT),
        run_id: Some(9),
        version: Some(1),
        total_points: Some(3.0),
    };
    let mut rt2 = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let r3 = rt2
        .reconcile_and_dispatch_tick(&bridge, 4_000)
        .await
        .unwrap();
    assert_eq!(r3["reconciled"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1); // ZERO double submission!
    assert!(rt2
        .store
        .load_staged_pass("D1", "R-recovered")
        .unwrap()
        .is_some());

    // Also verify a raw `Dispatching` row left on disk after SIGKILL recovers cleanly.
    let sub_key = rt2.adapter.submissions.keys().next().unwrap().clone();
    assert_eq!(
        rt2.adapter.submissions[&sub_key].status,
        SubmissionStatus::Reconciled
    );
}

#[tokio::test]
async fn dispatching_crash_without_outcome_recovers_on_restart() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![json!({
            "project_id": "goldbach",
            "delivery_id": "del-mid",
            "work_id": "L-mid-crash",
            "version": 1,
            "bench_id": "lean4",
            "manifest_version": "0.1.0",
            "kind": "theorem",
            "author_id": "alice",
            "review_status": "accepted",
            "evidence_level": "l2_merged",
            "content_sha256": content_digest(MID_CONTENT),
            "is_current": true,
            "verification_status": "unverified",
            "content": MID_CONTENT
        })],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("midcrash.sqlite3");

    let mut rt1 = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let t0 = rt1.adapter.updated_at_ms + 1_000;
    rt1.ingest_deliveries_tick(t0).await.unwrap();
    let key = rt1.adapter.submissions.keys().next().unwrap().clone();
    rt1.adapter
        .record_fact(
            &rt1.writer,
            GatewayFact::DispatchStarted { key: key.clone() },
            t0 + 1_000,
        )
        .unwrap();
    rt1.adapter.persist(&rt1.writer, &db_path).unwrap();
    // Process dies here while status == Dispatching and official_receipt == None!
    drop(rt1);

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Found {
            receipt_id: "R-mid".into(),
            source_sha256: content_digest(MID_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(2.0),
        },
    );
    let mut rt2 = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let res = rt2
        .reconcile_and_dispatch_tick(&bridge, t0 + 2_000)
        .await
        .unwrap();
    assert_eq!(res["reconciled"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        rt2.adapter.submissions[&key].status,
        SubmissionStatus::Reconciled
    );
}

#[tokio::test]
async fn accepted_intents_require_current_root_and_stable_delivery_binding() {
    let content = "theorem bound : True := trivial";
    let mut expired = accepted_delivery("goldbach", "L-expired", "del-expired", 1, content);
    expired["is_current"] = json!(false);
    let non_root = accepted_delivery("goldbach", "L-non-root", "del-non-root", 1, content);
    let mut unknown = accepted_delivery("goldbach", "L-missing", "del-missing", 1, content);
    unknown.as_object_mut().unwrap().remove("is_current");
    let mut state = MockHostState {
        deliveries: vec![expired, non_root, unknown],
        ..Default::default()
    };
    let mut work = current_work(&state, "goldbach", "L-non-root");
    work["spec"]["task_id"] = json!("L-other-root");
    state.work_overrides.insert("L-non-root".into(), work);
    let host_state = Arc::new(Mutex::new(state));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("stale-accepted.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let stale = rt.ingest_deliveries_tick(1_000).await.unwrap();
    assert_eq!(stale["ingested"], 0);
    assert!(rt.adapter.submissions.is_empty());

    host_state.lock().unwrap().deliveries = vec![accepted_delivery(
        "goldbach",
        "L-bound",
        "del-bound",
        1,
        content,
    )];
    let ingested = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingested["ingested"], 1);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    host_state.lock().unwrap().work_overrides.insert(
        "L-bound".into(),
        json!({
            "project_id":"goldbach", "work_id":"L-bound", "work_version":2,
            "delivery_id":"del-replaced", "status":"ACCEPTED", "spec":{"task_id":"L-bound"}
        }),
    );
    assert_eq!(ingested["rechecked"], 1);
    drop(rt);
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let blocked = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(blocked["deferred"], 1);
    assert_eq!(blocked["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert!(rt.adapter.submissions.values().all(|s| s.attempts == 0));
}

#[tokio::test]
async fn auto_verified_work_waits_for_proof_and_respects_parent_revocation() {
    let mut delivery = accepted_delivery("goldbach", "L-proof", "del-proof", 1, EVEN_CONTENT);
    delivery["verification_status"] = json!("unverified");
    let mut state = MockHostState {
        deliveries: vec![delivery],
        ..Default::default()
    };
    let mut work = current_work(&state, "goldbach", "L-proof");
    work["manifest"]["delivery_kinds"]["theorem"] = json!({"auto_verify_capability":"lean4:l1"});
    work["verification_status"] = json!("unverified");
    state.work_overrides.insert("L-proof".into(), work);
    let host_state = Arc::new(Mutex::new(state));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(test_config(
        tmp.path().join("proof.db"),
        &host_url,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    let tick = rt.ingest_deliveries_tick(1_000).await.unwrap();
    assert_eq!(tick["ingested"], 1);
    assert_eq!(tick["rechecked"], 0);
    host_state.lock().unwrap().deliveries[0]["verification_status"] = json!("verified");
    assert_eq!(
        rt.ingest_deliveries_tick(2_000).await.unwrap()["rechecked"],
        0
    );
    host_state
        .lock()
        .unwrap()
        .work_overrides
        .get_mut("L-proof")
        .unwrap()["verification_status"] = json!("verified");
    assert_eq!(
        rt.ingest_deliveries_tick(3_000).await.unwrap()["rechecked"],
        1
    );

    // The per-work track is still granted. A dispatch-only tick must consult
    // the current parent grant even without another ingest pass.
    let now = rt.adapter.updated_at_ms + 1;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: false,
            },
            now,
        )
        .unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, now + 1)
            .await
            .unwrap()["deferred"],
        1
    );
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rt.adapter.submissions.values().next().unwrap().attempts, 0);

    // A new grant must neither rewrite the old event fingerprint nor revive
    // a submission that was authorized in the previous grant epoch.
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: true,
            },
            now + 2,
        )
        .unwrap();
    let replay = rt.ingest_deliveries_tick(now + 3).await.unwrap();
    assert_eq!(replay["ingested"], 0);
    rt.reconcile_and_dispatch_tick(&bridge, now + 4)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn uncertain_submission_queries_after_work_changes_even_after_restart() {
    let content = "theorem uncertain : True := trivial";
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-uncertain",
            "del-uncertain",
            1,
            content,
        )],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("uncertain-work-change.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    rt.ingest_deliveries_tick(1_000).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let first = rt
        .reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    drop(rt);

    host_state.lock().unwrap().work_overrides.insert(
        "L-uncertain".into(),
        json!({
            "project_id":"goldbach", "work_id":"L-uncertain", "work_version":2,
            "delivery_id":"del-new", "status":"ACCEPTED", "spec":{"task_id":"L-uncertain"}
        }),
    );
    let mut restarted = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let query = restarted
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(query["uncertain"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "old-receipt".into(),
        source_sha256: content_digest(content),
        run_id: Some(9),
        version: Some(1),
        total_points: Some(5.0),
    };
    let found = restarted
        .reconcile_and_dispatch_tick(&bridge, 4_000)
        .await
        .unwrap();
    assert_eq!(found["reconciled"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        bridge.submit_calls.load(Ordering::SeqCst),
        1,
        "uncertain submit was repeated"
    );
}

#[tokio::test]
async fn invalid_delivery_detail_binding_never_consumes_a_submit_attempt() {
    let content = "theorem detail_bound : True := trivial";
    for (case, replacement) in [
        ("content", json!("theorem altered : True := trivial")),
        ("delivery_id", json!("del-other")),
        ("project_id", json!("other-project")),
        ("work_id", json!("L-unrelated")),
        ("version", json!(2)),
        ("review_status", json!("needs_revision")),
    ] {
        let accepted = accepted_delivery("goldbach", "L-detail", "del-detail", 1, content);
        let mut detail = accepted.clone();
        detail[case] = replacement;
        let host_state = Arc::new(Mutex::new(MockHostState {
            deliveries: vec![accepted],
            delivery_overrides: HashMap::from([("del-detail".into(), detail)]),
            ..Default::default()
        }));
        let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
        let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
        let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join(format!("detail-{case}.sqlite3"));
        let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
        let tick = rt.ingest_deliveries_tick(1_000).await.unwrap();
        assert_eq!(tick["ingested"], 1);
        assert_eq!(tick["rechecked"], 0, "invalid detail passed for {case}");
        let bridge = MockGatewayBridge::new(
            SubmitOutcome::OutcomeUnknown,
            QueryStatusOutcome::Unavailable,
        );
        let result = rt
            .reconcile_and_dispatch_tick(&bridge, 2_000)
            .await
            .unwrap();
        assert_eq!(result["sent"], 0, "invalid detail passed for {case}");
        assert_eq!(
            bridge.submit_calls.load(Ordering::SeqCst),
            0,
            "submit called for {case}"
        );
        assert!(
            rt.adapter.submissions.values().all(|s| s.attempts == 0),
            "attempt consumed for {case}"
        );
    }
}

#[test]
fn settlement_rejects_invalid_desk_missing_uid_nocredit_conflicts_and_mutating_ledger() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("settlement.sqlite3"),
    )
    .unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "a".into())),
        ("bob".into(), (102, "b".into())),
    ]);

    // 1. Colon in desk is forbidden.
    assert!(matches!(
        apply_report_result(
            &store,
            "D:1",
            "R-1",
            &ReportOutcome::NoCredit,
            &roster,
            10.0
        ),
        Err(StoreError::Query(_))
    ));

    // Stage valid batch with frozen body naming both 101 and 102.
    let pass = StagedProblemPass {
        receipt_key: "R-1".into(),
        task_id: "L-a".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 1.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101},{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into()), (102, "bob".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();

    // 2. Omitting a requested UID is rejected.
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-1",
            &ReportOutcome::Posted {
                awards: vec![(101, 5)]
            },
            &roster,
            10.0
        ),
        Err(StoreError::Query(_))
    ));
    // 3. Naming an unrequested UID is rejected.
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-1",
            &ReportOutcome::Posted {
                awards: vec![(101, 3), (102, 2), (999, 1)]
            },
            &roster,
            10.0
        ),
        Err(StoreError::Query(_))
    ));
    // 4. Valid Posted succeeds, then NoCredit replay is rejected.
    apply_report_result(
        &store,
        "D1",
        "R-1",
        &ReportOutcome::Posted {
            awards: vec![(101, 3), (102, 2)],
        },
        &roster,
        10.0,
    )
    .unwrap();
    assert!(matches!(
        apply_report_result(&store, "D1", "R-1", &ReportOutcome::NoCredit, &roster, 11.0),
        Err(StoreError::Conflict(_))
    ));

    // 5. NoCredit batch rejects subsequent Posted or Reversed replay.
    let pass_nc = StagedProblemPass {
        receipt_key: "R-nc".into(),
        task_id: "L-b".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 2.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass_nc, 2.0).unwrap();
    apply_report_result(
        &store,
        "D1",
        "R-nc",
        &ReportOutcome::NoCredit,
        &roster,
        12.0,
    )
    .unwrap();
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-nc",
            &ReportOutcome::Posted {
                awards: vec![(101, 1)]
            },
            &roster,
            13.0
        ),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-nc",
            &ReportOutcome::Reversed,
            &roster,
            14.0
        ),
        Err(StoreError::Conflict(_))
    ));

    // 6. SQLite trigger enforces append-only score_ledger_events.
    let conn = rusqlite::Connection::open(store.path()).unwrap();
    assert!(conn.execute("DELETE FROM score_ledger_events", []).is_err());
    assert!(conn
        .execute("UPDATE score_ledger_events SET points = 999.0", [])
        .is_err());
}

#[tokio::test]
async fn http_guards_cap_oversized_block_redirects_and_honor_429_without_burning_attempts() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        force_429: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state.clone())).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("guards.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    rt.store
        .save_roster(&BTreeMap::from([("alice".into(), (101, "a".into()))]))
        .unwrap();
    let pass = StagedProblemPass {
        receipt_key: "R-guard".into(),
        task_id: "L-guard".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 1.0,
        gap: Some("L-guard".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&pass, 1.0).unwrap();

    // 429 must NOT burn report_attempts.
    let r429 = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(r429["rate_limited"], true);
    let after_429 = rt.store.load_staged_pass("D1", "R-guard").unwrap().unwrap();
    assert_eq!(after_429.report_attempts, 0);
    // Body was still frozen and persisted BEFORE the first send.
    assert!(after_429.frozen_request_body.is_some());

    // Oversized response (> 64 KiB) is rejected by streaming cap.
    {
        let mut g = gb_state.lock().unwrap();
        g.force_429 = false;
        g.force_oversized = true;
    }
    let err = rt
        .site
        .post_distribution(SIGNER_UID, REPORT_SECRET, 200, "{}")
        .await
        .unwrap_err();
    assert!(matches!(err, TransportError::ResponseTooLarge { .. }));

    // Redirect (302) is refused (not followed).
    {
        let mut g = gb_state.lock().unwrap();
        g.force_oversized = false;
        g.force_redirect = true;
    }
    let err = rt.site.fetch_task_detail("L-guard").await.unwrap_err();
    assert!(matches!(
        err,
        TransportError::HttpStatus { status: 307, .. }
    ));
}

#[tokio::test]
async fn congestion_and_breaker_persist_snapshots_to_sqlite() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        // Real ProofMesh v4 `/api/v4/projects/{project}/work` schema (no legacy `leaves_total` / `GOLDBACH_PROVED`).
        works: vec![
            json!({
                "project_id": "goldbach",
                "work_id": "L-stalled",
                "title": "Goldbach gap L-stalled",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 1,
                "lease_epoch": 0,
                "enabled": true,
                "status": "ACCEPTED",
                "claimable": false,
                "delivery_id": "del-stalled",
                "verification_status": "unverified"
            }),
            json!({
                "project_id": "goldbach",
                "work_id": "L-poison-host",
                "title": "Goldbach gap L-poison-host",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 1,
                "lease_epoch": 2,
                "enabled": true,
                "status": "LEASED",
                "claimable": false,
                "delivery_id": null,
                "verification_status": "unverified"
            }),
        ],
        deliveries: (1..=10)
            .map(|v| revision_delivery("L-poison-host", v, Some("STATEMENT_FALSE")))
            .collect(),
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("ops.sqlite3");
    let rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();

    let s1 = rt.congestion_tick(100.0).await.unwrap();
    assert!(s1.records.is_empty());
    let s2 = rt.congestion_tick(165.0).await.unwrap();
    assert_eq!(s2.records.len(), 1);
    assert_eq!(s2.records[0].task_id, "L-stalled");
    assert_eq!(s2.records[0].recommended_action, "adapter-dispatch");

    let b_host = rt.breaker_tick_from_host(190.0).await.unwrap();
    assert_eq!(b_host.alerts, ["L-poison-host"]);
    assert_eq!(b_host.paused_now, ["L-poison-host"]);

    let b1 = rt
        .breaker_tick(
            &[TaskFailureFacts {
                task_id: "L-poison".into(),
                false_count: 10,
                stuck_count: 1,
                active_leases: 5,
                reset_through: 0,
            }],
            200.0,
        )
        .unwrap();
    assert_eq!(b1.alerts, ["L-poison"]);
    assert_eq!(b1.paused_now, ["L-poison"]);
    assert_eq!(rt.store.load_breaker_snapshot().unwrap().records.len(), 1);
}

#[tokio::test]
async fn multi_gap_deliveries_at_version_one_do_not_collide_and_require_review_status() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![
            // Legacy `"status": "accepted"` WITHOUT `"review_status"` must be ignored.
            json!({
                "project_id": "goldbach",
                "delivery_id": "del-legacy-ignored",
                "work_id": "L-legacy",
                "version": 1,
                "status": "accepted",
                "evidence_level": "l2_merged",
                "content_sha256": content_digest("theorem legacy : True := trivial"),
                "content": "theorem legacy : True := trivial"
            }),
            // Two distinct gaps at version=1 in the SAME project must BOTH ingest & recheck cleanly.
            json!({
                "project_id": "goldbach",
                "delivery_id": "del-a-1", "kind": "theorem",
                "work_id": "L-gap-alpha",
                "version": 1,
                "review_status": "accepted",
                "evidence_level": "l2_merged",
                "content_sha256": content_digest("theorem alpha : True := trivial"),
                "is_current": true,
                "content": "theorem alpha : True := trivial"
            }),
            json!({
                "project_id": "goldbach",
                "delivery_id": "del-b-1", "kind": "theorem",
                "work_id": "L-gap-beta",
                "version": 1,
                "review_status": "accepted",
                "evidence_level": "l2_merged",
                "content_sha256": content_digest("theorem beta : True := trivial"),
                "is_current": true,
                "content": "theorem beta : True := trivial"
            }),
        ],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("multigap.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();

    let t0 = rt.adapter.updated_at_ms + 1_000;
    let res = rt.ingest_deliveries_tick(t0).await.unwrap();
    assert_eq!(res["ingested"], 2);
    assert_eq!(res["rechecked"], 2);
    assert_eq!(rt.adapter.submissions.len(), 2);
    assert!(rt
        .adapter
        .submissions
        .values()
        .all(|s| s.status == SubmissionStatus::Pending));

    // Version 2 of L-gap-alpha supersedes ONLY L-gap-alpha v1, leaving L-gap-beta Pending!
    host_state.lock().unwrap().deliveries.push(json!({
        "project_id": "goldbach",
        "delivery_id": "del-a-2", "kind": "theorem",
        "work_id": "L-gap-alpha",
        "version": 2,
        "review_status": "accepted",
        "evidence_level": "l2_merged",
        "content_sha256": content_digest("theorem alpha_v2 : True := trivial"),
        "is_current": true,
        "content": "theorem alpha_v2 : True := trivial"
    }));
    let res2 = rt.ingest_deliveries_tick(t0 + 1_000).await.unwrap();
    assert_eq!(res2["ingested"], 1);
    assert_eq!(res2["rechecked"], 1);
    let statuses: BTreeMap<String, SubmissionStatus> = rt
        .adapter
        .submissions
        .values()
        .map(|s| (s.delivery_id.clone(), s.status))
        .collect();
    assert_eq!(statuses["del-a-1"], SubmissionStatus::Superseded);
    assert_eq!(statuses["del-a-2"], SubmissionStatus::Pending);
    assert_eq!(statuses["del-b-1"], SubmissionStatus::Pending);

    // Self-healing test: even if `ingested_events` is wiped, `event_position` falls back to `receipts`
    // and re-polling does NOT wedge with EventIdConflict!
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute("DELETE FROM ingested_events", []).unwrap();
    drop(conn);
    let mut rt_reloaded = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let res3 = rt_reloaded
        .ingest_deliveries_tick(t0 + 2_000)
        .await
        .unwrap();
    assert_eq!(res3["ingested"], 0);
    assert_eq!(res3["rechecked"], 0);
}

#[tokio::test]
async fn settle_tick_isolates_poisoned_batch_and_still_settles_and_pushes_healthy_batches() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 5)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("poison_settle.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    // Batch 1 (`R-bad`) expects UIDs {101, 102}, so response awarding only {101} fails with StoreError::Query.
    let bad_pass = StagedProblemPass {
        receipt_key: "R-bad".into(),
        task_id: "L-bad".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 10.0,
        gap: Some("L-bad".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&bad_pass, 10.0).unwrap();

    // Batch 2 (`R-good`) expects only UID {101} and MUST still settle and push to Host!
    let good_pass = StagedProblemPass {
        receipt_key: "R-good".into(),
        task_id: "L-good".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 20.0,
        gap: Some("L-good".into()),
        run_id: Some(2),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&good_pass, 20.0).unwrap();

    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["errors"], 1);
    assert_eq!(out["applied"], 1);
    assert_eq!(out["host_events_pushed"], 1);

    let bad_after = rt.store.load_staged_pass("D1", "R-bad").unwrap().unwrap();
    assert_eq!(bad_after.report_attempts, 1);
    assert!(!bad_after.confirmed);
    let good_after = rt.store.load_staged_pass("D1", "R-good").unwrap().unwrap();
    assert!(good_after.confirmed);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 1);
}

#[test]
fn settlement_defensively_reverses_unreversed_ledger_before_resettle() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("defensive_rev.sqlite3");
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(&db_path).unwrap();
    let roster: Roster = BTreeMap::from([("alice".into(), (101, "a".into()))]);

    let pass = StagedProblemPass {
        receipt_key: "R-def".into(),
        task_id: "L-def".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 1.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();

    // First settle 10 points.
    apply_report_result(
        &store,
        "D1",
        "R-def",
        &ReportOutcome::Posted {
            awards: vec![(101, 10)],
        },
        &roster,
        10.0,
    )
    .unwrap();

    // Simulate a legacy/corrupted staging flag marked `reversed` WITHOUT ledger reversal rows.
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let mut legacy = store.load_staged_pass("D1", "R-def").unwrap().unwrap();
    legacy.confirmed_verdict = Some("reversed".into());
    conn.execute(
        "UPDATE staged_passes SET data_json=?1 WHERE desk='D1' AND receipt_key='R-def'",
        [serde_json::to_string(&legacy).unwrap()],
    )
    .unwrap();
    drop(conn);

    // Re-settling as 4 points MUST defensively reverse the 10-point row first, then book :g2 = 4.
    apply_report_result(
        &store,
        "D1",
        "R-def",
        &ReportOutcome::Posted {
            awards: vec![(101, 4)],
        },
        &roster,
        20.0,
    )
    .unwrap();
    let balances = store.member_balances().unwrap();
    assert!((balances["alice"] - 4.0).abs() < 1e-9);
    let events = store.list_ledger_events().unwrap();
    assert_eq!(events.iter().filter(|e| e.source == "reversal").count(), 1);
    assert!(events
        .iter()
        .any(|e| e.idempotency_key == "D1:R-def:settle:alice:g2" && (e.points - 4.0).abs() < 1e-9));
}

#[path = "cutover_e2e/priority_sync.rs"]
mod priority_sync;

#[tokio::test]
async fn priority_sync_updates_cache_and_full_sync_preserves_first_seen_history() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("sync_history.sqlite3");
    let mut cfg = test_config(db_path, &host_url, &site_url);
    // Defer detail checks to priority sync so full1 seeds `catalogue_cache` as listed
    // and priority sync verifies retirement + grace pause transitions.
    cfg.import_max = 0;
    let mut rt = AdapterRuntime::open(cfg).unwrap();

    struct MultiGapBridge;
    impl GatewayBridge for MultiGapBridge {
        fn read_catalogue<'a>(
            &'a self,
            _problem: &'a str,
        ) -> BoxFuture<'a, Result<(Value, Value, Vec<Value>), TransportError>> {
            Box::pin(async {
                let rev = "0123456789abcdef0123456789abcdef01234567";
                let rows = vec![
                    json!({"id": "L-retired-gap", "status": "open", "points": 5, "readiness": "ready"}),
                    json!({"id": "L-grace-gap", "status": "open", "points": 3, "readiness": "ready"}),
                ];
                let manifest = json!({"catalogue_revision": rev, "gaps": rows.clone()});
                let registry = json!({"catalogue_revision": rev, "gaps": []});
                Ok((manifest, registry, rows))
            })
        }
        fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            Box::pin(async { SubmitOutcome::OutcomeUnknown })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    let full1 = rt.sync_tick(&MultiGapBridge, 1000.0).await.unwrap();
    assert_eq!(full1["tier"], "full");
    let hist1 = rt.store.load_catalogue_history().unwrap();
    assert_eq!(hist1["first_seen"]["L-retired-gap"], json!(1000.0));

    // Priority sync parses Detail/ExternalState: retires L-retired-gap and pauses L-grace-gap!
    let prio = rt.sync_tick(&MultiGapBridge, 1020.0).await.unwrap();
    assert_eq!(prio["tier"], "priority");
    assert_eq!(prio["retirements"], 1);
    assert_eq!(prio["grace_pauses"], 1);
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-retired-gap"].listed);
    assert!(!cache["L-grace-gap"].listed);

    // Subsequent Full sync preserves the original `first_seen` timestamp from t=1000.0!
    let full2 = rt.sync_tick(&MultiGapBridge, 1400.0).await.unwrap();
    assert_eq!(full2["tier"], "full");
    let hist2 = rt.store.load_catalogue_history().unwrap();
    assert_eq!(hist2["first_seen"]["L-retired-gap"], json!(1000.0));

    // Also confirm ProofMeshHostClient refuses cross-origin settlement sink push!
    let client = ProofMeshHostClient::new(
        Url::parse("https://pm.example").unwrap(),
        Some(HOST_TOKEN.into()),
    )
    .unwrap();
    let cross_origin = Url::parse("https://evil.example/settlements").unwrap();
    let dummy_event = pm_goldbach_adapter::cutover_store::ScoreLedgerEvent {
        event_id: "e1".into(),
        source: "problem_pass".into(),
        member_id: "alice".into(),
        subject: "D1:R1".into(),
        points: 1.0,
        reversal_of: None,
        idempotency_key: "D1:R1:settle:alice".into(),
        created_at: 1.0,
        host_pushed_at: None,
    };
    assert!(matches!(
        client
            .push_settlement_event(&cross_origin, &dummy_event)
            .await,
        Err(TransportError::InvalidUrl)
    ));
}

#[tokio::test]
async fn rotation_before_recheck_persists_pause_without_rebinding() {
    let mut delivery = accepted_delivery("goldbach", "L-epoch", "del-epoch", 1, EVEN_CONTENT);
    delivery["content"] = json!("");
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![delivery],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("rotation.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    assert_eq!(
        rt.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::AwaitingRecheck
    );
    state.lock().unwrap().deliveries[0]["content"] = json!(EVEN_CONTENT);
    let now = rt.adapter.updated_at_ms + 1;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: true,
            },
            now,
        )
        .unwrap();
    rt.ingest_deliveries_tick(now + 1).await.unwrap();
    drop(rt);
    let mut rt = AdapterRuntime::open(config).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Paused);
    assert_eq!(sub.authorization_version, 1);
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 1,
                authorized: true,
            },
            now + 2,
        )
        .unwrap();
    assert_eq!(
        rt.ingest_deliveries_tick(now + 3).await.unwrap()["rechecked"],
        1
    );
}

#[tokio::test]
async fn dispatch_rejects_interleaved_host_changes_without_burning_attempts() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-race",
            "del-race",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("race.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    for (field, value) in [
        ("enabled", json!(false)),
        ("work_version", json!(2)),
        ("lease_epoch", json!(2)),
        ("manifest_version", json!("0.2.0")),
    ] {
        {
            let mut host = state.lock().unwrap();
            host.work_overrides.clear();
            let mut next = current_work(&host, "goldbach", "L-race");
            next[field] = value;
            host.change_after_read = Some(next);
        }
        assert_eq!(
            rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap()["deferred"],
            1
        );
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(state.lock().unwrap().guard_acquires, 0);
        drop(rt);
        rt = AdapterRuntime::open(config.clone()).unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::Pending);
        assert_eq!(sub.attempts, 0);
    }
    state.lock().unwrap().work_overrides.clear();
    state.lock().unwrap().deliveries[0]["manifest_version"] = json!("0.1.0");
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn single_desk_legacy_uppercase_desk_label_validates_and_syncs_goldbach() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("legacy_desk.sqlite3"), &host_url, &site_url);
    cfg.desk = "D1".into();
    cfg.desks = vec![];
    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.problems(), vec!["goldbach"]);

    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    let sync = rt.sync_tick(&bridge, 1000.0).await.unwrap();
    assert_eq!(sync["tier"], "full");
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert_eq!(cache["L-even-prime"].problem, "goldbach");
}

#[tokio::test]
async fn dispatch_guard_closes_change_after_final_read_window() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-race",
            "del-guard-race",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("guard-race.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut next = current_work(&state.lock().unwrap(), "goldbach", "L-guard-race");
    next["lease_epoch"] = json!(2);
    state.lock().unwrap().change_after_work_reads = Some((2, next));
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    let host = state.lock().unwrap();
    assert_eq!(host.guard_acquires, 0);
    assert_eq!(host.guard_releases, 1);
    assert!(host.active_guards.is_empty());
}

#[tokio::test]
async fn dispatch_guard_rechecks_after_acquisition_before_submit() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-after-acquire",
            "del-guard-after-acquire",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("guard-after-acquire.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut next = current_work(&state.lock().unwrap(), "goldbach", "L-guard-after-acquire");
    next["lease_epoch"] = json!(2);
    state.lock().unwrap().change_after_guard = Some(next);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    let host = state.lock().unwrap();
    assert_eq!(host.guard_acquires, 1);
    assert_eq!(host.guard_releases, 1);
    assert!(host.active_guards.is_empty());
}

#[tokio::test]
async fn guard_release_failure_recovers_without_resubmitting() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-release",
            "del-guard-release",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("guard-release.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "guard-release-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert!(rt
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_some());
    state.lock().unwrap().fail_guard_release = false;
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert!(
        sub.dispatch_guard_id.is_none(),
        "Acquiring recovery retained guard: status={:?}, phase={:?}, project={:?}, host_digest={:?}, releases={}",
        sub.status,
        sub.dispatch_guard_phase,
        sub.dispatch_guard_project_id,
        sub.dispatch_guard_host_digest,
        state.lock().unwrap().guard_releases,
    );
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn final_get_failure_and_release_failure_recovers_acquiring_on_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-final-get-failure",
            "del-final-get-failure",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        fail_work_after_guard: true,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("final-get-failure.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Dispatching);
    assert_eq!(
        submission.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    drop(rt);

    // Host is healthy again after the restart. Recovery releases the durable
    // guard and restores the pre-dispatch Pending state without dispatching in
    // the same tick.
    state.lock().unwrap().fail_guard_release = false;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    let submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    assert!(submission.dispatch_guard_id.is_none());
    assert!(submission.dispatch_guard_phase.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn final_state_mismatch_and_release_failure_recovers_acquiring_on_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-final-state-mismatch",
            "del-final-state-mismatch",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("final-state-mismatch.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut changed = current_work(&state.lock().unwrap(), "goldbach", "L-final-state-mismatch");
    changed["lease_epoch"] = json!(2);
    state.lock().unwrap().change_after_guard = Some(changed);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Dispatching);
    assert_eq!(
        submission.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    drop(rt);

    // Restore the authoritative Host snapshot before the recovery tick.
    {
        let mut host = state.lock().unwrap();
        host.fail_guard_release = false;
        host.work_overrides.clear();
    }
    let mut recovered = AdapterRuntime::open(config).unwrap();
    recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    let submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    assert!(submission.dispatch_guard_id.is_none());
    assert!(submission.dispatch_guard_phase.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn uncertain_gateway_outcome_keeps_guard_until_authoritative_query() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-unknown",
            "del-guard-unknown",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("guard-unknown.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    assert!(rt
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_some());

    // While the gateway cannot authoritatively answer, no release is sent.
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);

    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::NotFound;
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert!(rt
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_none());
}

#[track_caller]
fn assert_fenced<T>(result: Result<T, RuntimeError>) {
    assert!(matches!(
        result,
        Err(RuntimeError::Adapter(AdapterError::Fenced))
    ));
}

#[tokio::test]
async fn writer_takeover_fences_all_ticks_and_stops_the_old_daemon() {
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-pending",
            "del-1",
            1,
            EVEN_CONTENT,
        )],
        roster: vec![
            json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
            json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
        ],
        ..Default::default()
    }));
    let site = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let (site_url, _s) = spawn_router(mock_goldbach_router(site.clone())).await;
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-takeover".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("takeover.db"), &host_url, &site_url);
    let mut old = AdapterRuntime::open(config.clone()).unwrap();
    assert_eq!(old.ingest_deliveries_tick(1).await.unwrap()["ingested"], 1);

    // Keep the writer ID unchanged to verify that the epoch alone fences the old process.
    config.writer_epoch += 1;
    let mut current = AdapterRuntime::open(config).unwrap();
    let requests = host.lock().unwrap().requests;
    assert_fenced(old.ingest_deliveries_tick(2).await);
    assert_fenced(old.sync_tick(&bridge, 1000.0).await);
    assert_fenced(old.reconcile_and_dispatch_tick(&bridge, 2).await);
    assert_fenced(old.congestion_tick(1000.0).await);
    assert_fenced(old.breaker_tick_from_host(1000.0).await);
    assert_fenced(old.breaker_tick(&[], 1000.0));
    assert_fenced(
        tokio::time::timeout(std::time::Duration::from_secs(5), old.run_daemon(&bridge))
            .await
            .expect("a fenced daemon must exit on its first tick"),
    );
    assert_eq!(host.lock().unwrap().requests, requests);
    assert_eq!(bridge.catalogue_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);

    // Only the successor may import work and dispatch the inherited pending delivery.
    assert_eq!(
        current.sync_tick(&bridge, 1000.0).await.unwrap()["imported"],
        1
    );
    let sent = current
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(sent["sent"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    let requests = host.lock().unwrap().requests;
    assert_fenced(old.settle_tick(&[], 1100.0).await);
    assert_fenced(old.settle_tick(&[("D1", "R-takeover")], 1100.0).await);
    assert_eq!(host.lock().unwrap().requests, requests);
    assert_eq!(site.lock().unwrap().distribution_calls, 0);
    assert!(current.store.list_ledger_events().unwrap().is_empty());

    let settled = current.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settled["applied"], 1);
    assert_eq!(settled["host_events_pushed"], 2);
    assert_eq!(site.lock().unwrap().distribution_calls, 1);
    assert_eq!(host.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn second_runtime_reloads_after_database_dispatch_lock() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-two-runtimes",
            "del-two-runtimes",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("two-runtimes.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut first = AdapterRuntime::open(config.clone()).unwrap();
    first.ingest_deliveries_tick(1).await.unwrap();
    let mut second = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "two-runtime-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    first.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    second
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert!(second
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_none());
}

#[tokio::test]
async fn concurrent_runtime_cannot_release_an_inflight_guard() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-inflight-lock",
            "del-inflight-lock",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("inflight-lock.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut first = AdapterRuntime::open(config.clone()).unwrap();
    first.ingest_deliveries_tick(1).await.unwrap();
    let mut second = AdapterRuntime::open(config).unwrap();
    let bridge = Arc::new(PausedGatewayBridge {
        started: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let started = bridge.started.clone();
    let resume = bridge.resume.clone();
    let task =
        tokio::spawn(async move { first.reconcile_and_dispatch_tick(bridge.as_ref(), 2).await });
    started.notified().await;
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    let competing = second
        .reconcile_and_dispatch_tick(
            &MockGatewayBridge::new(
                SubmitOutcome::OutcomeUnknown,
                QueryStatusOutcome::Unavailable,
            ),
            3,
        )
        .await;
    assert!(matches!(competing, Err(RuntimeError::DispatchLock)));
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    resume.notify_one();
    task.await.unwrap().unwrap();
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn same_version_reauthorization_resumes_unchanged_track_after_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-resume",
            "del-resume",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("resume.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    assert_eq!(rt.ingest_deliveries_tick(1).await.unwrap()["rechecked"], 1);
    for authorized in [false, true] {
        if authorized {
            state.lock().unwrap().hide_delivery_list = true;
        }
        let now = rt.adapter.updated_at_ms + 1;
        rt.adapter
            .authorize_project(
                &rt.writer,
                ProjectGrant {
                    project_id: "goldbach".into(),
                    authorization_version: 1,
                    authorized,
                },
                now,
            )
            .unwrap();
        let tick = rt.ingest_deliveries_tick(now + 1).await.unwrap();
        assert_eq!(tick["rechecked"], u64::from(authorized));
        drop(rt);
        rt = AdapterRuntime::open(config.clone()).unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(
            sub.status,
            if authorized {
                SubmissionStatus::Pending
            } else {
                SubmissionStatus::Paused
            }
        );
        assert_eq!(sub.authorization_version, 1);
        assert_eq!(sub.attempts, 0);
    }
}

#[tokio::test]
async fn acquiring_guard_restart_restores_prior_status_attempt_budget_and_retry_time() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-acquiring-restart",
            "del-acquiring-restart",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("acquiring.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let key = rt.adapter.submissions.keys().next().unwrap().clone();
    let t0 = rt.adapter.updated_at_ms + 1000;
    {
        let sub = rt.adapter.submissions.get_mut(&key).unwrap();
        sub.status = SubmissionStatus::RetryScheduled;
        sub.attempts = 4;
        sub.next_retry_at_ms = Some(t0 + 100_000);
    }
    rt.adapter
        .record_fact(
            &rt.writer,
            GatewayFact::DispatchStarted { key: key.clone() },
            t0 + 1,
        )
        .unwrap();
    {
        let sub = rt.adapter.submissions.get_mut(&key).unwrap();
        sub.dispatch_guard_id = Some("guard-acquiring-crash".into());
        sub.dispatch_guard_work_id = Some("L-acquiring-restart".into());
        sub.dispatch_guard_project_id = Some("goldbach".into());
        let environment = format!(
            "{}|{}|{}",
            rt.host.identity_digest(),
            rt.config.goldbach_site,
            rt.config.desk
        );
        sub.dispatch_guard_host_digest =
            Some(format!("{:x}", Sha256::digest(environment.as_bytes())));
        sub.dispatch_guard_phase =
            Some(pm_goldbach_adapter::adapter::DispatchGuardPhase::Acquiring);
        sub.dispatch_prior_status = Some(SubmissionStatus::RetryScheduled);
        sub.dispatch_prior_attempts = Some(4);
        sub.dispatch_prior_next_retry_at_ms = Some(t0 + 100_000);
    }
    rt.adapter.persist(&rt.writer, &config.db_path).unwrap();
    drop(rt);

    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let summary = recovered
        .reconcile_and_dispatch_tick(&bridge, t0 + 2)
        .await
        .unwrap();
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
    assert_eq!(sub.attempts, 4);
    assert_eq!(sub.next_retry_at_ms, Some(t0 + 100_000));
    assert!(sub.dispatch_guard_id.is_none());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(summary["sent"], 0);
    assert_eq!(state.lock().unwrap().guard_releases, 1);
}

#[tokio::test]
async fn revoked_individual_track_stays_revoked_after_parent_project_regrant() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-track-revoke",
            "del-track-revoke",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("track-revoke.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let track_id = rt
        .adapter
        .projects
        .keys()
        .find(|id| *id != "goldbach")
        .unwrap()
        .clone();
    let auth_version = rt.adapter.projects[&track_id].authorization_version;
    let now = rt.adapter.updated_at_ms + 1000;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: track_id.clone(),
                authorization_version: auth_version + 1,
                authorized: false,
            },
            now,
        )
        .unwrap();

    for (index, authorized) in [false, true].into_iter().enumerate() {
        let tick_time = now + index as u64 * 10;
        state.lock().unwrap().hide_delivery_list = !authorized;
        rt.adapter
            .authorize_project(
                &rt.writer,
                ProjectGrant {
                    project_id: "goldbach".into(),
                    authorization_version: 1,
                    authorized,
                },
                tick_time + 1,
            )
            .unwrap();
        // Exercise both an empty list and a listed delivery row.
        let tick = rt.ingest_deliveries_tick(tick_time + 2).await.unwrap();
        assert_eq!(tick["rechecked"], 0);
        let track = &rt.adapter.projects[&track_id];
        assert!(!track.authorized);
        assert_eq!(track.authorization_version, auth_version + 1);
        assert!(rt
            .adapter
            .submissions
            .values()
            .all(|s| s.status == SubmissionStatus::Paused));
    }
}

#[tokio::test]
async fn stale_guard_from_other_project_or_host_is_never_released_or_reused() {
    let original = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-foreign-guard",
            "del-foreign-guard",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (old_url, _h) = spawn_router(mock_host_router(original.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("foreign-guard.db"),
        &old_url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "foreign-guard-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(original.lock().unwrap().active_guards.len(), 1);
    drop(rt);

    // A project change on the same Host and a Host change with the same
    // database must leave the stored guard untouched and never submit again.
    let other_host = Arc::new(Mutex::new(MockHostState::default()));
    let (new_url, _h2) = spawn_router(mock_host_router(other_host)).await;
    let mut other_project = test_config(config.db_path.clone(), &old_url, "http://127.0.0.1:1");
    other_project.project_id = "different-project".into();
    let mut other_host_config = test_config(config.db_path.clone(), &new_url, "http://127.0.0.1:1");
    other_host_config.project_id = "different-project".into();
    for mut changed in [other_project, other_host_config] {
        changed.settlement_sink_url = None;
        // A foreign destination is now rejected before any dispatch recovery.
        assert!(matches!(
            AdapterRuntime::open(changed),
            Err(RuntimeError::Store(StoreError::Conflict(_)))
        ));
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(original.lock().unwrap().active_guards.len(), 1);
        assert_eq!(original.lock().unwrap().guard_releases, 0);
        assert!(Adapter::load(&config.db_path)
            .unwrap()
            .submissions
            .values()
            .any(|sub| sub.dispatch_guard_id.is_some()));
    }
}

#[tokio::test]
async fn unknown_outcome_not_found_after_restart_retries_only_after_authoritative_absence() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unknown-absent",
            "del-unknown-absent",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(Arc::new(Mutex::new(
        MockGoldbachState::default(),
    ))))
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("unknown-absent.db"), &host_url, &site_url);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    let t0 = runtime.adapter.updated_at_ms + 1;
    runtime.ingest_deliveries_tick(t0).await.unwrap();

    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    let first = runtime
        .reconcile_and_dispatch_tick(&bridge, t0 + 1)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    drop(runtime);

    let mut recovered = AdapterRuntime::open(config).unwrap();
    let absent_at = recovered.adapter.updated_at_ms + 1;
    let absent = recovered
        .reconcile_and_dispatch_tick(&bridge, absent_at)
        .await
        .unwrap();
    let submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(absent["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(submission.status, SubmissionStatus::RetryScheduled);
    let retry_at = submission.next_retry_at_ms.unwrap();
    assert!((absent_at + 1_500..=absent_at + 2_500).contains(&retry_at));
    assert!(submission.dispatch_guard_id.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());

    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::Accepted {
        receipt_id: "unknown-absent-retry".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(2),
        version: Some(1),
        total_points: Some(1.0),
    };
    let before_due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at - 1)
        .await
        .unwrap();
    assert_eq!(before_due["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    let due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at)
        .await
        .unwrap();
    assert_eq!(due["sent"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        recovered
            .adapter
            .submissions
            .values()
            .next()
            .unwrap()
            .status,
        SubmissionStatus::Reconciled
    );
    assert!(recovered
        .store
        .load_staged_pass("D1", "unknown-absent-retry")
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn unknown_outcome_found_then_release_failure_recovers_without_resubmitting() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unknown-release",
            "del-unknown-release",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(Arc::new(Mutex::new(
        MockGoldbachState::default(),
    ))))
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("unknown-release.db"), &host_url, &site_url);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    let t0 = runtime.adapter.updated_at_ms + 1;
    runtime.ingest_deliveries_tick(t0).await.unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    runtime
        .reconcile_and_dispatch_tick(&bridge, t0 + 1)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);

    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "unknown-release-receipt".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(3),
        version: Some(1),
        total_points: Some(1.0),
    };
    assert!(runtime
        .reconcile_and_dispatch_tick(&bridge, t0 + 2)
        .await
        .is_err());
    let submission = runtime.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Reconciled);
    assert!(submission.dispatch_guard_id.is_some());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    assert!(runtime
        .store
        .load_staged_pass("D1", "unknown-release-receipt")
        .unwrap()
        .is_some());
    drop(runtime);

    let mut recovered = AdapterRuntime::open(config).unwrap();
    let recovered_submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(recovered_submission.status, SubmissionStatus::Reconciled);
    assert!(recovered_submission.dispatch_guard_id.is_some());
    assert!(recovered
        .store
        .load_staged_pass("D1", "unknown-release-receipt")
        .unwrap()
        .is_some());
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);

    state.lock().unwrap().fail_guard_release = false;
    recovered
        .reconcile_and_dispatch_tick(&bridge, t0 + 3)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert!(recovered
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn settlement_push_failure_after_local_commit_retries_after_restart_without_duplicate_ledger()
{
    let host_state = Arc::new(Mutex::new(MockHostState {
        fail_settlement_pushes: 2,
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("settlement-restart.db"),
        &host_url,
        &site_url,
    );
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime
        .store
        .save_roster(&BTreeMap::from([
            ("alice".into(), (101, "alice-gh".into())),
            ("bob".into(), (102, "bob-gh".into())),
        ]))
        .unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-settlement-restart".into(),
                task_id: "L-settlement-restart".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
                captured_at: 1.0,
                gap: Some("L-settlement-restart".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();

    let first = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(first["applied"], 1);
    assert_eq!(first["host_events_pushed"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    assert_eq!(runtime.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(runtime.store.unpushed_ledger_events().unwrap().len(), 2);
    drop(runtime);

    host_state.lock().unwrap().fail_settlement_pushes = 0;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let second = recovered.settle_tick(&[], 3.0).await.unwrap();
    assert_eq!(second["applied"], 0);
    assert_eq!(second["host_events_pushed"], 2);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    assert_eq!(recovered.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(recovered.store.unpushed_ledger_events().unwrap().len(), 0);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);

    let third = recovered.settle_tick(&[], 4.0).await.unwrap();
    assert_eq!(third["applied"], 0);
    assert_eq!(third["host_events_pushed"], 0);
    assert_eq!(recovered.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn staged_pass_insert_failure_does_not_commit_reconciled_checkpoint() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-stage-atomic",
            "del-stage-atomic",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("stage-atomic.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let db = rusqlite::Connection::open(&config.db_path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_staged_pass BEFORE INSERT ON staged_passes \
         BEGIN SELECT RAISE(ABORT, 'injected staged_pass failure'); END;",
    )
    .unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "stage-atomic-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert!(rt
        .store
        .load_staged_pass("D1", "stage-atomic-receipt")
        .unwrap()
        .is_none());
    let persisted = pm_goldbach_adapter::adapter::Adapter::load(&config.db_path).unwrap();
    let sub = persisted.submissions.values().next().unwrap();
    assert_ne!(sub.status, SubmissionStatus::Reconciled);
    assert!(sub.official_receipt.is_none());
}

#[tokio::test]
async fn missing_settlement_metadata_is_query_filled_without_resubmit() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-metadata-fill",
            "del-metadata-fill",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("metadata-fill.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "metadata-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(44),
            version: Some(1),
            total_points: None,
        },
        QueryStatusOutcome::Found {
            receipt_id: "wrong-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(999),
            version: Some(1),
            total_points: Some(6.0),
        },
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let pass = rt
        .store
        .load_staged_pass("D1", "metadata-receipt")
        .unwrap()
        .unwrap();
    assert_eq!(pass.run_id, Some(44));
    assert_eq!(pass.total_points, None);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    let unchanged = rt
        .store
        .load_staged_pass("D1", "metadata-receipt")
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.run_id, Some(44));
    assert_eq!(unchanged.total_points, None);
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "metadata-receipt".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: None,
        version: Some(1),
        total_points: Some(6.0),
    };
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    let filled = rt
        .store
        .load_staged_pass("D1", "metadata-receipt")
        .unwrap()
        .unwrap();
    assert_eq!(filled.run_id, Some(44));
    assert_eq!(filled.total_points, Some(6.0));
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn metadata_fill_repairs_zero_points_and_missing_version_but_protects_frozen_passes() {
    use pm_goldbach_adapter::problem_pass::StagedProblemPass;
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("metadata-store.db"),
    )
    .unwrap();
    let base = StagedProblemPass {
        receipt_key: "zero-points".into(),
        task_id: "L-meta".into(),
        desk: Some("D1".into()),
        run_id: Some(7),
        version: None,
        total_points: Some(0.0),
        ..Default::default()
    };
    assert!(store.stage_pass(&base, 1.0).unwrap());
    assert!(store
        .fill_staged_pass_metadata(
            "D1",
            "zero-points",
            "L-meta",
            Some(7),
            Some(3),
            Some(4.0),
            2.0
        )
        .unwrap());
    let repaired = store
        .load_staged_pass("D1", "zero-points")
        .unwrap()
        .unwrap();
    assert_eq!(repaired.run_id, Some(7));
    assert_eq!(repaired.version, Some(3));
    assert_eq!(repaired.total_points, Some(4.0));

    for (receipt, reported, frozen, confirmed) in [
        ("reported", true, None, false),
        ("frozen", false, Some("{}".to_string()), false),
        ("confirmed", false, None, true),
    ] {
        let pass = StagedProblemPass {
            receipt_key: receipt.into(),
            task_id: "L-meta".into(),
            desk: Some("D1".into()),
            total_points: Some(0.0),
            reported,
            frozen_request_body: frozen,
            confirmed,
            ..Default::default()
        };
        assert!(store.stage_pass(&pass, 3.0).unwrap());
        assert!(!store
            .fill_staged_pass_metadata("D1", receipt, "L-meta", Some(9), Some(3), Some(5.0), 4.0)
            .unwrap());
        assert_eq!(
            store.load_staged_pass("D1", receipt).unwrap().unwrap(),
            pass
        );
    }
}

#[tokio::test]
async fn live_upstream_contract_sync_imports_file_only_open_and_skips_refuted_and_proved() {
    struct LiveShapeBridge;
    impl GatewayBridge for LiveShapeBridge {
        fn read_catalogue<'a>(
            &'a self,
            problem: &'a str,
        ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
            Box::pin(async move {
                let rev = "944da691d2d02f918c8112399310a7a406da20d1";
                let gaps = if problem == "goldbach" {
                    vec![
                        json!({"id": "L-goldbach-proved-one", "generated": false, "proved": true, "statement_sha256": "a".repeat(64)}),
                        json!({"id": "L-goldbach-refuted-one", "generated": false, "proved": false, "statement_sha256": "b".repeat(64)}),
                        json!({"id": "L-goldbach-open-one", "generated": false, "proved": false, "statement_sha256": "c".repeat(64)}),
                    ]
                } else {
                    vec![
                        json!({"id": "L-erdos-open-one", "generated": false, "proved": false, "statement_sha256": "d".repeat(64)}),
                    ]
                };
                let manifest = json!({
                    "catalogue_revision": rev,
                    "desk": {"assignments": {"L-goldbach-cut-1": "working"}},
                    "gaps": gaps,
                });
                Ok((manifest.clone(), manifest, gaps))
            })
        }
        fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            Box::pin(async { SubmitOutcome::OutcomeUnknown })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;

    let fetched = Arc::new(Mutex::new(Vec::<String>::new()));
    let fetched_gb = fetched.clone();
    let fetched_er = fetched.clone();
    let live_site = Router::new()
        .route(
            "/api/task",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let fetched = fetched_gb.clone();
                async move {
                    let lemma = q.get("lemma").cloned().unwrap_or_default();
                    fetched.lock().unwrap().push(lemma.clone());
                    if lemma == "L-goldbach-refuted-one" {
                        Json(json!({
                            "id": lemma,
                            "proved": false,
                            "resolved": true,
                            "claims_closed": false,
                            "refutation": {"status": "verified", "pr": 0, "handle": "wutuo6"},
                            "points": null,
                            "file": "lean/Conjectures/Goldbach/RefutedOne.lean",
                            "statement": "True",
                            "imports": []
                        }))
                        .into_response()
                    } else {
                        Json(json!({
                            "id": lemma,
                            "proved": false,
                            "resolved": false,
                            "claims_closed": false,
                            "refutation": null,
                            "points": 13719,
                            "readiness": "ready",
                            "file": "lean/Conjectures/Goldbach/OpenOne.lean",
                            "statement": "True",
                            "imports": []
                        }))
                        .into_response()
                    }
                }
            }),
        )
        .route(
            "/problems/erdos/api/task",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let fetched = fetched_er.clone();
                async move {
                    let lemma = q.get("lemma").cloned().unwrap_or_default();
                    fetched.lock().unwrap().push(lemma.clone());
                    Json(json!({
                        "id": lemma,
                        "proved": false,
                        "resolved": false,
                        "claims_closed": false,
                        "refutation": null,
                        "points": 10170,
                        "readiness": "ready",
                        "file": "lean/Conjectures/Erdos/OpenOne.lean",
                        "statement": "True",
                        "imports": ["Mathlib"]
                    }))
                    .into_response()
                }
            }),
        );
    let (site_url, _site_stop) = spawn_router(live_site).await;

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        tmp.path().join("live-contract.sqlite3"),
        &host_url,
        &site_url,
    );
    cfg.desks = vec!["goldbach".into(), "erdos".into()];
    cfg.goldbach_account = Some("team".into());
    cfg.import_max = 10;
    cfg.import_min_points = 100;

    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let res = rt.sync_tick(&LiveShapeBridge, 1000.0).await.unwrap();
    assert_eq!(res["state"], "ok");
    assert_eq!(res["imported"], 2);
    assert_eq!(res["fetch_errors"], 0);
    assert_eq!(res["parse_errors"], 0);

    // Proved item was never fetched; refuted item was fetched once, delisted, and NOT imported.
    let seen = fetched.lock().unwrap().clone();
    assert!(!seen.contains(&"L-goldbach-proved-one".to_string()));
    assert!(seen.contains(&"L-goldbach-refuted-one".to_string()));

    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-goldbach-proved-one"].listed);
    assert!(!cache["L-goldbach-refuted-one"].listed);
    assert!(cache["L-goldbach-open-one"].listed);
    assert_eq!(cache["L-goldbach-open-one"].points, Some(13719));
    assert_eq!(
        cache["L-goldbach-open-one"]
            .gap
            .as_ref()
            .unwrap()
            .module_name,
        "Conjectures.Goldbach.OpenOne"
    );
    assert!(cache["L-erdos-open-one"].listed);
    assert_eq!(
        cache["L-erdos-open-one"].gap.as_ref().unwrap().module_name,
        "Conjectures.Erdos.OpenOne"
    );

    let host_works: Vec<String> = host_state
        .lock()
        .unwrap()
        .works
        .iter()
        .map(|w| w["work_id"].as_str().unwrap().to_string())
        .collect();
    assert!(host_works.contains(&"L-goldbach-open-one".to_string()));
    assert!(host_works.contains(&"L-erdos-open-one".to_string()));
    assert!(!host_works.contains(&"L-goldbach-refuted-one".to_string()));
    assert!(!host_works.contains(&"L-goldbach-proved-one".to_string()));
}

#[tokio::test]
async fn status_readonly_works_under_lock_and_uninitialized_db_while_ticks_serialize() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-status-lock",
            "del-status-lock",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state)).await;
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (site_url, _s) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let missing_dir = tmp.path().join("never-created");
    let uninit_cfg = test_config(missing_dir.join("adapter.sqlite3"), &host_url, &site_url);
    let uninit_status = AdapterRuntime::status_readonly(&uninit_cfg).unwrap();
    assert_eq!(uninit_status["db_initialized"], false);
    assert_eq!(uninit_status["project_id"], "goldbach");
    assert_eq!(uninit_status["desk"], "D1");
    assert!(!missing_dir.exists());

    let db_path = tmp.path().join("live.sqlite3");
    let config = test_config(db_path.clone(), &host_url, &site_url);
    let mut first = AdapterRuntime::open(config.clone()).unwrap();
    first.ingest_deliveries_tick(1).await.unwrap();
    let mut second = AdapterRuntime::open(config.clone()).unwrap();

    let bridge = Arc::new(PausedGatewayBridge {
        started: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let started = bridge.started.clone();
    let resume = bridge.resume.clone();
    let task =
        tokio::spawn(async move { first.reconcile_and_dispatch_tick(bridge.as_ref(), 2).await });
    started.notified().await;

    // Lock-free read-only status succeeds while DispatchLock is held by an in-flight tick!
    let live_status = AdapterRuntime::status_readonly(&config).unwrap();
    assert_eq!(live_status["db_initialized"], true);
    assert_eq!(live_status["submissions"], 1);

    // Every mutating/network tick fails fast with DispatchLock when another process holds it.
    let mut successor = config.clone();
    successor.writer_epoch += 1;
    assert!(matches!(
        AdapterRuntime::open(successor),
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.breaker_tick(&[], 100.0),
        Err(RuntimeError::DispatchLock)
    ));
    let dummy_bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    assert!(matches!(
        second.sync_tick(&dummy_bridge, 100.0).await,
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.settle_tick(&[], 100.0).await,
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.congestion_tick(100.0).await,
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.breaker_tick_from_host(100.0).await,
        Err(RuntimeError::DispatchLock)
    ));

    resume.notify_one();
    task.await.unwrap().unwrap();

    // After clean stop (rollback-journal, zero -shm file), status_readonly still succeeds.
    assert!(!db_path.with_extension("sqlite3-shm").exists());
    let after_stop = AdapterRuntime::status_readonly(&config).unwrap();
    assert_eq!(after_stop["db_initialized"], true);
    assert_eq!(after_stop["submissions"], 1);
}

#[test]
fn apply_report_result_commits_reported_atomically_and_cas_rejects_stale_version() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("cas-settle.sqlite3"),
    )
    .unwrap();
    let roster: Roster = BTreeMap::from([("alice".into(), (101, "alice-gh".into()))]);
    let pass = StagedProblemPass {
        receipt_key: "R-cas".into(),
        task_id: "L-cas".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 1.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();
    let loaded1 = store.load_staged_pass("D1", "R-cas").unwrap().unwrap();
    assert_eq!(loaded1.row_version, 1);

    apply_report_result(
        &store,
        "D1",
        "R-cas",
        &ReportOutcome::Posted {
            awards: vec![(101, 5)],
        },
        &roster,
        10.0,
    )
    .unwrap();
    let loaded2 = store.load_staged_pass("D1", "R-cas").unwrap().unwrap();
    assert!(loaded2.confirmed);
    assert!(loaded2.reported);
    assert!(!loaded2.report_stuck);
    assert_eq!(loaded2.row_version, 2);

    // Stale expected_version fails with StoreError::Conflict; current version succeeds.
    assert!(matches!(
        store.update_pass_transport("D1", "R-cas", 1, true, 1, false, None, None, 11.0),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .update_pass_transport("D1", "R-cas", 2, true, 1, false, None, None, 11.0)
            .unwrap(),
        Some(3)
    );
}

#[tokio::test]
async fn dispatch_guard_sends_evidence_level_and_releases_on_query_rejected() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-reject-guard",
            "del-reject-guard",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("reject-guard.sqlite3"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        let req = host.active_guards.values().next().unwrap();
        assert_eq!(req["evidence_level"], "l2_merged");
    }

    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Rejected {
        reason: "kernel_rejected".into(),
    };
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::FailedTerminal);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn multi_desk_checkout_waits_for_lease_then_submits_once_after_restart() {
    use pm_goldbach_adapter::{cutover_store::CachedGap, http_client::GoldbachCliBridge};
    use std::{fs, os::unix::fs::PermissionsExt, process::Command};

    let work = "L-local-lease";
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work,
            "del-local",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("local.db"), &url, "http://127.0.0.1:1");
    config.desks = vec!["goldbach".into(), "erdos".into()];
    config.goldbach_account = Some("synthetic-team".into());
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: "goldbach".into(),
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            listed: true,
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status":"open"}),
            updated_at: 1.0,
        }])
        .unwrap();
    let state_dir = tmp.path().join("state");
    fs::create_dir(&state_dir).unwrap();
    let repo = state_dir.join(work);
    let calls = repo.join("calls");
    let cli = tmp.path().join("fake-cli");
    fs::write(&cli, r#"#!/bin/sh
echo "$1" >> calls
test "$1" = submit || exit 1
echo '{"verdict":"ACCEPTED","gap":"L-local-lease","submission_id":"local-receipt","run_id":1,"version":1,"points":5}'
"#).unwrap();
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o755)).unwrap();
    let bridge = GoldbachCliBridge::new(cli, state_dir, config.goldbach_site.clone())
        .unwrap()
        .with_strict_desk(true);
    rt.ingest_deliveries_tick(1).await.unwrap();
    for (ts, reason) in [(2, "checkout_unmounted"), (3, "lease_mismatch")] {
        if ts == 3 {
            fs::create_dir(&repo).unwrap();
        }
        let result = rt.reconcile_and_dispatch_tick(&bridge, ts).await.unwrap();
        assert_eq!(result["deferred"], 1);
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::Pending);
        assert_eq!(sub.last_error.as_deref(), Some(reason));
        assert_eq!(sub.attempts, 0);
        assert_eq!(state.lock().unwrap().guard_acquire_attempts, 0);
        assert!(!calls.exists());
    }

    // The lease is now valid, but persisting attempt provenance still fails
    // after the guard is acquired. No CLI call may escape this checkpoint.
    fs::create_dir_all(repo.join("lean/Goldbach")).unwrap();
    assert!(Command::new("git")
        .args(["init", "-q"])
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());
    fs::write(
        repo.join(".git/goldbach-lease.json"),
        json!({
            "problem":"goldbach", "handle":"synthetic-team",
            "gap":{"id":work, "file":"lean/Goldbach/Synthetic.lean"}
        })
        .to_string(),
    )
    .unwrap();
    let blocked = repo.join(".git/pm-dispatch-attempt.json");
    fs::create_dir(&blocked).unwrap();
    let result = rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(result["uncertain"], 0);
    assert!(!calls.exists());
    assert_eq!(state.lock().unwrap().guard_releases, 1);
    drop(rt);

    fs::remove_dir(blocked).unwrap();
    let mut rt = AdapterRuntime::open(config).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert_eq!(sub.last_error.as_deref(), Some("attempt_write_failed"));
    assert!(sub.dispatch_guard_id.is_none());
    rt.ingest_deliveries_tick(5).await.unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 6).await.unwrap()["sent"],
        1
    );
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 7).await.unwrap()["sent"],
        0
    );
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert_eq!(sub.attempts, 1);
    assert!(sub.last_error.is_none());
    assert_eq!(fs::read_to_string(calls).unwrap(), "submit\n");
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn local_deferral_recovers_retry_budget_after_release_failure_but_remote_409_is_terminal() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-retry",
            "del-retry",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("retry.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::ConfirmedAbsent {
            http_status: 503,
            retry_after_ms: None,
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let due = rt
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .next_retry_at_ms
        .unwrap();
    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::LocalPreconditionFailed {
        reason: "lease_mismatch",
    };
    state.lock().unwrap().fail_guard_release = true;
    let result = rt.reconcile_and_dispatch_tick(&bridge, due).await.unwrap();
    assert_eq!(result["deferred"], 1);
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert_eq!(
        sub.dispatch_prior_status,
        Some(SubmissionStatus::RetryScheduled)
    );
    assert_eq!(sub.dispatch_prior_attempts, Some(1));
    assert_eq!(sub.dispatch_prior_next_retry_at_ms, Some(due));
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    drop(rt);

    state.lock().unwrap().fail_guard_release = false;
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, due + 1)
        .await
        .unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
    assert_eq!(sub.attempts, 1);
    assert_eq!(sub.next_retry_at_ms, Some(due));
    assert_eq!(sub.last_error.as_deref(), Some("lease_mismatch"));
    assert!(sub.dispatch_guard_id.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 2);

    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::ConfirmedAbsent {
        http_status: 409,
        retry_after_ms: None,
    };
    rt.reconcile_and_dispatch_tick(&bridge, due + 2)
        .await
        .unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, due + 3)
        .await
        .unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::FailedTerminal);
    assert_eq!(sub.attempts, 2);
    assert_eq!(sub.last_error.as_deref(), Some("terminal_http_409"));
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 3);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn v4_unmounted_checkout_defers_pre_guard_and_release_error_does_not_starve_peers() {
    struct SelectiveCheckoutBridge;
    impl GatewayBridge for SelectiveCheckoutBridge {
        fn read_catalogue<'a>(
            &'a self,
            _problem: &'a str,
        ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
            Box::pin(async { Err(TransportError::Network) })
        }
        fn checkout_ready(&self, task_id: &str) -> bool {
            task_id != "L-unmounted-v4"
        }
        fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            let receipt = format!("rcpt-{}", target.task_id);
            let sha = target.source_sha256.clone();
            let ver = target.merge_version;
            Box::pin(async move {
                SubmitOutcome::Accepted {
                    receipt_id: receipt,
                    source_sha256: sha,
                    run_id: Some(1),
                    version: Some(ver),
                    total_points: Some(2.0),
                }
            })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    // 1. Default v4 mode defers unmounted checkout BEFORE acquiring a Host dispatch guard.
    let state1 = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unmounted-v4",
            "del-unmounted-v4",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url1, _h1) = spawn_router(mock_host_router(state1.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt1 = AdapterRuntime::open(test_config(
        tmp.path().join("unmounted-v4.sqlite3"),
        &url1,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt1.ingest_deliveries_tick(1).await.unwrap();
    let bridge = SelectiveCheckoutBridge;
    let res1 = rt1.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(res1["deferred"], 1);
    assert_eq!(state1.lock().unwrap().guard_acquires, 0);
    assert_eq!(
        rt1.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::Pending
    );

    // 2. Failing guard release on submission A does not starve submission B in the same tick.
    let state2 = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![
            accepted_delivery("goldbach", "L-peer-a", "del-peer-a", 1, EVEN_CONTENT),
            accepted_delivery("goldbach", "L-peer-b", "del-peer-b", 1, CRASH_CONTENT),
        ],
        fail_guard_release_work: Some("L-peer-a".into()),
        ..Default::default()
    }));
    let (url2, _h2) = spawn_router(mock_host_router(state2.clone())).await;
    let mut rt2 = AdapterRuntime::open(test_config(
        tmp.path().join("peer-release.sqlite3"),
        &url2,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt2.ingest_deliveries_tick(1).await.unwrap();
    // Tick returns Err because L-peer-a release failed, yet L-peer-b completed & released cleanly!
    let res2 = rt2.reconcile_and_dispatch_tick(&bridge, 2).await;
    assert!(res2.is_err());
    let sub_a = rt2
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-peer-a")
        .unwrap();
    let sub_b = rt2
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-peer-b")
        .unwrap();
    assert_eq!(sub_a.status, SubmissionStatus::Reconciled);
    assert!(sub_a.dispatch_guard_id.is_some());
    assert_eq!(sub_b.status, SubmissionStatus::Reconciled);
    assert!(sub_b.dispatch_guard_id.is_none());
}

#[tokio::test]
async fn pagination_truncation_fails_loud_across_ingest_sync_congestion_and_breaker() {
    let truncate_work = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let truncate_deliveries = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let tw = truncate_work.clone();
    let td = truncate_deliveries.clone();

    let paginated_host = Router::new()
        .route(
            "/api/v4/projects/{project}",
            get(|| async { Json(json!({"project_id": "goldbach", "benches": []})) }),
        )
        .route(
            "/api/v4/projects/{project}/work",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let tw = tw.clone();
                async move {
                    let page_idx: usize = q
                        .get("after")
                        .and_then(|s| s.strip_prefix("w-"))
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0)
                        + 1;
                    let next = if tw.load(Ordering::SeqCst) {
                        json!(format!("w-{page_idx}"))
                    } else {
                        Value::Null
                    };
                    Json(json!({
                        "items": [{
                            "work_id": format!("L-gap-{page_idx}"),
                            "status": "OPEN"
                        }],
                        "next_after": next
                    }))
                }
            }),
        )
        .route(
            "/api/v4/projects/{project}/deliveries",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let td = td.clone();
                async move {
                    let page_idx: usize = q
                        .get("after")
                        .and_then(|s| s.strip_prefix("d-"))
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0)
                        + 1;
                    let next = if td.load(Ordering::SeqCst) {
                        json!(format!("d-{page_idx}"))
                    } else {
                        Value::Null
                    };
                    Json(json!({
                        "items": [{
                            "delivery_id": format!("del-{page_idx}"),
                            "work_id": "L-gap-1",
                            "review_status": "pending"
                        }],
                        "next_after": next
                    }))
                }
            }),
        );
    let (host_url, _h) = spawn_router(paginated_host).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        tmp.path().join("pagination.sqlite3"),
        &host_url,
        "http://127.0.0.1:1",
    );
    cfg.max_list_pages = 2;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    assert!(matches!(
        rt.ingest_deliveries_tick(10).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_deliveries",
            max_pages: 2
        })
    ));
    assert!(matches!(
        rt.sync_tick(&bridge, 1000.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages: 2
        })
    ));
    assert!(matches!(
        rt.congestion_tick(100.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages: 2
        })
    ));
    assert!(matches!(
        rt.breaker_tick_from_host(100.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages: 2
        })
    ));

    // When list_work finishes cleanly but list_deliveries truncates, breaker still fails loud!
    truncate_work.store(false, Ordering::SeqCst);
    assert!(matches!(
        rt.breaker_tick_from_host(100.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_deliveries",
            max_pages: 2
        })
    ));

    // When both terminate cleanly with next_after=null, all ticks succeed.
    truncate_deliveries.store(false, Ordering::SeqCst);
    assert!(rt.ingest_deliveries_tick(20).await.is_ok());
    assert!(rt.congestion_tick(110.0).await.is_ok());
    assert!(rt.breaker_tick_from_host(110.0).await.is_ok());
}

#[path = "regression/congestion_scan.rs"]
mod congestion_scan;

fn archive_bulk_terminal_submissions(rt: &mut AdapterRuntime, template_key: &str, count: u64) {
    let template = rt.adapter.submissions[template_key].clone();
    let base_ms = rt.adapter.updated_at_ms.max(10);
    for i in 1..=count {
        let mut sub = template.clone();
        let ts = base_ms + i;
        sub.project_id = format!("goldbach:L-bulk-{i}");
        sub.delivery_id = format!("del-bulk-{i}");
        sub.key = format!("goldbach:L-bulk-{i}|del-bulk-{i}|v1");
        sub.origin_event_id = format!("ev:del-bulk-{i}:1:delivery.accepted");
        if let Some(receipt) = sub.official_receipt.as_mut() {
            receipt.receipt_id = format!("R-bulk-{i}");
            receipt.observed_at_ms = ts;
        }
        sub.created_at_ms = ts;
        sub.updated_at_ms = ts;
        rt.adapter.submissions.insert(sub.key.clone(), sub);
    }
    rt.adapter.updated_at_ms = base_ms + count + 1;
    rt.adapter.persist(&rt.writer, &rt.config.db_path).unwrap();
}

#[tokio::test]
async fn archived_reconciled_work_is_not_flagged_as_congested() {
    let state = Arc::new(Mutex::new(MockHostState {
        works: vec![
            json!({
                "project_id": "goldbach",
                "work_id": "L-archived-ok",
                "kind": "theorem",
                "status": "ACCEPTED",
                "delivery_id": "del-archived-ok",
                "verification_status": "unverified"
            }),
            json!({
                "project_id": "goldbach",
                "work_id": "L-still-stalled",
                "kind": "theorem",
                "status": "ACCEPTED",
                "delivery_id": "del-still-stalled",
                "verification_status": "unverified"
            }),
        ],
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-archived-ok",
            "del-archived-ok",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(
        tmp.path().join("archived-congestion.sqlite3"),
        &host_url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-archived-ok".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let archived_key = rt.adapter.submissions.keys().next().unwrap().clone();
    // Confirm the staged pass so `L-archived-ok` becomes eligible for archival.
    let empty_roster = Roster::new();
    apply_report_result(
        &rt.store,
        "D1",
        "R-archived-ok",
        &ReportOutcome::NoCredit,
        &empty_roster,
        10.0,
    )
    .unwrap();
    archive_bulk_terminal_submissions(&mut rt, &archived_key, 520);
    assert!(!rt.adapter.submissions.contains_key(&archived_key));
    assert_eq!(rt.adapter.submissions.len(), 500);

    let s1 = rt.congestion_tick(100.0).await.unwrap();
    assert!(s1.records.is_empty());
    let s2 = rt.congestion_tick(200.0).await.unwrap();
    assert_eq!(s2.records.len(), 1);
    assert_eq!(s2.records[0].task_id, "L-still-stalled");
    assert_eq!(s2.records[0].recommended_action, "adapter-dispatch");
}

#[tokio::test]
async fn archived_submission_survives_auth_version_rotation_on_ingest() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-archived-auth",
            "del-archived-auth",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(
        tmp.path().join("archived-auth-rotate.sqlite3"),
        &host_url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-archived-auth".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let archived_key = rt.adapter.submissions.keys().next().unwrap().clone();
    let empty_roster = Roster::new();
    apply_report_result(
        &rt.store,
        "D1",
        "R-archived-auth",
        &ReportOutcome::NoCredit,
        &empty_roster,
        10.0,
    )
    .unwrap();
    archive_bulk_terminal_submissions(&mut rt, &archived_key, 520);
    assert!(!rt.adapter.submissions.contains_key(&archived_key));

    // Rotate authorization_version from 1 -> 2 on both parent project and track.
    let rotate_ms = rt.adapter.updated_at_ms + 10;
    for pid in ["goldbach", "goldbach:L-archived-auth"] {
        rt.adapter
            .authorize_project(
                &rt.writer,
                ProjectGrant {
                    project_id: pid.into(),
                    authorization_version: 2,
                    authorized: true,
                },
                rotate_ms,
            )
            .unwrap();
    }
    rt.adapter.persist(&rt.writer, &rt.config.db_path).unwrap();

    // Also add a fresh epoch-2 delivery alongside the archived epoch-1 delivery.
    state.lock().unwrap().deliveries.push(accepted_delivery(
        "goldbach",
        "L-after-rotate",
        "del-after-rotate",
        1,
        CRASH_CONTENT,
    ));

    // Re-ingesting the archived delivery must recover its epoch-1 grant from
    // `submissions_archive` instead of failing with `EventIdConflict`.
    let replay = rt.ingest_deliveries_tick(rotate_ms + 10).await.unwrap();
    assert_eq!(replay["ingested"], 1);
    let fresh = rt
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-after-rotate")
        .unwrap();
    assert_eq!(fresh.authorization_version, 2);
}

#[tokio::test]
async fn roster_auto_sync_from_host_drives_settlement_and_preserves_cache_on_error() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        roster: vec![
            json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
            json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
        ],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("roster-auto-sync.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    assert!(rt.store.load_roster().unwrap().is_empty());

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-auto-roster".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    // Full sync automatically pulls `/api/v4/projects/goldbach/roster` into SQLite.
    rt.sync_tick(&bridge, 1000.0).await.unwrap();
    let cached = rt.store.load_roster().unwrap();
    assert_eq!(cached.len(), 2);
    assert_eq!(cached["alice"], (101, "alice-gh".to_string()));
    assert_eq!(cached["bob"], (102, "bob-gh".to_string()));

    // Ingest -> dispatch stages pass with equal-split ratio_vector from live roster.
    host_state
        .lock()
        .unwrap()
        .deliveries
        .push(accepted_delivery(
            "goldbach",
            "L-even-prime",
            "del-auto-1",
            1,
            EVEN_CONTENT,
        ));
    rt.ingest_deliveries_tick(2_000).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();

    // Even if Host `/roster` subsequently fails with 500, settle_tick keeps cached roster!
    host_state.lock().unwrap().fail_roster = true;
    let settle = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle["applied"], 1);
    assert_eq!(settle["errors"], 0);
    assert_eq!(settle["host_events_pushed"], 2);
    assert_eq!(settle["host_push_errors"], 0);
    assert_eq!(rt.store.load_roster().unwrap().len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[path = "regression/settlement_reliability.rs"]
mod settlement_reliability;

#[path = "regression/settlement_pagination.rs"]
mod settlement_pagination;

fn seed_bound_events(
    db: &std::path::Path,
    url: &str,
) -> pm_goldbach_adapter::cutover_store::CutoverStore {
    let cfg = test_config(db.to_owned(), url, "http://127.0.0.1:1");
    AdapterRuntime::open(cfg).unwrap();
    seed_pending_events(db)
}

fn seed_pending_events(
    db_path: &std::path::Path,
) -> pm_goldbach_adapter::cutover_store::CutoverStore {
    // Seed local SQLite ledger with 2 unpushed settlement events.
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(db_path).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let pass = StagedProblemPass {
        receipt_key: "R-parked".into(),
        task_id: "L-parked".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 10.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101},{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into()), (102, "bob".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 10.0).unwrap();
    apply_report_result(
        &store,
        "D1",
        "R-parked",
        &ReportOutcome::Posted {
            awards: vec![(101, 6), (102, 4)],
        },
        &roster,
        20.0,
    )
    .unwrap();
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);

    store
}

#[tokio::test]
async fn settlement_requires_exact_host_ack_before_marking_pushed_even_across_restart() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("ack.sqlite3");
    let store = seed_bound_events(&db, &url);
    let first = &store.unpushed_ledger_events().unwrap()[0];
    let mut cfg = test_config(db, &url, "http://127.0.0.1:1");
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    // Simulate Host commit followed by a lost, incomplete, stale, or provisional reply.
    let valid = json!({"event_id":first.event_id, "idempotency_key":first.idempotency_key,"deduplicated":true});
    let mut wrong_id = valid.clone();
    wrong_id["event_id"] = json!("stale");
    let mut wrong_key = valid.clone();
    wrong_key["idempotency_key"] = json!("another:member");
    let mut bad_flag = valid.clone();
    bad_flag["deduplicated"] = json!("true");
    let cases = [
        (StatusCode::OK, json!({"ok":true})),
        (StatusCode::OK, wrong_id),
        (StatusCode::OK, wrong_key),
        (StatusCode::OK, bad_flag),
        (StatusCode::ACCEPTED, valid),
    ];
    for reply in cases {
        host.lock().unwrap().settlement_reply = Some(reply);
        let out = rt.settle_tick(&[], 100.0).await.unwrap();
        assert_eq!(out["host_push_errors"], 1);
        assert_eq!(out["host_events_pushed"], 0);
        assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
        assert_eq!(host.lock().unwrap().settlement_events.len(), 1);
    }
    drop(rt);
    let mut restarted = AdapterRuntime::open(cfg).unwrap();
    let recovered = restarted.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(recovered["host_events_pushed"], 2);
    assert_eq!(recovered["host_push_errors"], 0);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
    assert_eq!(
        restarted.settle_tick(&[], 300.0).await.unwrap()["host_events_pushed"],
        0
    );
    assert_eq!(host.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn separate_credential_only_for_roster_and_settlements_never_falls_back_on_rejection() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("auth.sqlite3");
    let store = seed_bound_events(&db, &url);
    let mut cfg = test_config(db, &url, "http://127.0.0.1:1");
    cfg.settlement_token = Some("settle-only".into());
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    // The mock initially accepts only the owner token. A fallback would hide the error.
    let rejected = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(rejected["host_push_errors"], 1);
    assert_eq!(rejected["host_events_pushed"], 0);
    assert_eq!(host.lock().unwrap().settlement_attempts, 1);
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    {
        let mut h = host.lock().unwrap();
        h.settlement_token = Some("settle-only");
        h.saw_bad_auth = false;
    }
    let recovered = rt.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(recovered["host_events_pushed"], 2);
    assert_eq!(recovered["host_push_errors"], 0);
    rt.host.get_project("goldbach").await.unwrap();
    assert!(!host.lock().unwrap().saw_bad_auth);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
}

#[tokio::test]
async fn settle_cli_reads_dedicated_token_and_rejects_blank_without_contacting_host() {
    let state = Arc::new(Mutex::new(MockHostState {
        settlement_token: Some("settle-only"),
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("cli.sqlite3");
    let store = seed_bound_events(&db, &url);
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    cmd.env_clear()
        .env("PROOFMESH_BASE_URL", &url)
        .env("PROOFMESH_WRITER_ID", "adapter-1")
        .env("PROOFMESH_PROJECT_ID", "goldbach")
        .env("PROOFMESH_TOKEN", HOST_TOKEN)
        .env(
            "PROOFMESH_SETTLEMENT_SINK_URL",
            format!("{url}/api/v4/projects/goldbach/settlements"),
        )
        .env("PROOFMESH_ADAPTER_DB_PATH", &db)
        .env("PROOFMESH_SETTLEMENT_TOKEN", "")
        .arg("settle");
    let (mut cmd, invalid) = tokio::task::spawn_blocking(move || {
        let out = cmd.output().unwrap();
        (cmd, out)
    })
    .await
    .unwrap();
    assert!(!invalid.status.success());
    assert_eq!(state.lock().unwrap().requests, 0);
    let output = tokio::task::spawn_blocking(move || {
        cmd.env("PROOFMESH_SETTLEMENT_TOKEN", "settle-only")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("settle-only"));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("settle-only"));
    let ack: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(ack["host_events_pushed"], 2);
    assert_eq!(ack["host_push_errors"], 0);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
    assert!(!state.lock().unwrap().saw_bad_auth);
}

#[tokio::test]
async fn parked_settle_tick_drains_unpushed_ledger_to_host_settlements() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("parked-drain.sqlite3");

    let store = seed_bound_events(&db_path, &host_url);

    // Open runtime in parked mode (`report_secret: None, report_signer_uid: None`)
    // with `settlement_sink_url` pointing to Host `POST /api/v4/projects/goldbach/settlements`.
    let mut cfg = test_config(db_path, &host_url, &site_url);
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    let mut old = AdapterRuntime::open(cfg.clone()).unwrap();
    cfg.writer_id = "adapter-2".into();
    cfg.writer_epoch += 1;
    let mut rt = AdapterRuntime::open(cfg).unwrap();

    assert_fenced(old.settle_tick(&[], 100.0).await);
    assert_eq!(host_state.lock().unwrap().requests, 0);
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["state"], "parked");
    assert_eq!(out["host_events_pushed"], 2);
    assert_eq!(out["host_push_errors"], 0);
    assert!(rt.store.unpushed_ledger_events().unwrap().is_empty());
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn settlement_sink_409_skips_dependent_reversal_without_hol_blocking_unrelated_events() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("hol-409.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    // Batch 1 (alice): posted then reversed -> creates parent event E1 + dependent reversal R1.
    let pass1 = StagedProblemPass {
        receipt_key: "R-conflict".into(),
        task_id: "L-conflict".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 10.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&pass1, 10.0).unwrap();
    apply_report_result(
        &rt.store,
        "D1",
        "R-conflict",
        &ReportOutcome::Posted {
            awards: vec![(101, 5)],
        },
        &roster,
        10.0,
    )
    .unwrap();
    apply_report_result(
        &rt.store,
        "D1",
        "R-conflict",
        &ReportOutcome::Reversed,
        &roster,
        20.0,
    )
    .unwrap();

    // Batch 2 (bob): unrelated event E2 created after E1 and R1.
    let pass2 = StagedProblemPass {
        receipt_key: "R-unrelated".into(),
        task_id: "L-unrelated".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("bob".into(), 1.0)]),
        captured_at: 30.0,
        frozen_request_body: Some(r#"{"members":[{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(102, "bob".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&pass2, 30.0).unwrap();
    apply_report_result(
        &rt.store,
        "D1",
        "R-unrelated",
        &ReportOutcome::Posted {
            awards: vec![(102, 7)],
        },
        &roster,
        30.0,
    )
    .unwrap();

    // Reject E1 with HTTP 409 Conflict; R1 must be skipped (dependent), E2 must succeed!
    host_state.lock().unwrap().settlement_reject_keys.insert(
        "D1:R-conflict:settle:alice".into(),
        (StatusCode::CONFLICT, Value::Null),
    );

    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["host_events_pushed"], 1);
    assert_eq!(out["host_push_errors"], 1);

    {
        let host = host_state.lock().unwrap();
        assert_eq!(host.settlement_events.len(), 1);
        assert_eq!(
            host.settlement_events[0]["idempotency_key"],
            "D1:R-unrelated:settle:bob"
        );
    }

    let remaining = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(remaining.len(), 2);
    assert!(remaining
        .iter()
        .any(|e| e.idempotency_key == "D1:R-conflict:settle:alice"));
    assert!(remaining.iter().any(|e| e.source == "reversal"));
}

#[tokio::test]
async fn settle_tick_counts_non_429_transport_errors_and_marks_stuck_after_max_attempts() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        force_500: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("nb-j4-03.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    rt.store
        .save_roster(&BTreeMap::from([(
            "alice".into(),
            (101, "alice-gh".into()),
        )]))
        .unwrap();
    let pass = StagedProblemPass {
        receipt_key: "R-500".into(),
        task_id: "L-err-500".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 10.0,
        gap: Some("L-err-500".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&pass, 10.0).unwrap();

    for attempt in 1..=MAX_REPORT_ATTEMPTS {
        let out = rt.settle_tick(&[], 100.0 + attempt as f64).await.unwrap();
        assert_eq!(out["errors"], 1, "attempt {attempt}");
        assert_eq!(out["rate_limited"], false);
        assert_eq!(out["host_push_errors"], 0);
        let stored = rt.store.load_staged_pass("D1", "R-500").unwrap().unwrap();
        assert_eq!(stored.report_attempts, attempt);
        assert_eq!(stored.report_stuck, attempt >= MAX_REPORT_ATTEMPTS);
    }

    // Once report_stuck == true, subsequent normal ticks skip it with 0 new errors.
    let after = rt.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(after["errors"], 0);
    let stuck = rt.store.load_staged_pass("D1", "R-500").unwrap().unwrap();
    assert_eq!(stuck.report_attempts, MAX_REPORT_ATTEMPTS);
    assert!(stuck.report_stuck);
}

#[tokio::test]
async fn breaker_alerts_only_on_tenth_confirmed_revision_without_auto_pause() {
    let gap = "L-audit";
    let mut deliveries: Vec<_> = (1..=9)
        .map(|v| revision_delivery(gap, v, Some("STATEMENT_FALSE")))
        .collect();
    deliveries.extend((10..=19).map(|v| revision_delivery(gap, v, None)));
    deliveries.push(revision_delivery(gap, 20, Some("NOT_STATEMENT_FALSE")));
    // A legacy list has no classification, even if detail carries a note.
    let mut legacy = revision_delivery(gap, 21, None);
    legacy
        .as_object_mut()
        .unwrap()
        .remove("review_failure_class");
    legacy["review_note"] = json!("STATEMENT_FALSE");
    deliveries.push(legacy);
    let mut other = revision_delivery(gap, 22, Some("STATEMENT_FALSE"));
    other["project_id"] = json!("other");
    deliveries.push(other);
    let mut accepted = revision_delivery(gap, 23, Some("STATEMENT_FALSE"));
    accepted["review_status"] = json!("accepted");
    deliveries.push(accepted);
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("breaker.db"), &url, "http://127.0.0.1:1");
    config.breaker_auto_pause = false;
    let rt = AdapterRuntime::open(config).unwrap();
    let first = rt.breaker_tick_from_host(100.0).await.unwrap();
    assert!(first.alerts.is_empty());
    assert!(first.snapshot.records.is_empty());

    let mut tenth = revision_delivery(gap, 24, Some("STATEMENT_FALSE"));
    tenth["verification_status"] = json!("verified");
    host.lock().unwrap().deliveries.push(tenth);
    let tripped = rt.breaker_tick_from_host(200.0).await.unwrap();
    assert_eq!(tripped.alerts, [gap]);
    assert!(tripped.paused_now.is_empty());
    assert_eq!(tripped.snapshot.records[0].false_count, 10);
    assert!(!tripped.snapshot.trip_state[gap].paused_by_breaker);
    assert!(rt
        .breaker_tick_from_host(300.0)
        .await
        .unwrap()
        .alerts
        .is_empty());
}

#[tokio::test]
async fn breaker_filters_statement_false_tracks_lease_epoch_and_defers_paused_dispatch() {
    let mut deliveries: Vec<Value> = (1..=10)
        .map(|v| revision_delivery("L-paused-gap", v, Some("STATEMENT_FALSE")))
        .collect();
    // Benign style revisions MUST NOT count toward false_count.
    deliveries.extend((1..=12).map(|v| revision_delivery("L-benign-gap", v, None)));

    let host_state = Arc::new(Mutex::new(MockHostState {
        works: vec![
            json!({
                "project_id": "goldbach",
                "work_id": "L-paused-gap",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 10,
                "lease_epoch": 5,
                "enabled": true,
                "status": "LEASED",
                "verification_status": "unverified"
            }),
            json!({
                "project_id": "goldbach",
                "work_id": "L-benign-gap",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 12,
                "lease_epoch": 2,
                "enabled": true,
                "status": "LEASED",
                "verification_status": "unverified"
            }),
        ],
        deliveries,
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("breaker-pause.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();

    let b = rt.breaker_tick_from_host(100.0).await.unwrap();
    assert_eq!(b.alerts, ["L-paused-gap"]);
    assert_eq!(b.paused_now, ["L-paused-gap"]);
    assert_eq!(b.snapshot.records.len(), 1);
    assert_eq!(b.snapshot.records[0].task_id, "L-paused-gap");
    assert_eq!(b.snapshot.records[0].false_count, 10);
    assert_eq!(b.snapshot.records[0].active_leases, 5);
    assert!(b.snapshot.records[0].lease_backlog);
    assert!(b.snapshot.trip_state["L-paused-gap"].paused_by_breaker);
    assert!(!b.snapshot.trip_state.contains_key("L-benign-gap"));

    // Add accepted l2_merged deliveries for both paused and healthy gaps.
    {
        let mut h = host_state.lock().unwrap();
        h.deliveries.push(accepted_delivery(
            "goldbach",
            "L-paused-gap",
            "del-paused-ok",
            11,
            EVEN_CONTENT,
        ));
        h.deliveries.push(accepted_delivery(
            "goldbach",
            "L-healthy-gap",
            "del-healthy-ok",
            1,
            CRASH_CONTENT,
        ));
    }

    let ingest = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingest["ingested"], 2);
    assert_eq!(ingest["rechecked"], 2);

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-healthy-1".into(),
            source_sha256: content_digest(CRASH_CONTENT),
            run_id: Some(9),
            version: Some(1),
            total_points: Some(4.0),
        },
        QueryStatusOutcome::NotFound,
    );
    let dispatch = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(dispatch["sent"], 1);
    assert_eq!(dispatch["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(host_state.lock().unwrap().guard_acquires, 1);

    let paused_sub = rt
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-paused-ok")
        .unwrap();
    assert_eq!(paused_sub.status, SubmissionStatus::Pending);
    assert_eq!(paused_sub.attempts, 0);

    let healthy_sub = rt
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-healthy-ok")
        .unwrap();
    assert_eq!(healthy_sub.status, SubmissionStatus::Reconciled);
}

#[tokio::test]
async fn roster_approval_recovers_missing_shares_once_and_keeps_reversal_attribution() {
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-gap",
            "del-gap",
            1,
            EVEN_CONTENT,
        )],
        fail_roster: true,
        ..Default::default()
    }));
    let site = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "pending".into(),
        awards: vec![(101, 2_500_000), (102, 2_500_000)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(site.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("approve.db"), &host_url, &site_url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-gap".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.ingest_deliveries_tick(1_000).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    let read = |runtime: &AdapterRuntime| {
        runtime
            .store
            .load_staged_pass("D1", "R-gap")
            .unwrap()
            .unwrap()
    };
    let captured = read(&rt);
    assert!(captured.needs_roster_approval());
    assert!(!captured.reportable());
    assert_eq!(
        rt.settle_tick(&[], 3.0).await.unwrap()["pending_roster_approvals"],
        1
    );
    drop(rt);

    // A new member joins before the first successful roster refresh.
    {
        let mut state = host.lock().unwrap();
        state.fail_roster = false;
        state.roster = vec![
            json!({"member_id":"alice","github_id":101,"login":"a"}),
            json!({"member_id":"bob","github_id":102,"login":"b"}),
            json!({"member_id":"new","github_id":103,"login":"c"}),
        ];
    }
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let batch = [("D1", "R-gap")];
    for recheck in [&[][..], &batch[..]] {
        let summary = rt.settle_tick(recheck, 4.0).await.unwrap();
        assert_eq!(summary["pending_roster_approvals"], 1);
        assert_eq!(summary["missing_roster_skips"], 1);
    }
    let status = AdapterRuntime::status_readonly(&cfg).unwrap();
    assert_eq!(status["pending_roster_approvals"], 1);
    assert_eq!(
        status["pending_roster_batches"],
        json!([{"desk":"D1","receipt_key":"R-gap","captured_at":captured.captured_at}])
    );
    let approved = [("alice".to_owned(), 101), ("bob".to_owned(), 102)];
    // Cached data cannot authorize a freeze during another outage.
    host.lock().unwrap().fail_roster = true;
    assert!(matches!(
        rt.approve_roster("D1", "R-gap", &approved, 5.0).await,
        Err(RuntimeError::Transport(_))
    ));
    host.lock().unwrap().fail_roster = false;
    for wrong in [
        vec![],
        vec![("bob".into(), 101)],
        vec![("alice".into(), 101), ("alice".into(), 101)],
        vec![("alice".into(), 101), ("missing".into(), 104)],
    ] {
        assert!(rt.approve_roster("D1", "R-gap", &wrong, 5.0).await.is_err());
    }
    // A failed local commit must leave neither a partial split nor a request.
    let db = rusqlite::Connection::open(&cfg.db_path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_approval BEFORE UPDATE ON staged_passes
        BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;",
    )
    .unwrap();
    assert!(matches!(
        rt.approve_roster("D1", "R-gap", &approved, 6.0).await,
        Err(RuntimeError::Store(StoreError::Sqlite(_)))
    ));
    db.execute_batch("DROP TRIGGER reject_approval").unwrap();
    drop(db);
    assert_eq!(read(&rt), captured);

    // Exercise the operator command with only local mock endpoints and a fresh process.
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    cmd.env_clear()
        .env("PROOFMESH_BASE_URL", host_url)
        .env("PROOFMESH_TOKEN", HOST_TOKEN)
        .env("GOLDBACH_SITE", site_url)
        .env("PROOFMESH_ADAPTER_DB_PATH", &cfg.db_path)
        .env("PROOFMESH_GOLDBACH_DESK", "D1")
        .env("PROOFMESH_WRITER_ID", &cfg.writer_id)
        .args(["approve-roster", "D1:R-gap", "alice:101", "bob:102"]);
    let out = tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["state"],
        "frozen"
    );
    let frozen = read(&rt);
    assert_eq!(frozen.row_version, captured.row_version + 1);
    assert_eq!(
        frozen.ratio_vector,
        BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)])
    );
    assert_eq!(
        frozen.frozen_uid_members,
        Some(vec![(101, "alice".into()), (102, "bob".into())])
    );
    assert_eq!(frozen.report_attempts, 0);
    assert_eq!(site.lock().unwrap().distribution_calls, 0);
    assert!(rt
        .approve_roster("D1", "R-gap", &[("new".into(), 103)], 7.0)
        .await
        .is_err());
    assert_eq!(read(&rt), frozen);
    drop(rt);

    // Restart before the first send. UID 101 now maps to someone else on Host.
    host.lock().unwrap().roster = vec![json!({"member_id":"new","github_id":101,"login":"c"})];
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    assert_eq!(rt.status_summary().unwrap()["pending_roster_approvals"], 0);
    assert_eq!(rt.settle_tick(&[], 8.0).await.unwrap()["pending"], 1);
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    site.lock().unwrap().verdict_status = "posted".into();
    assert_eq!(rt.settle_tick(&[], 9.0).await.unwrap()["applied"], 1);
    assert!(read(&rt).confirmed);
    rt.settle_tick(&batch, 10.0).await.unwrap();
    assert_eq!(rt.store.list_ledger_events().unwrap().len(), 2);
    site.lock().unwrap().verdict_status = "reversed".into();
    assert_eq!(rt.settle_tick(&batch, 11.0).await.unwrap()["reversed"], 1);
    let events = rt.store.list_ledger_events().unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(host.lock().unwrap().settlement_events.len(), 4);
    assert_eq!(
        rt.store.member_balances().unwrap(),
        BTreeMap::from([("alice".into(), 0.0), ("bob".into(), 0.0)])
    );
    let body: Value = serde_json::from_str(frozen.frozen_request_body.as_deref().unwrap()).unwrap();
    assert_eq!(
        body["members"],
        json!([
            {"uid":101,"login":"a","weight":2_500_000},
            {"uid":102,"login":"b","weight":2_500_000}
        ])
    );
    assert_eq!(site.lock().unwrap().distribution_bodies, vec![body; 4]);
}

#[tokio::test]
async fn roster_approval_ignores_later_balances_and_rejects_protected_rows() {
    let host = Arc::new(Mutex::new(MockHostState {
        roster: vec![
            json!({"member_id":"original","github_id":101,"login":"a"}),
            json!({"member_id":"later","github_id":102,"login":"b"}),
        ],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("pending.db"), &url, "http://127.0.0.1:1");
    let rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let pass = StagedProblemPass {
        receipt_key: "R".into(),
        task_id: "L".into(),
        desk: Some("D1".into()),
        gap: Some("L".into()),
        captured_at: 1.0,
        run_id: Some(7),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    let members = [("original".to_owned(), 101)];
    rt.store.stage_pass(&pass, 1.0).unwrap();
    let other = StagedProblemPass {
        desk: Some("D2".into()),
        ..pass.clone()
    };
    rt.store.stage_pass(&other, 1.0).unwrap();
    for key in [
        "nonempty",
        "confirmed",
        "reported",
        "attempted",
        "stuck",
        "body",
        "mapping",
        "metadata",
    ] {
        let mut pinned = StagedProblemPass {
            receipt_key: key.into(),
            ..pass.clone()
        };
        match key {
            "nonempty" => pinned.ratio_vector = BTreeMap::from([("later".into(), 1.0)]),
            "confirmed" => pinned.confirmed = true,
            "reported" => pinned.reported = true,
            "attempted" => pinned.report_attempts = 1,
            "stuck" => pinned.report_stuck = true,
            "body" => pinned.frozen_request_body = Some(r#"{"members":[{"uid":102}]}"#.into()),
            "mapping" => pinned.frozen_uid_members = Some(vec![(102, "later".into())]),
            "metadata" => pinned.total_points = None,
            _ => unreachable!(),
        }
        rt.store.stage_pass(&pinned, 2.0).unwrap();
        assert!(rt.approve_roster("D1", key, &members, 3.0).await.is_err());
        assert_eq!(
            rt.store.load_staged_pass("D1", key).unwrap(),
            Some(pinned),
            "{key}"
        );
    }
    apply_report_result(
        &rt.store,
        "D1",
        "nonempty",
        &ReportOutcome::Posted {
            awards: vec![(102, 3)],
        },
        &BTreeMap::from([("later".into(), (102, "b".into()))]),
        4.0,
    )
    .unwrap();
    assert_eq!(rt.store.member_balances().unwrap()["later"], 3.0);
    host.lock()
        .unwrap()
        .roster
        .push(json!({"member_id":"alias","github_id":101,"login":"a"}));
    assert!(rt.approve_roster("D1", "R", &members, 5.0).await.is_err());
    host.lock().unwrap().roster.pop();
    rt.approve_roster("D1", "R", &members, 6.0).await.unwrap();
    assert_eq!(
        rt.store
            .load_staged_pass("D1", "R")
            .unwrap()
            .unwrap()
            .ratio_vector,
        BTreeMap::from([("original".into(), 1.0)])
    );
    assert_eq!(
        rt.store.load_staged_pass("D2", "R").unwrap(),
        Some(other.clone())
    );

    let _successor = AdapterRuntime::open(RuntimeConfig {
        writer_epoch: 2,
        ..cfg
    })
    .unwrap();
    assert!(matches!(
        rt.approve_roster("D2", "R", &members, 7.0).await,
        Err(RuntimeError::Adapter(
            pm_goldbach_adapter::adapter::AdapterError::Fenced
        ))
    ));
    assert_eq!(rt.store.load_staged_pass("D2", "R").unwrap(), Some(other));
}

#[tokio::test]
async fn pending_query_reconcile_bootstraps_empty_roster_before_freezing_pass() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-reconcile-roster",
            "del-rec-1",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("reconcile-empty-roster.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    assert!(rt.store.load_roster().unwrap().is_empty());

    // Initial submit leaves submission in UncertainAwaitingQuery while roster is still empty.
    rt.ingest_deliveries_tick(1_000).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let first = rt
        .reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert!(rt.store.load_roster().unwrap().is_empty());

    // Now Host exposes the project roster and gateway query confirms the receipt.
    // Standalone reconcile_and_dispatch_tick (without prior sync_tick/settle_tick)
    // MUST sync roster before persist_reconciled_with_staged_pass freezes ratio_vector.
    host_state.lock().unwrap().roster = vec![
        json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
        json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
    ];
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-reconcile-roster".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(7),
        version: Some(1),
        total_points: Some(5.0),
    };

    let recovered = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(recovered["reconciled"], 1);
    assert_eq!(rt.store.load_roster().unwrap().len(), 2);

    let pass = rt
        .store
        .load_staged_pass("D1", "R-reconcile-roster")
        .unwrap()
        .unwrap();
    assert_eq!(pass.ratio_vector.len(), 2);
    assert!((pass.ratio_vector["alice"] - 0.5).abs() < 1e-9);
    assert!((pass.ratio_vector["bob"] - 0.5).abs() < 1e-9);

    let settle = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle["applied"], 1);
    assert_eq!(settle["missing_roster_skips"], 0);
    assert_eq!(settle["host_events_pushed"], 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

// ---------------------------------------------------------------------------
// #21 follow-up: guarded Sending crash window, replay idempotence, post-success
// ledger crash, and contract-validating upstream mocks.
// ---------------------------------------------------------------------------

/// Drive a real runtime through ingest/recheck/dispatch until the durable
/// `Dispatching + dispatch_guard_phase = Sending + dispatch_guard_id` checkpoint
/// is persisted and `GatewayBridge::submit` has been entered. Aborting the
/// in-flight task then simulates SIGKILL at that exact window: the runtime,
/// future, and dispatch lock are dropped while the Host guard remains active.
async fn crash_in_sending_phase(
    tmp: &tempfile::TempDir,
    work_id: &str,
    delivery_id: &str,
) -> (
    RuntimeConfig,
    Arc<Mutex<MockHostState>>,
    Arc<PausedGatewayBridge>,
    String,
    oneshot::Sender<()>,
) {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work_id,
            delivery_id,
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, host_stop) = spawn_router(mock_host_router(state.clone())).await;
    let config = test_config(
        tmp.path().join(format!("{work_id}-sending-crash.db")),
        &host_url,
        "http://127.0.0.1:1",
    );
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime.ingest_deliveries_tick(1).await.unwrap();
    let bridge = Arc::new(PausedGatewayBridge {
        started: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let started = bridge.started.clone();
    let task_bridge = bridge.clone();
    let task = tokio::spawn(async move {
        runtime
            .reconcile_and_dispatch_tick(task_bridge.as_ref(), 2)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
        .await
        .expect("submit was never entered");

    let persisted = Adapter::load(&config.db_path).unwrap();
    let key = persisted.submissions.keys().next().unwrap().clone();
    let sub = &persisted.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(sub.dispatch_guard_phase, Some(DispatchGuardPhase::Sending));
    assert!(sub.dispatch_guard_id.is_some());
    assert_eq!(sub.attempts, 1);
    {
        let host = state.lock().unwrap();
        assert_eq!(host.guard_acquires, 1);
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }
    // Process dies mid-submit: drop the future/runtime without resuming.
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(bridge.calls.load(Ordering::SeqCst), 1);
    (config, state, bridge, key, host_stop)
}

#[tokio::test]
async fn sending_phase_crash_with_guard_reconciles_found_on_restart_without_resubmit() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, state, paused, key, _host_stop) =
        crash_in_sending_phase(&tmp, "L-sending-found", "del-sending-found").await;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Found {
            receipt_id: "R-sending-found".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(4),
            version: Some(1),
            total_points: Some(5.0),
        },
    );

    let tick = recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(tick["reconciled"], 1);
    assert_eq!(tick["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(sub.dispatch_guard_phase.is_none());
    assert!(recovered
        .store
        .load_staged_pass("D1", "R-sending-found")
        .unwrap()
        .is_some());
    {
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty());
        assert_eq!(host.guard_releases, 1);
        assert_eq!(host.invalid_guard_releases, 0);
    }

    // Reconciled is final: no further query, release, or resubmit.
    let after = recovered
        .reconcile_and_dispatch_tick(&bridge, 4)
        .await
        .unwrap();
    assert_eq!(after["reconciled"], 0);
    assert_eq!(after["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().guard_releases, 1);
}

#[tokio::test]
async fn sending_phase_crash_with_guard_stays_uncertain_while_query_unavailable() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, state, paused, key, _host_stop) =
        crash_in_sending_phase(&tmp, "L-sending-uncertain", "del-sending-uncertain").await;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let first = recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert_eq!(first["reconciled"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::UncertainAwaitingQuery);
    assert!(sub.dispatch_guard_id.is_some());
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }

    // Repeated unavailable queries must not submit or release the guard.
    let second = recovered
        .reconcile_and_dispatch_tick(&bridge, 4)
        .await
        .unwrap();
    assert_eq!(second["uncertain"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::UncertainAwaitingQuery);
    assert!(sub.dispatch_guard_id.is_some());
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }

    // An authoritative Found result reconciles and releases without resubmitting.
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-sending-uncertain".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(5),
        version: Some(1),
        total_points: Some(5.0),
    };
    let third = recovered
        .reconcile_and_dispatch_tick(&bridge, 5)
        .await
        .unwrap();
    assert_eq!(third["reconciled"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 3);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        recovered.adapter.submissions[&key].status,
        SubmissionStatus::Reconciled
    );
    assert!(recovered.adapter.submissions[&key]
        .dispatch_guard_id
        .is_none());
    assert!(recovered
        .store
        .load_staged_pass("D1", "R-sending-uncertain")
        .unwrap()
        .is_some());
    {
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty());
        assert_eq!(host.guard_releases, 1);
    }
}

#[tokio::test]
async fn sending_phase_crash_with_guard_not_found_retries_only_after_backoff() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, state, paused, key, _host_stop) =
        crash_in_sending_phase(&tmp, "L-sending-absent", "del-sending-absent").await;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-sending-retry".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(6),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    let absent = recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(absent["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
    assert_eq!(sub.attempts, 1);
    let retry_at = sub.next_retry_at_ms.unwrap();
    // Runtime ticks are clamped to the persisted clock, which starts at the
    // SQLite open time. The first-attempt backoff includes ±25% production
    // jitter, so the deadline must stay within the documented window.
    let backoff_base = recovered.adapter.updated_at_ms;
    assert!((backoff_base + 1_500..=backoff_base + 2_500).contains(&retry_at));
    assert!(sub.dispatch_guard_id.is_none());
    {
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty());
        assert_eq!(host.guard_releases, 1);
    }

    // Before the backoff deadline: no submit.
    let before_due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at - 1)
        .await
        .unwrap();
    assert_eq!(before_due["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);

    // At the deadline: exactly one retry attempt, then reconcile and release.
    let due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at)
        .await
        .unwrap();
    assert_eq!(due["sent"], 1);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert_eq!(sub.attempts, 2);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(recovered
        .store
        .load_staged_pass("D1", "R-sending-retry")
        .unwrap()
        .is_some());
    let host = state.lock().unwrap();
    assert!(host.active_guards.is_empty());
    assert_eq!(host.guard_acquires, 2);
    assert_eq!(host.guard_releases, 2);
}

#[test]
fn replayed_posted_and_reversed_verdicts_do_not_double_settle_store() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("verdict-replay-store.sqlite3"),
    )
    .unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let pass = StagedProblemPass {
        receipt_key: "R-replay".into(),
        task_id: "L-replay".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 1.0,
        gap: Some("L-replay".into()),
        run_id: Some(7),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();

    let posted = ReportOutcome::Posted {
        awards: vec![(101, 3), (102, 2)],
    };
    assert_eq!(
        apply_report_result(&store, "D1", "R-replay", &posted, &roster, 2.0).unwrap(),
        ApplyOutcome::Applied
    );
    let events = store.list_ledger_events().unwrap();
    assert_eq!(events.len(), 2);
    let settle_keys: BTreeSet<String> = events
        .iter()
        .map(|event| event.idempotency_key.clone())
        .collect();
    assert_eq!(
        settle_keys,
        BTreeSet::from([
            "D1:R-replay:settle:alice".to_string(),
            "D1:R-replay:settle:bob".to_string(),
        ])
    );
    let original_ids: Vec<String> = events.iter().map(|event| event.event_id.clone()).collect();
    let balances = store.member_balances().unwrap();
    assert!((balances["alice"] - 3.0).abs() < 1e-9);
    assert!((balances["bob"] - 2.0).abs() < 1e-9);

    // Replaying the exact same Posted verdict (same awards) must be a no-op.
    assert_eq!(
        apply_report_result(&store, "D1", "R-replay", &posted, &roster, 3.0).unwrap(),
        ApplyOutcome::Applied
    );
    let after_posted_replay = store.list_ledger_events().unwrap();
    assert_eq!(after_posted_replay.len(), 2);
    assert_eq!(
        after_posted_replay
            .iter()
            .map(|event| event.event_id.clone())
            .collect::<Vec<_>>(),
        original_ids
    );
    assert_eq!(store.member_balances().unwrap(), balances);

    // First Reversed books exactly one reversal per original award.
    assert_eq!(
        apply_report_result(
            &store,
            "D1",
            "R-replay",
            &ReportOutcome::Reversed,
            &roster,
            4.0
        )
        .unwrap(),
        ApplyOutcome::Applied
    );
    let reversed_events = store.list_ledger_events().unwrap();
    assert_eq!(reversed_events.len(), 4);
    let reversals: Vec<_> = reversed_events
        .iter()
        .filter(|event| event.source == "reversal")
        .collect();
    assert_eq!(reversals.len(), 2);
    let reversal_of: BTreeSet<String> = reversals
        .iter()
        .filter_map(|event| event.reversal_of.clone())
        .collect();
    assert_eq!(reversal_of, original_ids.iter().cloned().collect());
    let reversal_ids: Vec<String> = reversals
        .iter()
        .map(|event| event.event_id.clone())
        .collect();
    let zero_balances = store.member_balances().unwrap();
    assert!(zero_balances["alice"].abs() < 1e-9);
    assert!(zero_balances["bob"].abs() < 1e-9);

    // Replaying the exact same Reversed verdict must not add another reversal
    // generation or change the ledger.
    assert_eq!(
        apply_report_result(
            &store,
            "D1",
            "R-replay",
            &ReportOutcome::Reversed,
            &roster,
            5.0
        )
        .unwrap(),
        ApplyOutcome::Applied
    );
    let after_reversed_replay = store.list_ledger_events().unwrap();
    assert_eq!(after_reversed_replay.len(), 4);
    assert_eq!(
        after_reversed_replay
            .iter()
            .filter(|event| event.source == "reversal")
            .map(|event| event.event_id.clone())
            .collect::<Vec<_>>(),
        reversal_ids
    );
    assert!(after_reversed_replay
        .iter()
        .all(|event| !event.idempotency_key.contains(":g2")));
    assert_eq!(store.member_balances().unwrap(), zero_balances);
    let confirmed = store.load_staged_pass("D1", "R-replay").unwrap().unwrap();
    assert_eq!(confirmed.confirmed_verdict.as_deref(), Some("reversed"));
}

#[tokio::test]
async fn replayed_posted_and_reversed_verdicts_do_not_double_settle_after_restart() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("verdict-replay.db"), &host_url, &site_url);
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime.store.save_roster(&roster).unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-replay".into(),
                task_id: "L-replay".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
                captured_at: 1.0,
                gap: Some("L-replay".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();
    let posted = ReportOutcome::Posted {
        awards: vec![(101, 3), (102, 2)],
    };

    let first = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(first["applied"], 1);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    let events = runtime.store.list_ledger_events().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
    let balances = runtime.store.member_balances().unwrap();
    let expected_keys: BTreeSet<String> = BTreeSet::from([
        "D1:R-replay:settle:alice".to_string(),
        "D1:R-replay:settle:bob".to_string(),
    ]);
    assert_eq!(
        events
            .iter()
            .map(|event| event.idempotency_key.clone())
            .collect::<BTreeSet<_>>(),
        expected_keys
    );

    // Replay the exact same formal Posted verdict through the apply path.
    assert_eq!(
        apply_report_result(&runtime.store, "D1", "R-replay", &posted, &roster, 2.5).unwrap(),
        ApplyOutcome::Applied
    );
    assert_eq!(runtime.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(runtime.store.member_balances().unwrap(), balances);
    drop(runtime);

    // Restart: a normal settle tick skips the finalized pass: no POST, no ledger
    // write, no additional Host settlement push.
    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    let second = recovered.settle_tick(&[], 3.0).await.unwrap();
    assert_eq!(second["applied"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    assert_eq!(recovered.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(recovered.store.member_balances().unwrap(), balances);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);

    // An explicit operator recheck reversal books one reversal per original award.
    gb_state.lock().unwrap().verdict_status = "reversed".into();
    let third = recovered
        .settle_tick(&[("D1", "R-replay")], 4.0)
        .await
        .unwrap();
    assert_eq!(third["reversed"], 1);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 2);
    let reversed_events = recovered.store.list_ledger_events().unwrap();
    assert_eq!(reversed_events.len(), 4);
    let original_ids: BTreeSet<String> = reversed_events
        .iter()
        .filter(|event| event.source == "problem_pass")
        .map(|event| event.event_id.clone())
        .collect();
    assert_eq!(original_ids.len(), 2);
    let reversal_ids: BTreeSet<String> = reversed_events
        .iter()
        .filter(|event| event.source == "reversal")
        .map(|event| event.event_id.clone())
        .collect();
    assert_eq!(reversal_ids.len(), 2);
    assert_eq!(
        reversed_events
            .iter()
            .filter_map(|event| event.reversal_of.clone())
            .collect::<BTreeSet<_>>(),
        original_ids
    );
    let zero_balances = recovered.store.member_balances().unwrap();
    assert!(zero_balances["alice"].abs() < 1e-9);
    assert!(zero_balances["bob"].abs() < 1e-9);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 4);

    // Replay the exact same Reversed verdict: no new rows or generation, and no
    // new distributions POST.
    let calls_before_replay = gb_state.lock().unwrap().distribution_calls;
    for now in [4.5, 4.6] {
        assert_eq!(
            apply_report_result(
                &recovered.store,
                "D1",
                "R-replay",
                &ReportOutcome::Reversed,
                &roster,
                now
            )
            .unwrap(),
            ApplyOutcome::Applied
        );
        let replay_events = recovered.store.list_ledger_events().unwrap();
        assert_eq!(replay_events.len(), 4);
        assert_eq!(
            replay_events
                .iter()
                .filter(|event| event.source == "reversal")
                .map(|event| event.event_id.clone())
                .collect::<BTreeSet<_>>(),
            reversal_ids
        );
        assert!(replay_events
            .iter()
            .all(|event| !event.idempotency_key.contains(":g2")));
        assert_eq!(recovered.store.member_balances().unwrap(), zero_balances);
    }
    assert_eq!(
        gb_state.lock().unwrap().distribution_calls,
        calls_before_replay
    );
    let confirmed = recovered
        .store
        .load_staged_pass("D1", "R-replay")
        .unwrap()
        .unwrap();
    assert_eq!(confirmed.confirmed_verdict.as_deref(), Some("reversed"));
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_bodies.len(), 2);
        // The explicit reversal recheck reuses the exact frozen body.
        assert_eq!(gb.distribution_bodies[0], gb.distribution_bodies[1]);
        assert!(
            gb.distribution_validation_errors.is_empty(),
            "{:?}",
            gb.distribution_validation_errors
        );
    }
    drop(recovered);

    // A further restart and normal settle tick still does not POST or re-settle.
    let mut after_restart = AdapterRuntime::open(config).unwrap();
    let fourth = after_restart.settle_tick(&[], 5.0).await.unwrap();
    assert_eq!(fourth["applied"], 0);
    assert_eq!(fourth["reversed"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 2);
    assert_eq!(after_restart.store.list_ledger_events().unwrap().len(), 4);
    assert_eq!(
        after_restart.store.member_balances().unwrap(),
        zero_balances
    );
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 4);
}

#[tokio::test]
async fn distribution_post_success_then_ledger_crash_reuses_frozen_body_once() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        expected_distribution: Some(ExpectedDistribution {
            desk: "D1".into(),
            gap: "L-ledger-crash".into(),
            submission_id: "R-ledger-crash".into(),
            run_id: 7,
            version: 1,
            total: 5_000_000,
        }),
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("ledger-crash.db"), &host_url, &site_url);
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime.store.save_roster(&roster).unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-ledger-crash".into(),
                task_id: "L-ledger-crash".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
                captured_at: 1.0,
                gap: Some("L-ledger-crash".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();

    // Fault injection at the local commit boundary: the distributions POST
    // succeeds, but the append-only ledger insert aborts.
    let conn = rusqlite::Connection::open(&config.db_path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_ledger_insert BEFORE INSERT ON score_ledger_events \
         BEGIN SELECT RAISE(ABORT, 'injected ledger commit failure'); END;",
    )
    .unwrap();
    drop(conn);

    let first = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(first["applied"], 0);
    assert_eq!(first["reversed"], 0);
    assert_eq!(first["errors"], 1);
    assert_eq!(first["host_events_pushed"], 0);
    assert!(runtime.store.list_ledger_events().unwrap().is_empty());
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_calls, 1);
        assert_eq!(gb.distribution_bodies.len(), 1);
        assert!(
            gb.distribution_validation_errors.is_empty(),
            "{:?}",
            gb.distribution_validation_errors
        );
        let body = &gb.distribution_bodies[0];
        assert_eq!(body["contract_version"], 1);
        assert_eq!(body["desk"], "D1");
        assert_eq!(body["gap"], "L-ledger-crash");
        assert_eq!(body["submission_id"], "R-ledger-crash");
        assert_eq!(body["run_id"], 7);
        assert_eq!(body["version"], 1);
        assert_eq!(body["total"], 5_000_000);
        assert_eq!(body["members"].as_array().unwrap().len(), 2);
    }
    let pass_after_crash = runtime
        .store
        .load_staged_pass("D1", "R-ledger-crash")
        .unwrap()
        .unwrap();
    assert!(!pass_after_crash.confirmed);
    assert!(!pass_after_crash.reported);
    assert_eq!(pass_after_crash.report_attempts, 1);
    let frozen_body = pass_after_crash
        .frozen_request_body
        .clone()
        .expect("frozen request body must be persisted before the first POST");
    let frozen_value: Value = serde_json::from_str(&frozen_body).unwrap();
    assert_eq!(
        frozen_value,
        gb_state.lock().unwrap().distribution_bodies[0]
    );
    drop(runtime);

    // Restart after removing the injected ledger fault.
    let conn = rusqlite::Connection::open(&config.db_path).unwrap();
    conn.execute("DROP TRIGGER reject_ledger_insert", [])
        .unwrap();
    drop(conn);
    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    let second = recovered.settle_tick(&[], 3.0).await.unwrap();
    assert_eq!(second["applied"], 1);
    assert_eq!(second["reversed"], 0);
    assert_eq!(second["errors"], 0);
    assert_eq!(second["host_events_pushed"], 2);
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_calls, 2);
        assert_eq!(gb.distribution_bodies.len(), 2);
        // The retry after restart reuses the exact frozen body, bit-for-bit at
        // the JSON value level (desk/submission_id/run_id/version/total/members).
        assert_eq!(gb.distribution_bodies[0], gb.distribution_bodies[1]);
        assert_eq!(gb.distribution_bodies[1], frozen_value);
        assert!(
            gb.distribution_validation_errors.is_empty(),
            "{:?}",
            gb.distribution_validation_errors
        );
    }
    let ledger = recovered.store.list_ledger_events().unwrap();
    assert_eq!(ledger.len(), 2);
    assert!(ledger.iter().all(|event| event.source == "problem_pass"));
    assert!(ledger.iter().all(|event| event.reversal_of.is_none()));
    assert!(ledger.iter().any(
        |event| event.idempotency_key == "D1:R-ledger-crash:settle:alice"
            && (event.points - 3.0).abs() < 1e-9
    ));
    assert!(ledger.iter().any(
        |event| event.idempotency_key == "D1:R-ledger-crash:settle:bob"
            && (event.points - 2.0).abs() < 1e-9
    ));
    assert_eq!(recovered.store.unpushed_ledger_events().unwrap().len(), 0);
    let balances = recovered.store.member_balances().unwrap();
    assert!((balances["alice"] - 3.0).abs() < 1e-9);
    assert!((balances["bob"] - 2.0).abs() < 1e-9);
    {
        let host = host_state.lock().unwrap();
        assert_eq!(host.settlement_events.len(), 2);
        let keys: BTreeSet<&str> = host
            .settlement_events
            .iter()
            .filter_map(|event| event["idempotency_key"].as_str())
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from([
                "D1:R-ledger-crash:settle:alice",
                "D1:R-ledger-crash:settle:bob",
            ])
        );
    }
    let pass_after = recovered
        .store
        .load_staged_pass("D1", "R-ledger-crash")
        .unwrap()
        .unwrap();
    assert!(pass_after.confirmed);
    assert!(pass_after.reported);
    assert_eq!(pass_after.report_attempts, 1);
    assert_eq!(
        pass_after.frozen_request_body.as_deref(),
        Some(frozen_body.as_str())
    );
    drop(recovered);

    // A later restart and settle tick must not POST, reverse, or double-book.
    let mut settled = AdapterRuntime::open(config).unwrap();
    let third = settled.settle_tick(&[], 4.0).await.unwrap();
    assert_eq!(third["applied"], 0);
    assert_eq!(third["reversed"], 0);
    assert_eq!(third["host_events_pushed"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 2);
    assert_eq!(settled.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(settled.store.unpushed_ledger_events().unwrap().len(), 0);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn distribution_request_body_matches_published_contract() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        expected_distribution: Some(ExpectedDistribution {
            desk: "D1".into(),
            gap: "L-contract-body".into(),
            submission_id: "R-contract-body".into(),
            run_id: 7,
            version: 1,
            total: 5_000_000,
        }),
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("contract-body.db"), &host_url, &site_url);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime
        .store
        .save_roster(&BTreeMap::from([
            ("alice".into(), (101, "alice-gh".into())),
            ("bob".into(), (102, "bob-gh".into())),
        ]))
        .unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-contract-body".into(),
                task_id: "L-contract-body".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.4), ("bob".into(), 0.6)]),
                captured_at: 1.0,
                gap: Some("L-contract-body".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();

    let out = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(out["applied"], 1);
    let gb = gb_state.lock().unwrap();
    assert_eq!(gb.distribution_calls, 1);
    assert!(
        gb.distribution_validation_errors.is_empty(),
        "{:?}",
        gb.distribution_validation_errors
    );
    let body = gb
        .last_distribution_body
        .clone()
        .expect("mock must record the distributions request body");
    assert_eq!(
        body,
        json!({
            "contract_version": 1,
            "desk": "D1",
            "gap": "L-contract-body",
            "submission_id": "R-contract-body",
            "run_id": 7,
            "version": 1,
            "total": 5_000_000,
            "members": [
                {"uid": 101, "login": "alice-gh", "weight": 2_000_000},
                {"uid": 102, "login": "bob-gh", "weight": 3_000_000}
            ]
        })
    );
    assert_eq!(
        body["members"][0]["weight"].as_u64().unwrap()
            + body["members"][1]["weight"].as_u64().unwrap(),
        body["total"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn mock_distribution_endpoint_rejects_contract_violations() {
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let site = GoldbachSiteClient::new(Url::parse(&site_url).unwrap(), None).unwrap();
    let base = json!({
        "contract_version": 1,
        "desk": "D1",
        "gap": "L-contract",
        "submission_id": "R-contract",
        "run_id": 1,
        "version": 1,
        "total": 1000,
        "members": [{"uid": 101, "login": "alice-gh", "weight": 1000}]
    });

    let mut cases: Vec<(&str, Value)> = Vec::new();
    let mut bad = base.clone();
    bad["contract_version"] = json!(2);
    cases.push(("contract_version", bad));
    let mut bad = base.clone();
    bad["desk"] = json!("D:1");
    cases.push(("colon desk", bad));
    let mut bad = base.clone();
    bad["desk"] = json!("");
    cases.push(("empty desk", bad));
    let mut bad = base.clone();
    bad["gap"] = json!("");
    cases.push(("empty gap", bad));
    let mut bad = base.clone();
    bad["submission_id"] = json!("");
    cases.push(("empty submission_id", bad));
    let mut bad = base.clone();
    bad["run_id"] = json!(0);
    cases.push(("zero run_id", bad));
    let mut bad = base.clone();
    bad["version"] = json!(0);
    cases.push(("zero version", bad));
    let mut bad = base.clone();
    bad["total"] = json!(0);
    cases.push(("zero total", bad));
    let mut bad = base.clone();
    bad["total"] = json!(999);
    cases.push(("weight sum above total", bad));
    let mut bad = base.clone();
    bad["members"] = json!([]);
    cases.push(("empty members", bad));
    let mut bad = base.clone();
    bad["members"][0]["weight"] = json!(0);
    cases.push(("zero weight", bad));
    let mut bad = base.clone();
    bad["members"][0]["login"] = json!("");
    cases.push(("empty login", bad));
    let mut bad = base.clone();
    bad["members"] = json!([
        {"uid": 101, "login": "alice-gh", "weight": 600},
        {"uid": 101, "login": "alice-gh-2", "weight": 400}
    ]);
    cases.push(("duplicate uid", bad));
    let mut bad = base.clone();
    bad.as_object_mut().unwrap().remove("gap");
    cases.push(("missing field", bad));
    let mut bad = base.clone();
    bad["extra"] = json!(true);
    cases.push(("extra field", bad));

    for (label, bad) in &cases {
        let err = site
            .post_distribution(SIGNER_UID, REPORT_SECRET, 100, &bad.to_string())
            .await
            .unwrap_err();
        assert!(
            matches!(err, TransportError::HttpStatus { status: 400, .. }),
            "{label}: {err:?}"
        );
    }
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_calls, cases.len());
        assert_eq!(gb.distribution_validation_errors.len(), cases.len());
        assert_eq!(gb.distribution_bodies.len(), cases.len());
        assert!(gb.last_distribution_body.is_some());
    }

    // The same endpoint accepts a well-formed contract body.
    let outcome = site
        .post_distribution(SIGNER_UID, REPORT_SECRET, 100, &base.to_string())
        .await
        .unwrap();
    assert_eq!(outcome, ReportOutcome::Pending);
    let gb = gb_state.lock().unwrap();
    assert_eq!(gb.distribution_calls, cases.len() + 1);
    assert_eq!(gb.distribution_validation_errors.len(), cases.len());
    assert_eq!(gb.last_distribution_body, Some(base));
}

#[tokio::test]
async fn ambiguous_acquire_failure_rolls_back_when_release_succeeds() {
    // 503 (no guard created), mismatched guard_id response, and active=false
    // all make the acquire response unusable; a successful idempotent release
    // must confirm cleanup and roll the submission back without submitting.
    for mode in 0..3 {
        let mut host = MockHostState {
            deliveries: vec![accepted_delivery(
                "goldbach",
                "L-acquire-fail",
                "del-acquire-fail",
                1,
                EVEN_CONTENT,
            )],
            ..Default::default()
        };
        match mode {
            0 => host.fail_acquire_503 = true,
            1 => host.acquire_wrong_guard_id = true,
            2 => host.acquire_inactive = true,
            _ => unreachable!(),
        }
        let state = Arc::new(Mutex::new(host));
        let (url, _host_stop) = spawn_router(mock_host_router(state.clone())).await;
        let tmp = tempfile::tempdir().unwrap();
        let config = test_config(
            tmp.path().join(format!("acquire-fail-{mode}.db")),
            &url,
            "http://127.0.0.1:1",
        );
        let mut rt = AdapterRuntime::open(config.clone()).unwrap();
        rt.ingest_deliveries_tick(1).await.unwrap();
        let bridge = MockGatewayBridge::new(
            SubmitOutcome::OutcomeUnknown,
            QueryStatusOutcome::Unavailable,
        );
        let summary = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
        assert_eq!(summary["sent"], 0, "mode {mode}");
        assert_eq!(summary["deferred"], 1, "mode {mode}");
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0, "mode {mode}");
        assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0, "mode {mode}");
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::Pending, "mode {mode}");
        assert_eq!(sub.attempts, 0, "mode {mode}");
        assert!(sub.dispatch_guard_id.is_none(), "mode {mode}");
        assert!(sub.dispatch_guard_phase.is_none(), "mode {mode}");
        let persisted = Adapter::load(&config.db_path).unwrap();
        let persisted_sub = persisted.submissions.values().next().unwrap();
        assert_eq!(
            persisted_sub.status,
            SubmissionStatus::Pending,
            "mode {mode}"
        );
        assert_eq!(persisted_sub.attempts, 0, "mode {mode}");
        assert!(persisted_sub.dispatch_guard_id.is_none(), "mode {mode}");
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty(), "mode {mode}");
        assert_eq!(host.guard_releases, 1, "mode {mode}");
        assert_eq!(
            host.guard_acquires,
            if mode == 0 { 0 } else { 1 },
            "mode {mode}"
        );
        assert_eq!(host.invalid_guard_requests, 0, "mode {mode}");
    }
}

#[tokio::test]
async fn ambiguous_acquire_failure_with_release_failure_keeps_guard_until_restart_release_only() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-acquire-kept",
            "del-acquire-kept",
            1,
            EVEN_CONTENT,
        )],
        // The Host created the guard but returned a mismatched guard_id, and
        // every release attempt fails: this is the ambiguous failure window.
        acquire_wrong_guard_id: true,
        fail_guard_release: true,
        ..Default::default()
    }));
    let (url, _host_stop) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("acquire-kept.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let summary = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(summary["sent"], 0);
    assert_eq!(summary["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let persisted = Adapter::load(&config.db_path).unwrap();
    let sub = persisted.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert!(sub.dispatch_guard_id.is_some());
    assert_eq!(sub.attempts, 1);
    {
        let host = state.lock().unwrap();
        assert_eq!(host.guard_acquires, 1);
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }
    drop(rt);

    // Restart while release still fails: the tick errors out before submitting
    // and leaves the durable guard/phase untouched.
    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    assert!(recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let still_persisted = Adapter::load(&config.db_path).unwrap();
    let sub = still_persisted.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert!(sub.dispatch_guard_id.is_some());
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }

    // Host recovers: the next tick only releases the durable guard and restores
    // the prior Pending state; it still does not submit in that tick.
    state.lock().unwrap().fail_guard_release = false;
    let release_only = recovered
        .reconcile_and_dispatch_tick(&bridge, 4)
        .await
        .unwrap();
    assert_eq!(release_only["sent"], 0);
    assert_eq!(release_only["deferred"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let sub = &recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(sub.dispatch_guard_phase.is_none());
    let persisted = Adapter::load(&config.db_path).unwrap();
    let sub = persisted.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert!(sub.dispatch_guard_id.is_none());
    let host = state.lock().unwrap();
    assert!(host.active_guards.is_empty());
    assert_eq!(host.guard_releases, 1);
    assert_eq!(host.guard_release_replays, 0);
}

#[tokio::test]
async fn mock_guard_endpoint_validates_binding_format_and_tombstones() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-contract",
            "del-guard-contract",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _host_stop) = spawn_router(mock_host_router(state.clone())).await;
    let client =
        ProofMeshHostClient::new(Url::parse(&url).unwrap(), Some(HOST_TOKEN.into())).unwrap();
    let base = DispatchGuardRequest {
        guard_id: "not-a-uuid".into(),
        delivery_id: "del-guard-contract".into(),
        work_version: 1,
        lease_epoch: 1,
        manifest_version: "0.1.0".into(),
        bench_id: "lean4".into(),
        kind: "theorem".into(),
        content_sha256: content_digest(EVEN_CONTENT),
        evidence_level: Some("l2_merged".into()),
    };

    let err = client
        .acquire_dispatch_guard("goldbach", "L-guard-contract", &base)
        .await
        .unwrap_err();
    assert!(
        matches!(err, TransportError::HttpStatus { status: 400, .. }),
        "{err:?}"
    );
    {
        let host = state.lock().unwrap();
        assert_eq!(host.guard_acquire_attempts, 1);
        assert_eq!(host.invalid_guard_requests, 1);
        assert_eq!(host.guard_acquires, 0);
        assert!(host.active_guards.is_empty());
    }

    let guard_id = uuid::Uuid::new_v4().to_string();
    let request = DispatchGuardRequest {
        guard_id: guard_id.clone(),
        ..base
    };
    client
        .acquire_dispatch_guard("goldbach", "L-guard-contract", &request)
        .await
        .unwrap();
    // Releasing the same guard under another work is refused.
    let wrong = client
        .release_dispatch_guard("goldbach", "L-other-work", &guard_id)
        .await
        .unwrap_err();
    assert!(
        matches!(wrong, TransportError::HttpStatus { status: 409, .. }),
        "{wrong:?}"
    );
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.invalid_guard_releases, 1);
        assert_eq!(host.guard_releases, 0);
    }
    client
        .release_dispatch_guard("goldbach", "L-guard-contract", &guard_id)
        .await
        .unwrap();
    // Repeated release is idempotent through the tombstone.
    client
        .release_dispatch_guard("goldbach", "L-guard-contract", &guard_id)
        .await
        .unwrap();
    let host = state.lock().unwrap();
    assert!(host.active_guards.is_empty());
    assert_eq!(host.guard_releases, 2);
    assert_eq!(host.guard_release_replays, 1);
    assert_eq!(host.guard_release_unknown, 0);
}
