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

mod archived_submissions;
mod authorization;
mod catalogue_sync;
mod checkout;
mod congestion_and_breaker;
#[path = "../regression/congestion_scan.rs"]
mod congestion_scan;
mod delivery_validation;
mod dispatch_guards;
mod dispatch_recovery;
mod distributions;
mod full_cutover;
mod guard_recovery;
mod http_guards;
mod mock_goldbach;
mod mock_host;
mod pagination;
mod priority_sync;
mod roster;
mod runtime_locking;
mod sending_crash;
mod settlement_ledger;
#[path = "../regression/settlement_pagination.rs"]
mod settlement_pagination;
mod settlement_push;
mod settlement_recovery;
#[path = "../regression/settlement_reliability.rs"]
mod settlement_reliability;
mod verdict_replay;

use mock_goldbach::mock_goldbach_router;
use mock_host::mock_host_router;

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

#[track_caller]
fn assert_fenced<T>(result: Result<T, RuntimeError>) {
    assert!(matches!(
        result,
        Err(RuntimeError::Adapter(AdapterError::Fenced))
    ));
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
