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
mod dispatch_eligibility;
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

// Keep the shared fixtures and their private fields in scope for all test modules.
include!("mock_state.rs");
include!("mock_gateway.rs");
include!("fixtures.rs");
