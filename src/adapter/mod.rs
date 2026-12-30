//! Offline, durable Goldbach submission intent state machine.
//!
//! This module never performs network I/O. It records eligibility, emits
//! intents for a separately controlled gateway, and reconciles synthetic facts.

mod events;
mod facts;
mod queries;
mod store;
mod writer;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub(crate) use queries::WorkIds;
pub(crate) use store::migrate_receipts;

const STATE_SCHEMA: u32 = 1;

pub(crate) const EXPECTED_EVIDENCE: &str = "l2_merged";

// Legacy replay fixtures omit this field. They can only describe the first attempt.
fn first_attempt() -> u32 {
    1
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
struct Retraction {
    through_version: u64,
    through_position: u64,
}

fn valid_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':' | b'.'))
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Stable business key for one project/delivery/final-merge identity.
pub fn submission_key(project_id: &str, delivery_id: &str, merge_version: u64) -> String {
    let binding = serde_json::to_vec(&(project_id, delivery_id, merge_version))
        .expect("string tuple serialization cannot fail");
    format!("submit:{delivery_id}:{}", &sha256_hex(&binding)[..32])
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Writer {
    pub id: String,
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectGrant {
    pub project_id: String,
    pub authorization_version: u64,
    pub authorized: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayEvent {
    pub schema_version: u8,
    pub event_id: String,
    pub project_id: String,
    pub delivery_id: String,
    pub kind: String,
    pub root: bool,
    pub evidence_level: String,
    pub merge_version: u64,
    pub source_sha256: String,
    pub authorization_version: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventEnvelope {
    pub position: u64,
    pub event: GatewayEvent,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnoreReason {
    NotAcceptedDelivery,
    RetractionWithoutTrackedIntent,
    Retracted,
    NotRootDelivery,
    NotFinalEvidence,
    ZeroMergeVersion,
    ProjectNotAuthorized,
    AuthorizationVersionMismatch,
    StaleMergeVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Disposition {
    Ignored { reason: IgnoreReason },
    NeedsRecheck { key: String },
    AlreadyTracked { key: String },
    RetractionRecorded { key: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventReceipt {
    pub event_id: String,
    pub position: u64,
    pub disposition: Disposition,
    pub deduplicated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SubmissionStatus {
    AwaitingRecheck,
    Pending,
    Dispatching,
    RetryScheduled,
    UncertainAwaitingQuery,
    Paused,
    Reconciled,
    FailedTerminal,
    Superseded,
    Withdrawn,
}

impl SubmissionStatus {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Reconciled | Self::FailedTerminal | Self::Superseded | Self::Withdrawn
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfficialReceipt {
    /// Empty only for offline replay or legacy records with no unambiguous desk.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub desk: String,
    pub receipt_id: String,
    pub source_sha256: String,
    pub observed_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Submission {
    pub key: String,
    pub project_id: String,
    pub delivery_id: String,
    pub merge_version: u64,
    pub source_sha256: String,
    pub authorization_version: u64,
    pub origin_event_id: String,
    pub status: SubmissionStatus,
    pub attempts: u32,
    pub next_retry_at_ms: Option<u64>,
    pub last_error: Option<String>,
    pub official_receipt: Option<OfficialReceipt>,
    /// Host dispatch guard persisted before acquisition. While present, never
    /// start another submit; recovery must reconcile the attempt and release it.
    #[serde(default)]
    pub dispatch_guard_id: Option<String>,
    #[serde(default)]
    pub dispatch_guard_work_id: Option<String>,
    #[serde(default)]
    pub dispatch_guard_project_id: Option<String>,
    #[serde(default)]
    pub dispatch_guard_host_digest: Option<String>,
    #[serde(default)]
    pub dispatch_guard_phase: Option<DispatchGuardPhase>,
    #[serde(default)]
    pub dispatch_prior_status: Option<SubmissionStatus>,
    #[serde(default)]
    pub dispatch_prior_attempts: Option<u32>,
    #[serde(default)]
    pub dispatch_prior_next_retry_at_ms: Option<u64>,
    #[serde(default)]
    pub dispatch_account: Option<String>,
    /// A positive receipt was observed but ownership could not be committed.
    /// A subsequent negative status is insufficient to authorize another send.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dispatch_conflicted: bool,
    /// Absent on pre-upgrade checkpoints. Never infer a lease from current settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_binding: Option<DispatchBinding>,
    pub withdrawn: bool,
    pub superseded_by_version: Option<u64>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchBinding {
    Single(String),
    Lease(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchGuardPhase {
    Acquiring,
    Sending,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalVersion {
    pub merge_version: u64,
    pub delivery_id: String,
    pub source_sha256: String,
    pub event_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SeenEvent {
    fingerprint: String,
    receipt: EventReceipt,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdapterConfig {
    pub max_attempts: u32,
    pub backoff_base_ms: u64,
    pub backoff_max_ms: u64,
    pub circuit_failure_threshold: u32,
    pub circuit_cooldown_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryReason {
    OutcomeUnknown,
    WithdrawnWhileInFlight,
    SupersededWhileInFlight,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Effect {
    None,
    GatewaySendReady {
        key: String,
    },
    DispatchRecorded {
        key: String,
        attempt: u32,
    },
    QueryGateway {
        key: String,
        attempt: u32,
        reason: QueryReason,
    },
    RetryScheduled {
        key: String,
        at_ms: u64,
        attempt: u32,
    },
    Deferred {
        key: String,
        until_ms: u64,
    },
    BlockedByAuthorization {
        key: String,
    },
    Reconciled {
        key: String,
        receipt_id: String,
    },
    DeadLettered {
        key: String,
        reason: String,
    },
    Superseded {
        key: String,
        by_version: u64,
    },
    Withdrawn {
        key: String,
    },
    GatewayOffline {
        until_ms: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "fact", rename_all = "snake_case")]
pub enum GatewayFact {
    RecheckConfirmed {
        key: String,
        delivery_id: String,
        merge_version: u64,
        source_sha256: String,
    },
    DispatchStarted {
        key: String,
    },
    OutcomeUnknown {
        key: String,
        #[serde(default = "first_attempt")]
        attempt: u32,
    },
    ConfirmedAbsent {
        key: String,
        #[serde(default = "first_attempt")]
        attempt: u32,
        http_status: u16,
        retry_after_ms: Option<u64>,
    },
    StatusNotFound {
        key: String,
        #[serde(default = "first_attempt")]
        attempt: u32,
    },
    StatusRejected {
        key: String,
        #[serde(default = "first_attempt")]
        attempt: u32,
        reason: String,
    },
    Receipt {
        key: String,
        receipt_id: String,
        source_sha256: String,
    },
    GatewayOffline {
        until_ms: u64,
    },
    GatewayOnline,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterError {
    Fenced,
    InvalidInput(&'static str),
    InvalidEvent(String),
    ClockRegression,
    UnknownSubmission(String),
    InvalidTransition {
        key: String,
        status: SubmissionStatus,
    },
    SourceMismatch(String),
    ReceiptConflict(String),
    EventIdConflict(String),
    PositionCollision(u64),
    Persistence(String),
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fenced => write!(f, "writer epoch is fenced"),
            Self::InvalidInput(reason) => write!(f, "invalid input: {reason}"),
            Self::InvalidEvent(reason) => write!(f, "invalid event: {reason}"),
            Self::ClockRegression => write!(f, "timestamp precedes persisted state"),
            Self::UnknownSubmission(key) => write!(f, "unknown submission key: {key}"),
            Self::InvalidTransition { key, status } => {
                write!(f, "invalid transition for {key} from {status:?}")
            }
            Self::SourceMismatch(key) => write!(f, "source digest does not match {key}"),
            Self::ReceiptConflict(key) => write!(f, "different receipt already recorded for {key}"),
            Self::EventIdConflict(id) => write!(f, "event id reused with different payload: {id}"),
            Self::PositionCollision(position) => {
                write!(
                    f,
                    "stream position {position} already belongs to another event"
                )
            }
            Self::Persistence(reason) => write!(f, "persistence error: {reason}"),
        }
    }
}

impl std::error::Error for AdapterError {}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Adapter {
    schema_version: u32,
    pub writer: Writer,
    pub config: AdapterConfig,
    pub projects: BTreeMap<String, ProjectGrant>,
    pub final_versions: BTreeMap<String, FinalVersion>,
    pub submissions: BTreeMap<String, Submission>,
    #[serde(skip)]
    store: Option<store::Checkpoint>,
    #[serde(default)]
    retractions: BTreeMap<String, BTreeMap<String, Retraction>>,
    event_receipts: BTreeMap<String, SeenEvent>,
    positions: BTreeMap<u64, String>,
    pub contiguous_position: u64,
    pub consecutive_retryable_failures: u32,
    pub circuit_open_until_ms: Option<u64>,
    pub gateway_offline_until_ms: Option<u64>,
    pub updated_at_ms: u64,
}
