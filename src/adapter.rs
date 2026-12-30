//! Offline, durable Goldbach submission intent state machine.
//!
//! This module never performs network I/O. It records eligibility, emits
//! intents for a separately controlled gateway, and reconciles synthetic facts.

use crate::goldbach_retry::{classify_http_error, Backoff, ErrorClass};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
mod facts;
mod store;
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

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && value.bytes().any(|b| b != b'0')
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

impl Writer {
    pub fn new(id: impl Into<String>, epoch: u64) -> Result<Self, AdapterError> {
        let id = id.into();
        if !valid_id(&id) || epoch == 0 {
            return Err(AdapterError::InvalidInput(
                "invalid writer identity or epoch",
            ));
        }
        Ok(Self { id, epoch })
    }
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
    pub withdrawn: bool,
    pub superseded_by_version: Option<u64>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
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

impl AdapterConfig {
    pub fn validate(&self) -> Result<(), AdapterError> {
        if self.backoff_base_ms == 0
            || self.backoff_max_ms < self.backoff_base_ms
            || self.max_attempts == 0
            || self.circuit_failure_threshold == 0
            || self.circuit_cooldown_ms == 0
        {
            return Err(AdapterError::InvalidInput("invalid adapter configuration"));
        }
        Ok(())
    }
}

impl Default for AdapterConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff_base_ms: 2_000,
            backoff_max_ms: 300_000,
            circuit_failure_threshold: 3,
            circuit_cooldown_ms: 30_000,
        }
    }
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

/// A track only matches a project ID. A work ID can also be a delivery ID.
#[derive(Default)]
pub(crate) struct WorkIds<T> {
    pub(crate) tracks: BTreeSet<T>,
    pub(crate) deliveries: BTreeSet<T>,
}

impl<T: Ord + std::borrow::Borrow<str>> WorkIds<T> {
    pub(crate) fn matches(&self, track: &str, delivery: Option<&str>, work: &str) -> bool {
        self.tracks.contains(track)
            || self.deliveries.contains(work)
            || delivery.is_some_and(|id| self.deliveries.contains(id))
    }
}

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

impl Adapter {
    pub fn new(writer_id: impl Into<String>, epoch: u64) -> Result<Self, AdapterError> {
        let writer = Writer::new(writer_id, epoch)?;
        Ok(Self {
            schema_version: STATE_SCHEMA,
            writer,
            config: AdapterConfig::default(),
            projects: BTreeMap::new(),
            final_versions: BTreeMap::new(),
            submissions: BTreeMap::new(),
            store: None,
            retractions: BTreeMap::new(),
            event_receipts: BTreeMap::new(),
            positions: BTreeMap::new(),
            contiguous_position: 0,
            consecutive_retryable_failures: 0,
            circuit_open_until_ms: None,
            gateway_offline_until_ms: None,
            updated_at_ms: 0,
        })
    }

    pub fn with_config(mut self, config: AdapterConfig) -> Self {
        self.config = config;
        self
    }

    pub fn try_with_config(mut self, config: AdapterConfig) -> Result<Self, AdapterError> {
        config.validate()?;
        self.config = config;
        Ok(self)
    }

    fn check_settings(&self) -> Result<(), AdapterError> {
        Writer::new(self.writer.id.clone(), self.writer.epoch)?;
        self.config.validate()
    }

    /// Return all in-flight or uncertain submissions that require an
    /// authoritative gateway status query before any further transition.
    pub fn pending_queries(&self) -> Vec<Effect> {
        let mut effects = Vec::new();
        for sub in self.submissions.values() {
            let reason = match sub.status {
                SubmissionStatus::UncertainAwaitingQuery => {
                    if sub.withdrawn {
                        Some(QueryReason::WithdrawnWhileInFlight)
                    } else if sub.superseded_by_version.is_some() {
                        Some(QueryReason::SupersededWhileInFlight)
                    } else {
                        Some(QueryReason::OutcomeUnknown)
                    }
                }
                SubmissionStatus::Dispatching => {
                    if sub.withdrawn {
                        Some(QueryReason::WithdrawnWhileInFlight)
                    } else if sub.superseded_by_version.is_some() {
                        Some(QueryReason::SupersededWhileInFlight)
                    } else {
                        None
                    }
                }
                _ => None,
            };
            if let Some(reason) = reason {
                effects.push(Effect::QueryGateway {
                    key: sub.key.clone(),
                    attempt: sub.attempts,
                    reason,
                });
            }
        }
        effects
    }

    /// Collect all prior official receipt IDs already recorded for `project_id`
    /// (excluding `exclude_key`) across both in-memory submissions and SQLite
    /// `reconciled_receipts` / `submissions_archive`.
    pub fn prior_receipt_ids_for_track(
        &self,
        project_id: &str,
        exclude_key: &str,
    ) -> Result<BTreeSet<String>, AdapterError> {
        self.prior_receipts_on_desk(project_id, exclude_key, "")
    }

    pub(crate) fn prior_receipts_on_desk(
        &self,
        project_id: &str,
        exclude_key: &str,
        desk: &str,
    ) -> Result<BTreeSet<String>, AdapterError> {
        let mut ids: BTreeSet<String> = self
            .submissions
            .values()
            .filter(|s| s.project_id == project_id && s.key != exclude_key)
            .filter_map(|s| s.official_receipt.as_ref())
            .filter(|r| r.matches_desk(desk))
            .map(|r| r.receipt_id.clone())
            .collect();
        let ledger = store::Ledger::open(self.store.as_ref())?;
        ids.extend(ledger.receipt_ids_for_project(project_id, exclude_key, desk)?);
        Ok(ids)
    }

    /// Index the current checkpoint once per scan, borrowing active submission IDs.
    pub(crate) fn pushback_ids(&self) -> (WorkIds<&str>, WorkIds<&str>) {
        let mut started = WorkIds::default();
        let mut received = WorkIds::default();
        for sub in self.submissions.values() {
            if sub.attempts > 0 {
                started.tracks.insert(sub.project_id.as_str());
                started.deliveries.insert(sub.delivery_id.as_str());
            }
            if sub.status == SubmissionStatus::Reconciled {
                received.tracks.insert(sub.project_id.as_str());
                received.deliveries.insert(sub.delivery_id.as_str());
            }
        }
        (started, received)
    }

    /// Resolve the original `authorization_version` for `key` across both
    /// active in-memory submissions and archived SQLite `submissions_archive`.
    pub(crate) fn submission_authorization_version(
        &self,
        key: &str,
    ) -> Result<Option<u64>, AdapterError> {
        if let Some(sub) = self.submissions.get(key) {
            return Ok(Some(sub.authorization_version));
        }
        let ledger = store::Ledger::open(self.store.as_ref())?;
        ledger.submission_authorization_version(key)
    }

    /// Count of terminal submissions archived out of `checkpoint.data` into SQLite.
    pub(crate) fn archived_submission_count(&self) -> Result<usize, AdapterError> {
        store::Ledger::open(self.store.as_ref())?.archived_submission_count()
    }

    fn ensure_writer(&self, actor: &Writer) -> Result<(), AdapterError> {
        self.check_settings()?;
        if self.schema_version != STATE_SCHEMA || self.writer != *actor {
            return Err(AdapterError::Fenced);
        }
        Ok(())
    }

    fn check_clock(&self, now_ms: u64) -> Result<(), AdapterError> {
        if now_ms < self.updated_at_ms {
            Err(AdapterError::ClockRegression)
        } else {
            Ok(())
        }
    }

    pub fn authorize_project(
        &mut self,
        actor: &Writer,
        grant: ProjectGrant,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if !valid_id(&grant.project_id) || grant.authorization_version == 0 {
            return Err(AdapterError::InvalidInput("invalid project grant"));
        }
        if grant.authorized {
            for sub in self.submissions.values_mut() {
                if sub.project_id == grant.project_id
                    && sub.authorization_version == grant.authorization_version
                    && sub.status == SubmissionStatus::Paused
                {
                    sub.status = SubmissionStatus::AwaitingRecheck;
                    sub.updated_at_ms = now_ms;
                }
            }
        }
        self.projects.insert(grant.project_id.clone(), grant);
        self.updated_at_ms = now_ms;
        Ok(())
    }

    /// Transfer the single-writer role. Epochs only move forward; a rolled-back
    /// binary may take over again only with a fresh, higher epoch.
    pub fn takeover(
        &mut self,
        actor: &Writer,
        next: Writer,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if next.epoch <= self.writer.epoch {
            return Err(AdapterError::InvalidInput("writer epoch must increase"));
        }
        Writer::new(next.id.clone(), next.epoch)?;
        self.writer = next;
        self.updated_at_ms = now_ms;
        Ok(())
    }

    fn authorized_for(&self, sub: &Submission) -> bool {
        self.projects.get(&sub.project_id).is_some_and(|grant| {
            grant.authorized && grant.authorization_version == sub.authorization_version
        })
    }

    fn validate_event_shape(&self, envelope: &EventEnvelope) -> Result<(), AdapterError> {
        if envelope.position == 0 {
            return Err(AdapterError::InvalidEvent(
                "position must be positive".into(),
            ));
        }
        let event = &envelope.event;
        if event.schema_version != 1
            || !valid_id(&event.event_id)
            || !valid_id(&event.project_id)
            || !valid_id(&event.delivery_id)
            || event.authorization_version == 0
            || event.kind.len() > 128
        {
            return Err(AdapterError::InvalidEvent("invalid envelope fields".into()));
        }
        if event.kind == "delivery.accepted" && !valid_digest(&event.source_sha256) {
            return Err(AdapterError::InvalidEvent(
                "source_sha256 must be 64 lowercase non-zero hex characters".into(),
            ));
        }
        Ok(())
    }

    pub fn ingest(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ingest_from_feed(actor, envelope, now_ms)
    }

    pub(crate) fn ingest_from_feed(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        self.validate_event_shape(&envelope)?;
        let fingerprint = sha256_hex(
            &serde_json::to_vec(&envelope)
                .map_err(|e| AdapterError::InvalidEvent(e.to_string()))?,
        );
        let event = &envelope.event;
        let ledger = store::Ledger::open(self.store.as_ref())?;
        let seen = match self.event_receipts.get(&event.event_id) {
            Some(previous) => Some(previous.clone()),
            None => ledger.receipt(&event.event_id)?,
        };
        if let Some(previous) = seen {
            if previous.fingerprint != fingerprint {
                return Err(AdapterError::EventIdConflict(event.event_id.clone()));
            }
            let mut receipt = previous.receipt.clone();
            receipt.deduplicated = true;
            return Ok(receipt);
        }
        if self.positions.contains_key(&envelope.position) || ledger.contains(envelope.position)? {
            return Err(AdapterError::PositionCollision(envelope.position));
        }
        // Finish all fallible reads before mutating the intent or the cursor.
        let mut cursor = self.contiguous_position;
        if cursor.checked_add(1) == Some(envelope.position) {
            cursor = envelope.position;
            while let Some(next) = cursor.checked_add(1) {
                if !self.positions.contains_key(&next) && !ledger.contains(next)? {
                    break;
                }
                cursor = next;
            }
        }
        let disposition = self.classify_event(event, envelope.position, now_ms)?;
        let receipt = EventReceipt {
            event_id: event.event_id.clone(),
            position: envelope.position,
            disposition,
            deduplicated: false,
        };
        self.event_receipts.insert(
            event.event_id.clone(),
            SeenEvent {
                fingerprint,
                receipt: receipt.clone(),
            },
        );
        self.positions
            .insert(envelope.position, event.event_id.clone());
        self.contiguous_position = cursor;
        self.updated_at_ms = now_ms;
        Ok(receipt)
    }

    fn classify_event(
        &mut self,
        event: &GatewayEvent,
        position: u64,
        now_ms: u64,
    ) -> Result<Disposition, AdapterError> {
        let grant = self.projects.get(&event.project_id);
        if !grant.is_some_and(|g| g.authorized) {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::ProjectNotAuthorized,
            });
        }
        if grant.map(|g| g.authorization_version) != Some(event.authorization_version) {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::AuthorizationVersionMismatch,
            });
        }
        if event.kind == "delivery.retracted" {
            let marker = self
                .retractions
                .entry(event.project_id.clone())
                .or_default()
                .entry(event.delivery_id.clone())
                .or_default();
            if event.merge_version == 0 {
                marker.through_position = marker.through_position.max(position);
            } else {
                marker.through_version = marker.through_version.max(event.merge_version);
            }
            return Ok(self.withdraw_delivery(event, now_ms));
        }
        if event.kind != "delivery.accepted" {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotAcceptedDelivery,
            });
        }
        if !event.root {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotRootDelivery,
            });
        }
        if event.evidence_level != EXPECTED_EVIDENCE {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotFinalEvidence,
            });
        }
        if event.merge_version == 0 {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::ZeroMergeVersion,
            });
        }
        if let Some(final_version) = self.final_versions.get(&event.project_id) {
            if event.merge_version < final_version.merge_version {
                return Ok(Disposition::Ignored {
                    reason: IgnoreReason::StaleMergeVersion,
                });
            }
            if event.merge_version == final_version.merge_version {
                let key =
                    submission_key(&event.project_id, &event.delivery_id, event.merge_version);
                if event.source_sha256 != final_version.source_sha256
                    || event.delivery_id != final_version.delivery_id
                {
                    return Err(AdapterError::SourceMismatch(key));
                }
                return Ok(Disposition::AlreadyTracked { key });
            }
        }
        let key = submission_key(&event.project_id, &event.delivery_id, event.merge_version);
        if let Some(existing) = self.submissions.get(&key) {
            return if existing.source_sha256 == event.source_sha256 {
                Ok(Disposition::AlreadyTracked { key })
            } else {
                Err(AdapterError::SourceMismatch(key))
            };
        }

        if self
            .retractions
            .get(&event.project_id)
            .and_then(|by_delivery| by_delivery.get(&event.delivery_id))
            .is_some_and(|r| {
                event.merge_version <= r.through_version || position <= r.through_position
            })
        {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::Retracted,
            });
        }
        for other in self.submissions.values_mut() {
            if other.project_id == event.project_id
                && other.key != key
                && other.superseded_by_version.is_none()
                && !other.status.terminal()
            {
                other.superseded_by_version = Some(event.merge_version);
                match other.status {
                    SubmissionStatus::AwaitingRecheck
                    | SubmissionStatus::Pending
                    | SubmissionStatus::Paused
                    | SubmissionStatus::RetryScheduled => {
                        other.status = SubmissionStatus::Superseded;
                        other.next_retry_at_ms = None;
                        other.last_error = Some("superseded_by_newer_final_merge".into());
                        other.updated_at_ms = now_ms;
                    }
                    _ => {}
                }
            }
        }
        let submission = Submission {
            key: key.clone(),
            project_id: event.project_id.clone(),
            delivery_id: event.delivery_id.clone(),
            merge_version: event.merge_version,
            source_sha256: event.source_sha256.clone(),
            authorization_version: event.authorization_version,
            origin_event_id: event.event_id.clone(),
            status: SubmissionStatus::AwaitingRecheck,
            attempts: 0,
            next_retry_at_ms: None,
            last_error: None,
            official_receipt: None,
            dispatch_guard_id: None,
            dispatch_guard_work_id: None,
            dispatch_guard_project_id: None,
            dispatch_guard_host_digest: None,
            dispatch_guard_phase: None,
            dispatch_prior_status: None,
            dispatch_prior_attempts: None,
            dispatch_prior_next_retry_at_ms: None,
            dispatch_account: None,
            withdrawn: false,
            superseded_by_version: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        self.submissions.insert(key.clone(), submission);
        self.final_versions.insert(
            event.project_id.clone(),
            FinalVersion {
                merge_version: event.merge_version,
                delivery_id: event.delivery_id.clone(),
                source_sha256: event.source_sha256.clone(),
                event_id: event.event_id.clone(),
            },
        );
        Ok(Disposition::NeedsRecheck { key })
    }

    fn withdraw_delivery(&mut self, event: &GatewayEvent, now_ms: u64) -> Disposition {
        let mut selected: Option<String> = None;
        for submission in self.submissions.values_mut() {
            if submission.project_id != event.project_id
                || submission.delivery_id != event.delivery_id
                || submission.status == SubmissionStatus::Reconciled
                || submission.withdrawn
                || submission.superseded_by_version.is_some()
                || (event.merge_version > 0 && submission.merge_version > event.merge_version)
            {
                continue;
            }
            submission.withdrawn = true;
            submission.updated_at_ms = now_ms;
            match submission.status {
                SubmissionStatus::AwaitingRecheck
                | SubmissionStatus::Pending
                | SubmissionStatus::Paused
                | SubmissionStatus::RetryScheduled => {
                    submission.status = SubmissionStatus::Withdrawn;
                    submission.next_retry_at_ms = None;
                    submission.last_error = Some("delivery_retracted".into());
                }
                SubmissionStatus::Dispatching | SubmissionStatus::UncertainAwaitingQuery => {
                    submission.last_error = Some("delivery_retracted_while_in_flight".into());
                }
                _ => {}
            }
            selected = Some(submission.key.clone());
        }
        match selected {
            Some(key) => Disposition::RetractionRecorded { key },
            None => Disposition::Ignored {
                reason: IgnoreReason::RetractionWithoutTrackedIntent,
            },
        }
    }
}
