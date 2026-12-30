use serde::{Deserialize, Serialize};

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

// Legacy replay fixtures omit this field. They can only describe the first attempt.
fn first_attempt() -> u32 {
    1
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
