//! Offline, durable Goldbach submission intent state machine.
//!
//! This module never performs network I/O. It records eligibility, emits
//! intents for a separately controlled gateway, and reconciles synthetic facts.

mod error;
mod events;
mod facts;
mod gateway;
mod queries;
mod store;
mod submission;
mod writer;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub use error::AdapterError;
pub use gateway::{
    Disposition, Effect, EventEnvelope, EventReceipt, GatewayEvent, GatewayFact, IgnoreReason,
    QueryReason,
};
pub(crate) use queries::WorkIds;
pub(crate) use store::migrate_receipts;
pub use submission::{
    DispatchBinding, DispatchGuardPhase, FinalVersion, OfficialReceipt, Submission,
    SubmissionStatus,
};

const STATE_SCHEMA: u32 = 1;

pub(crate) const EXPECTED_EVIDENCE: &str = "l2_merged";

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
