use serde::{Deserialize, Serialize};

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
    pub(super) fn terminal(self) -> bool {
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
