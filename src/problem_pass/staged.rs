use crate::goldbach_report::{
    build_distribution_payload, BatchIdentity, DistributionPayload, Roster,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One captured pass: split weights and attribution frozen at capture / first send.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StagedProblemPass {
    /// Official submission_id (never the local outbox idempotency key).
    pub receipt_key: String,
    pub task_id: String,
    /// Desk scope of the batch identity `(desk, submission_id)`.
    #[serde(default)]
    pub desk: Option<String>,
    /// `member_id -> share` frozen at capture instant.
    pub ratio_vector: BTreeMap<String, f64>,
    pub captured_at: f64,
    /// True once a terminal verdict (`posted`, `reversed`, `no_credit`) was recorded.
    pub confirmed: bool,
    /// Points actually booked at confirmation (retained as history after `reversed`).
    pub confirmed_points: f64,
    /// `posted`, `reversed`, `no_credit`, or `manual`.
    #[serde(default)]
    pub confirmed_verdict: Option<String>,
    /// Per-UID awards recorded on `posted` (retained as history on `reversed`),
    /// or empty list on `no_credit`.
    #[serde(default)]
    pub confirmed_awards: Option<Vec<(u64, f64)>>,
    #[serde(default)]
    pub gap: Option<String>,
    #[serde(default)]
    pub run_id: Option<u64>,
    #[serde(default)]
    pub version: Option<u64>,
    #[serde(default)]
    pub total_points: Option<f64>,
    #[serde(default)]
    pub reported: bool,
    #[serde(default)]
    pub report_attempts: u32,
    #[serde(default)]
    pub report_stuck: bool,
    /// Exact JSON request body frozen BEFORE the first POST to `/api/internal/proofmesh/distributions`.
    #[serde(default)]
    pub frozen_request_body: Option<String>,
    /// Stable `uid -> member_id` mapping captured when `frozen_request_body` is first frozen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_uid_members: Option<Vec<(u64, String)>>,
    /// SQLite optimistic concurrency version (`staged_passes.version`).
    #[serde(skip)]
    pub row_version: i64,
}

impl Default for StagedProblemPass {
    fn default() -> Self {
        Self {
            receipt_key: String::new(),
            task_id: String::new(),
            desk: None,
            ratio_vector: BTreeMap::new(),
            captured_at: 0.0,
            confirmed: false,
            confirmed_points: 0.0,
            confirmed_verdict: None,
            confirmed_awards: None,
            gap: None,
            run_id: None,
            version: None,
            total_points: None,
            reported: false,
            report_attempts: 0,
            report_stuck: false,
            frozen_request_body: None,
            frozen_uid_members: None,
            row_version: 1,
        }
    }
}

impl StagedProblemPass {
    /// Derived from persisted fields so pre-existing receipts need no migration.
    /// Any evidence of a prior send, freeze or settlement rules out backfill.
    pub fn needs_roster_approval(&self) -> bool {
        self.ratio_vector.is_empty()
            && self.frozen_request_body.is_none()
            && self.frozen_uid_members.is_none()
            && self.report_attempts == 0
            && !self.reported
            && !self.report_stuck
            && !self.confirmed
            && self.confirmed_verdict.is_none()
            && self.confirmed_awards.is_none()
            && self.confirmed_points == 0.0
    }

    /// True when the pass has all required distributions contract fields and is eligible
    /// for outbound reporting to `/api/internal/proofmesh/distributions`.
    pub fn reportable(&self) -> bool {
        !self.confirmed
            && !self.reported
            && !self.report_stuck
            && (!self.ratio_vector.is_empty() || self.frozen_request_body.is_some())
            && self
                .desk
                .as_deref()
                .is_some_and(|d| !d.is_empty() && !d.contains(':'))
            && self.gap.as_deref().is_some_and(|g| !g.is_empty())
            && !self.receipt_key.is_empty()
            && self.run_id.is_some()
            && self.version.is_some()
            && self
                .total_points
                .is_some_and(|pts| pts.is_finite() && pts > 0.0)
    }

    pub(crate) fn distribution_payload(&self, roster: &Roster) -> Option<DistributionPayload> {
        let identity = BatchIdentity {
            desk: self.desk.clone()?,
            gap: self.gap.clone()?,
            submission_id: self.receipt_key.clone(),
            run_id: self.run_id?,
            version: self.version?,
        };
        Some(build_distribution_payload(
            &identity,
            self.total_points?,
            &self.ratio_vector,
            roster,
        ))
    }
}
