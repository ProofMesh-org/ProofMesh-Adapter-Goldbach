//! Problem-pass capture and staging, ported from `ProofMesh` `pm-data::problem_pass`.
//!
//! When an official submission reaches `Reconciled` (`REMOTE_ACCEPTED`), the pass
//! is captured together with the frozen ratio vector at capture time. Split weights
//! are never recomputed from a later roster.

use crate::goldbach_report::{
    build_distribution_payload, BatchIdentity, DistributionPayload, Roster,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub const STAGING_SCHEMA_VERSION: u64 = 2;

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

/// Equal shares for a capture-time roster or an explicitly approved snapshot.
pub(crate) fn equal_shares(roster: &Roster) -> BTreeMap<String, f64> {
    roster
        .keys()
        .map(|member| (member.clone(), 1.0 / roster.len() as f64))
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProblemPassStaging {
    pub schema_version: u64,
    pub captured_at: f64,
    pub items: Vec<StagedProblemPass>,
}

impl ProblemPassStaging {
    pub fn empty() -> Self {
        Self {
            schema_version: STAGING_SCHEMA_VERSION,
            captured_at: 0.,
            items: Vec::new(),
        }
    }

    pub fn read(value: &Value) -> Option<Self> {
        let version = value.get("schema_version").and_then(Value::as_u64)?;
        if version != 1 && version != STAGING_SCHEMA_VERSION {
            return None;
        }
        let mut doc: Self = serde_json::from_value(value.clone()).ok()?;
        doc.schema_version = STAGING_SCHEMA_VERSION;
        Some(doc)
    }

    pub fn known_keys(&self) -> BTreeSet<(Option<String>, String)> {
        self.items
            .iter()
            .map(|item| (item.desk.clone(), item.receipt_key.clone()))
            .collect()
    }
}

/// Normalize positive finite balances into cluster shares summing to 1.0.
/// Negative or non-finite balances are excluded so they never inflate positive shares.
pub fn ratio_vector(balances: &BTreeMap<String, f64>) -> BTreeMap<String, f64> {
    let positive: Vec<(&String, f64)> = balances
        .iter()
        .filter(|(_, points)| points.is_finite() && **points > 0.)
        .map(|(member, points)| (member, *points))
        .collect();
    let total: f64 = positive.iter().map(|(_, points)| *points).sum();
    if !total.is_finite() || total <= 0. {
        return BTreeMap::new();
    }
    positive
        .into_iter()
        .map(|(member, points)| (member.clone(), points / total))
        .collect()
}

/// One officially accepted batch observed on the gateway, plus optional distributions fields.
#[derive(Clone, Debug, Default)]
pub struct AcceptedPass {
    /// Official submission id (never the local outbox idempotency key).
    pub receipt_key: String,
    pub task_id: String,
    pub desk: Option<String>,
    pub gap: Option<String>,
    pub run_id: Option<u64>,
    pub version: Option<u64>,
    pub total_points: Option<f64>,
}

/// Diff accepted receipts against already-staged `(desk, receipt_key)` pairs.
pub fn stage_new_passes(
    previous: &ProblemPassStaging,
    accepted: &[AcceptedPass],
    ratios: &BTreeMap<String, f64>,
    now: f64,
) -> Vec<StagedProblemPass> {
    let mut known = previous.known_keys();
    let normalized = ratio_vector(ratios);
    let mut out = Vec::new();
    for pass in accepted {
        if pass.receipt_key.is_empty() {
            continue;
        }
        if !known.insert((pass.desk.clone(), pass.receipt_key.clone())) {
            continue;
        }
        out.push(StagedProblemPass {
            receipt_key: pass.receipt_key.clone(),
            task_id: pass.task_id.clone(),
            desk: pass.desk.clone(),
            ratio_vector: normalized.clone(),
            captured_at: now,
            confirmed: false,
            confirmed_points: 0.,
            confirmed_verdict: None,
            confirmed_awards: None,
            gap: pass.gap.clone(),
            run_id: pass.run_id,
            version: pass.version,
            total_points: pass.total_points,
            reported: false,
            report_attempts: 0,
            report_stuck: false,
            frozen_request_body: None,
            frozen_uid_members: None,
            row_version: 1,
        });
    }
    out
}

/// Resolve the member id of every UID in a frozen request body against the
/// roster captured at freeze time. Returns `None` unless every member maps.
pub fn uid_members_for_body(body: &str, roster: &Roster) -> Option<Vec<(u64, String)>> {
    let value: Value = serde_json::from_str(body).ok()?;
    let members = value.get("members")?.as_array()?;
    if members.is_empty() {
        return None;
    }
    let uid_to_member: BTreeMap<u64, &str> = roster
        .iter()
        .map(|(member, (uid, _))| (*uid, member.as_str()))
        .collect();
    let mut mapping = Vec::with_capacity(members.len());
    for member in members {
        let uid = member.get("uid")?.as_u64()?;
        let member_id = uid_to_member.get(&uid)?;
        mapping.push((uid, (*member_id).to_string()));
    }
    Some(mapping)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ratio_vector_ignores_negative_and_non_finite_balances() {
        let balances = BTreeMap::from([
            ("a".into(), 3.0),
            ("b".into(), 1.0),
            ("neg".into(), -5.0),
            ("nan".into(), f64::NAN),
        ]);
        let r = ratio_vector(&balances);
        assert_eq!(r.len(), 2);
        assert!((r["a"] - 0.75).abs() < 1e-12);
        assert!((r["b"] - 0.25).abs() < 1e-12);
    }

    #[test]
    fn frozen_uid_members_require_every_body_uid_to_map() {
        let roster: Roster = [
            ("m-a".to_string(), (101, "alice".to_string())),
            ("m-b".to_string(), (102, "bob".to_string())),
        ]
        .into_iter()
        .collect();
        let both = r#"{"members":[{"uid":101},{"uid":102}]}"#;
        assert_eq!(
            uid_members_for_body(both, &roster),
            Some(vec![(101, "m-a".to_string()), (102, "m-b".to_string())])
        );
        let partial: Roster = [("m-a".to_string(), (101, "alice".to_string()))]
            .into_iter()
            .collect();
        assert_eq!(uid_members_for_body(both, &partial), None);
        assert_eq!(uid_members_for_body(r#"{"members":[]}"#, &roster), None);
    }
}
