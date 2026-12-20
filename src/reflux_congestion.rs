//! Reflux congestion detection and operator takeover list, ported from
//! `ProofMesh` `pm-data::reflux_congestion` (#726 slice 2).
//!
//! Read-only detection: alerts only once a task has remained congested past
//! `threshold_seconds`. Never dispatches or mutates submissions.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const DEFAULT_THRESHOLD_SECONDS: f64 = 7200.;
const SNAPSHOT_SCHEMA_VERSION: u64 = 1;
const COMPLETED_STATUSES: [&str; 4] = ["ACCEPTED", "MERGED", "PREFLIGHT_PASSED", "GOLDBACH_PROVED"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CongestionStage {
    /// Leaves all verified but the task never completed.
    AwaitingMerge,
    /// Completed locally but the main site never accepted the submission.
    AwaitingPushback,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CongestionRecord {
    pub task_id: String,
    pub stage: CongestionStage,
    pub verified_ratio: f64,
    pub stalled_seconds: f64,
    /// Operator hint only; this module never dispatches anything.
    pub recommended_action: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CongestionSnapshot {
    pub schema_version: u64,
    pub scanned_at: f64,
    pub threshold_seconds: f64,
    /// `task_id -> first seen congested`; carried across passes, dropped when resolved.
    pub first_seen: BTreeMap<String, f64>,
    pub records: Vec<CongestionRecord>,
}

impl Default for CongestionSnapshot {
    fn default() -> Self {
        Self::empty()
    }
}

impl CongestionSnapshot {
    pub fn empty() -> Self {
        Self {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            scanned_at: 0.,
            threshold_seconds: DEFAULT_THRESHOLD_SECONDS,
            first_seen: BTreeMap::new(),
            records: Vec::new(),
        }
    }

    pub fn read(value: &Value) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }
}

#[derive(Debug, Clone)]
pub struct TaskCongestionInput {
    pub task_status: String,
    pub leaves_total: i64,
    pub leaves_verified: i64,
    /// Only Goldbach gap tasks (`L-<slug>`) participate in main-site pushback.
    pub is_goldbach_gap: bool,
    /// A gateway submission job or submit outbox entry exists for this task.
    pub pushback_started: bool,
    /// The main site accepted or registered the current submission.
    pub received: bool,
}

impl TaskCongestionInput {
    pub fn is_congested_condition(&self) -> bool {
        if self.task_status == "ARCHIVED" {
            return false;
        }
        let completed = COMPLETED_STATUSES.contains(&self.task_status.as_str());
        let all_verified = self.leaves_total > 0 && self.leaves_verified == self.leaves_total;
        if !completed {
            return all_verified;
        }
        self.is_goldbach_gap && !self.received
    }
}

/// Pure stall gate: alert only once a task has been congested past the threshold.
pub fn reflux_stalled(now: f64, first_seen: Option<f64>, threshold_seconds: f64) -> Option<f64> {
    let first = first_seen?;
    let stalled = now - first;
    (stalled.is_finite() && stalled > threshold_seconds).then_some(stalled)
}

/// Carry first-seen history forward: preserve previous timestamps for still-congested
/// tasks, stamp newly congested tasks with `now`, drop resolved ones.
pub fn advance_first_seen(
    previous: &BTreeMap<String, f64>,
    congested: &[String],
    now: f64,
) -> BTreeMap<String, f64> {
    congested
        .iter()
        .map(|task_id| {
            (
                task_id.clone(),
                previous.get(task_id).copied().unwrap_or(now),
            )
        })
        .collect()
}

pub fn congestion_record(
    task_id: &str,
    input: &TaskCongestionInput,
    stalled_seconds: f64,
) -> CongestionRecord {
    let completed = COMPLETED_STATUSES.contains(&input.task_status.as_str());
    let ratio = if input.leaves_total > 0 {
        input.leaves_verified as f64 / input.leaves_total as f64
    } else {
        0.
    };
    let (stage, recommended_action) = if completed && !input.received {
        (
            CongestionStage::AwaitingPushback,
            if input.pushback_started {
                "reconcile-upload"
            } else {
                "dispatch-goldbach"
            },
        )
    } else {
        (CongestionStage::AwaitingMerge, "planner-audit")
    };
    CongestionRecord {
        task_id: task_id.to_string(),
        stage,
        verified_ratio: ratio,
        stalled_seconds,
        recommended_action: recommended_action.to_string(),
    }
}

/// Run one pure congestion evaluation pass against the previous snapshot.
pub fn scan_snapshot(
    previous: &CongestionSnapshot,
    now: f64,
    tasks: &BTreeMap<String, TaskCongestionInput>,
    threshold_seconds: f64,
) -> CongestionSnapshot {
    let threshold = if threshold_seconds.is_finite() && threshold_seconds > 0. {
        threshold_seconds
    } else {
        DEFAULT_THRESHOLD_SECONDS
    };
    let congested: Vec<String> = tasks
        .iter()
        .filter(|(_, input)| input.is_congested_condition())
        .map(|(id, _)| id.clone())
        .collect();
    let first_seen = advance_first_seen(&previous.first_seen, &congested, now);
    let mut records = Vec::new();
    for task_id in &congested {
        let Some(input) = tasks.get(task_id) else {
            continue;
        };
        if let Some(stalled) =
            reflux_stalled(now, previous.first_seen.get(task_id).copied(), threshold)
        {
            records.push(congestion_record(task_id, input, stalled));
        }
    }
    CongestionSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        scanned_at: now,
        threshold_seconds: threshold,
        first_seen,
        records,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalls_only_after_threshold_and_distinguishes_dispatch_vs_reconcile() {
        let input_unstarted = TaskCongestionInput {
            task_status: "GOLDBACH_PROVED".into(),
            leaves_total: 2,
            leaves_verified: 2,
            is_goldbach_gap: true,
            pushback_started: false,
            received: false,
        };
        let input_started = TaskCongestionInput {
            pushback_started: true,
            ..input_unstarted.clone()
        };
        let tasks = BTreeMap::from([
            ("L-a".into(), input_unstarted),
            ("L-b".into(), input_started),
        ]);
        let s1 = scan_snapshot(&CongestionSnapshot::empty(), 100., &tasks, 60.);
        assert!(s1.records.is_empty());
        assert_eq!(s1.first_seen.get("L-a"), Some(&100.));

        let s2 = scan_snapshot(&s1, 161., &tasks, 60.);
        assert_eq!(s2.records.len(), 2);
        assert_eq!(s2.records[0].recommended_action, "dispatch-goldbach");
        assert_eq!(s2.records[1].recommended_action, "reconcile-upload");
    }
}
