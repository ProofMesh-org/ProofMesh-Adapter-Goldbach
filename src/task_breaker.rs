//! Task breaker for poison tasks, ported from `ProofMesh` `pm-data::task_breaker`
//! (#726 slice 3).
//!
//! `STATEMENT_FALSE` counts at or above `false_threshold` (default 10) trip;
//! `LOCAL_STUCK` is recorded as a secondary signal and never trips alone.

use crate::is_goldbach_gap_id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const DEFAULT_FALSE_THRESHOLD: i64 = 10;
pub const DEFAULT_LEASE_THRESHOLD: i64 = 5;
pub const FALSE_CLASS: &str = "STATEMENT_FALSE";
pub const STUCK_CLASS: &str = "LOCAL_STUCK";
const SNAPSHOT_SCHEMA_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskFailureFacts {
    pub task_id: String,
    pub false_count: i64,
    pub stuck_count: i64,
    pub active_leases: i64,
    #[serde(default)]
    pub reset_through: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakerRecord {
    pub task_id: String,
    pub false_count: i64,
    pub stuck_count: i64,
    pub active_leases: i64,
    pub lease_backlog: bool,
    /// Operator hint only; resuming or pruning stays a planner decision.
    pub recommended_action: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TripState {
    pub tripped_at: f64,
    pub false_count_at_trip: i64,
    pub paused_by_breaker: bool,
    #[serde(default)]
    pub reset_through: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BreakerSnapshot {
    pub schema_version: u64,
    pub scanned_at: f64,
    pub false_threshold: i64,
    pub lease_threshold: i64,
    pub records: Vec<BreakerRecord>,
    pub trip_state: BTreeMap<String, TripState>,
}

impl Default for BreakerSnapshot {
    fn default() -> Self {
        Self::empty()
    }
}

impl BreakerSnapshot {
    pub fn empty() -> Self {
        Self {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            scanned_at: 0.,
            false_threshold: DEFAULT_FALSE_THRESHOLD,
            lease_threshold: DEFAULT_LEASE_THRESHOLD,
            records: Vec::new(),
            trip_state: BTreeMap::new(),
        }
    }

    pub fn read(value: &Value) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BreakerPassOutcome {
    pub snapshot: BreakerSnapshot,
    pub alerts: Vec<String>,
    pub paused_now: Vec<String>,
}

pub fn facts_trip(facts: &TaskFailureFacts, false_threshold: i64) -> bool {
    facts.false_count >= false_threshold
}

pub fn should_alert(previous: Option<&TripState>, facts: &TaskFailureFacts) -> bool {
    match previous {
        None => true,
        Some(prev) => {
            facts.reset_through != prev.reset_through
                || facts.false_count > prev.false_count_at_trip
        }
    }
}

pub fn advance_trip_state(
    previous: &BTreeMap<String, TripState>,
    tripped: &[TaskFailureFacts],
    now: f64,
) -> BTreeMap<String, TripState> {
    tripped
        .iter()
        .map(|facts| {
            let prior = previous
                .get(&facts.task_id)
                .filter(|entry| entry.reset_through == facts.reset_through);
            let state = TripState {
                tripped_at: prior.map_or(now, |entry| entry.tripped_at),
                false_count_at_trip: facts.false_count,
                paused_by_breaker: prior.is_some_and(|entry| entry.paused_by_breaker),
                reset_through: facts.reset_through,
            };
            (facts.task_id.clone(), state)
        })
        .collect()
}

fn breaker_record(facts: &TaskFailureFacts, lease_threshold: i64) -> BreakerRecord {
    BreakerRecord {
        task_id: facts.task_id.clone(),
        false_count: facts.false_count,
        stuck_count: facts.stuck_count,
        active_leases: facts.active_leases,
        lease_backlog: facts.active_leases >= lease_threshold,
        recommended_action: "planner-audit".to_string(),
    }
}

/// Evaluate one task-breaker pass against the previous snapshot.
pub fn run_pass(
    previous: &BreakerSnapshot,
    facts: &[TaskFailureFacts],
    now: f64,
    false_threshold: i64,
    lease_threshold: i64,
    auto_pause: bool,
) -> BreakerPassOutcome {
    let false_threshold = false_threshold.max(1);
    let lease_threshold = lease_threshold.max(1);
    let mut tripped: Vec<TaskFailureFacts> = facts
        .iter()
        .filter(|f| facts_trip(f, false_threshold))
        .cloned()
        .collect();
    tripped.sort_by(|a, b| a.task_id.cmp(&b.task_id));

    let mut alerts = Vec::new();
    for item in &tripped {
        if should_alert(previous.trip_state.get(&item.task_id), item) {
            alerts.push(item.task_id.clone());
        }
    }
    let mut trip_state = advance_trip_state(&previous.trip_state, &tripped, now);
    let mut paused_now = Vec::new();
    if auto_pause {
        for item in &tripped {
            if !is_goldbach_gap_id(&item.task_id) {
                continue;
            }
            if let Some(entry) = trip_state.get_mut(&item.task_id) {
                if !entry.paused_by_breaker {
                    entry.paused_by_breaker = true;
                    paused_now.push(item.task_id.clone());
                }
            }
        }
    }
    let records = tripped
        .iter()
        .map(|f| breaker_record(f, lease_threshold))
        .collect();
    BreakerPassOutcome {
        snapshot: BreakerSnapshot {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            scanned_at: now,
            false_threshold,
            lease_threshold,
            records,
            trip_state,
        },
        alerts,
        paused_now,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedupes_alerts_within_window_and_re_alerts_on_growth_or_reset() {
        let f1 = TaskFailureFacts {
            task_id: "L-poison".into(),
            false_count: 10,
            stuck_count: 2,
            active_leases: 6,
            reset_through: 0,
        };
        let out1 = run_pass(
            &BreakerSnapshot::empty(),
            std::slice::from_ref(&f1),
            100.,
            10,
            5,
            true,
        );
        assert_eq!(out1.alerts, ["L-poison"]);
        assert_eq!(out1.paused_now, ["L-poison"]);
        assert!(out1.snapshot.records[0].lease_backlog);

        let out2 = run_pass(&out1.snapshot, std::slice::from_ref(&f1), 120., 10, 5, true);
        assert!(out2.alerts.is_empty());
        assert!(out2.paused_now.is_empty());

        let f_grow = TaskFailureFacts {
            false_count: 11,
            ..f1
        };
        let out3 = run_pass(&out2.snapshot, &[f_grow], 140., 10, 5, true);
        assert_eq!(out3.alerts, ["L-poison"]);
        assert!(out3.paused_now.is_empty());
    }
}
