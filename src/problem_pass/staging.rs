use super::{ratio_vector, StagedProblemPass};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub const STAGING_SCHEMA_VERSION: u64 = 2;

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
