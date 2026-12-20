//! Signed distributions settlement/reversal loop, Host settlement sink push,
//! reflux congestion scan, and task breaker evaluation.

use super::{AdapterRuntime, RuntimeError, MAX_REPORT_ATTEMPTS};
use crate::adapter::SubmissionStatus;
use crate::cutover_store::StoreError;
use crate::goldbach_report::{
    apply_report_result, build_distribution_payload, ApplyOutcome, BatchIdentity, ReportOutcome,
    Roster,
};
use crate::http_client::TransportError;
use crate::problem_pass::uid_members_for_body;
use crate::reflux_congestion::{self, CongestionSnapshot, TaskCongestionInput};
use crate::task_breaker::{self, BreakerPassOutcome, TaskFailureFacts};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

impl AdapterRuntime {
    /// Report staged passes to `/api/internal/proofmesh/distributions` with
    /// persist-before-send body/UID freezing, apply `posted`/`reversed`/`no_credit`
    /// atomically into SQLite `score_ledger_events`, and push unpushed events to
    /// `PROOFMESH_SETTLEMENT_SINK_URL` when configured.
    ///
    /// Already-finalized passes are NOT polled again unless explicitly named in
    /// `recheck_batches` (e.g. operator reversal / correction reconcile).
    pub async fn settle_tick(
        &mut self,
        recheck_batches: &[(&str, &str)],
        now: f64,
    ) -> Result<Value, RuntimeError> {
        let (Some(secret), Some(signer_uid)) = (
            self.config.report_secret.as_deref(),
            self.config.report_signer_uid,
        ) else {
            return Ok(json!({
                "state": "parked",
                "reason": "missing_report_secret_or_signer_uid"
            }));
        };
        let roster: Roster = self.store.load_roster()?;
        let recheck_set: BTreeSet<(&str, &str)> = recheck_batches.iter().copied().collect();
        let passes = self.store.list_staged_passes()?;

        let mut applied = 0usize;
        let mut reversed = 0usize;
        let mut pending = 0usize;
        let mut rate_limited = false;

        for pass in passes {
            let Some(desk) = pass.desk.as_deref() else {
                continue;
            };
            let explicit_recheck = recheck_set.contains(&(desk, pass.receipt_key.as_str()));
            if !explicit_recheck && !pass.reportable() {
                continue;
            }
            if !explicit_recheck && pass.report_attempts >= MAX_REPORT_ATTEMPTS {
                self.store.update_pass_transport(
                    desk,
                    &pass.receipt_key,
                    pass.reported,
                    pass.report_attempts,
                    true,
                    None,
                    None,
                    now,
                )?;
                continue;
            }

            let mut attempts = pass.report_attempts;
            let body = if let Some(frozen) = pass.frozen_request_body.clone() {
                frozen
            } else {
                let (Some(gap), Some(run_id), Some(version), Some(total_points)) = (
                    pass.gap.clone(),
                    pass.run_id,
                    pass.version,
                    pass.total_points,
                ) else {
                    continue;
                };
                let identity = BatchIdentity {
                    desk: desk.to_string(),
                    gap,
                    submission_id: pass.receipt_key.clone(),
                    run_id,
                    version,
                };
                let payload = build_distribution_payload(
                    &identity,
                    total_points,
                    &pass.ratio_vector,
                    &roster,
                );
                if payload.members.is_empty() {
                    continue;
                }
                let encoded = serde_json::to_string(&payload).map_err(StoreError::Json)?;
                let frozen_uids = uid_members_for_body(&encoded, &roster);
                // Persist frozen body & UID mapping BEFORE the first send.
                self.store.update_pass_transport(
                    desk,
                    &pass.receipt_key,
                    pass.reported,
                    attempts,
                    pass.report_stuck,
                    Some(&encoded),
                    frozen_uids.as_deref(),
                    now,
                )?;
                encoded
            };

            let sign_time = now.max(0.0) as u64;
            match self
                .site
                .post_distribution(signer_uid, secret, sign_time, &body)
                .await
            {
                Ok(outcome) => match &outcome {
                    ReportOutcome::Pending => {
                        attempts = attempts.saturating_add(1);
                        let stuck = attempts >= MAX_REPORT_ATTEMPTS;
                        self.store.update_pass_transport(
                            desk,
                            &pass.receipt_key,
                            false,
                            attempts,
                            stuck,
                            None,
                            None,
                            now,
                        )?;
                        pending += 1;
                    }
                    ReportOutcome::Posted { .. }
                    | ReportOutcome::Reversed
                    | ReportOutcome::NoCredit => {
                        let res = apply_report_result(
                            &self.store,
                            desk,
                            &pass.receipt_key,
                            &outcome,
                            &roster,
                            now,
                        )?;
                        if res == ApplyOutcome::Applied {
                            self.store.update_pass_transport(
                                desk,
                                &pass.receipt_key,
                                true,
                                attempts,
                                false,
                                None,
                                None,
                                now,
                            )?;
                            if matches!(outcome, ReportOutcome::Reversed) {
                                reversed += 1;
                            } else {
                                applied += 1;
                            }
                        }
                    }
                },
                Err(TransportError::RateLimited { .. }) => {
                    rate_limited = true;
                    break;
                }
                Err(_) => {
                    attempts = attempts.saturating_add(1);
                    let stuck = attempts >= MAX_REPORT_ATTEMPTS;
                    self.store.update_pass_transport(
                        desk,
                        &pass.receipt_key,
                        pass.reported,
                        attempts,
                        stuck,
                        None,
                        None,
                        now,
                    )?;
                }
            }
        }

        let pushed = self.push_unpushed_settlements(now).await?;
        Ok(json!({
            "applied": applied,
            "reversed": reversed,
            "pending": pending,
            "rate_limited": rate_limited,
            "host_events_pushed": pushed
        }))
    }

    async fn push_unpushed_settlements(&self, now: f64) -> Result<usize, RuntimeError> {
        let Some(sink_url) = &self.config.settlement_sink_url else {
            return Ok(0);
        };
        let mut pushed = 0usize;
        for event in self.store.unpushed_ledger_events()? {
            match self.host.push_settlement_event(sink_url, &event).await {
                Ok(_) => {
                    self.store.mark_ledger_event_pushed(&event.event_id, now)?;
                    pushed += 1;
                }
                Err(_) => break,
            }
        }
        Ok(pushed)
    }

    /// Evaluate reflux congestion against ProofMesh `/api/v4/projects/{project}/work`
    /// and local `Adapter` submissions, persisting the snapshot to SQLite.
    pub async fn congestion_tick(&self, now: f64) -> Result<CongestionSnapshot, RuntimeError> {
        let mut inputs = BTreeMap::new();
        let mut after: Option<String> = None;
        for _ in 0..200 {
            let page = self
                .host
                .list_work(&self.config.project_id, after.as_deref(), 50)
                .await?;
            let items = page
                .get("items")
                .or_else(|| page.get("work"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if items.is_empty() {
                break;
            }
            let mut last_id = None;
            for item in &items {
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                last_id = Some(work_id.to_string());
                let status = item["status"].as_str().unwrap_or("OPEN").to_string();
                let leaves_total = item["leaves_total"].as_i64().unwrap_or(1);
                let leaves_verified = item["leaves_verified"].as_i64().unwrap_or(
                    if status == "GOLDBACH_PROVED" || status == "MERGED" {
                        leaves_total
                    } else {
                        0
                    },
                );
                let matching_subs: Vec<_> = self
                    .adapter
                    .submissions
                    .values()
                    .filter(|s| s.delivery_id == work_id || s.origin_event_id.contains(work_id))
                    .collect();
                let pushback_started = matching_subs.iter().any(|s| s.attempts > 0);
                let received = matching_subs
                    .iter()
                    .any(|s| s.status == SubmissionStatus::Reconciled);
                inputs.insert(
                    work_id.to_string(),
                    TaskCongestionInput {
                        task_status: status,
                        leaves_total,
                        leaves_verified,
                        is_goldbach_gap: crate::is_goldbach_gap_id(work_id),
                        pushback_started,
                        received,
                    },
                );
            }
            let next_after = page["next_after"].as_str().map(str::to_string).or(last_id);
            if items.len() < 50 || next_after == after {
                break;
            }
            after = next_after;
        }
        let previous = self.store.load_congestion_snapshot()?;
        let next = reflux_congestion::scan_snapshot(
            &previous,
            now,
            &inputs,
            self.config.congestion_threshold_secs,
        );
        self.store.save_congestion_snapshot(&next, now)?;
        Ok(next)
    }

    /// Evaluate task breaker against `TaskFailureFacts` and persist snapshot to SQLite.
    pub fn breaker_tick(
        &self,
        facts: &[TaskFailureFacts],
        now: f64,
    ) -> Result<BreakerPassOutcome, RuntimeError> {
        let previous = self.store.load_breaker_snapshot()?;
        let outcome = task_breaker::run_pass(
            &previous,
            facts,
            now,
            self.config.breaker_false_threshold,
            self.config.breaker_lease_threshold,
            self.config.breaker_auto_pause,
        );
        self.store.save_breaker_snapshot(&outcome.snapshot, now)?;
        Ok(outcome)
    }
}
