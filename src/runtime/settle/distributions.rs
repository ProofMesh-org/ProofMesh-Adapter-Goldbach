use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::StoreError;
use crate::goldbach_report::{apply_report_result, ApplyOutcome, ReportOutcome};
use crate::http_client::TransportError;
use crate::problem_pass::uid_members_for_body;
use crate::runtime::MAX_REPORT_ATTEMPTS;
use serde_json::{json, Value};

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
        let started = std::time::Instant::now();
        // A long queue can outlive the signing window. Use the actual send
        // and response times relative to the injected tick clock.
        let current_time = || now + started.elapsed().as_secs_f64();
        let (_lock, _) = self.lock_tick()?;
        let (Some(secret), Some(signer_uid)) = (
            self.config.report_secret.as_deref(),
            self.config.report_signer_uid,
        ) else {
            let (pushed, push_errors) = self.push_unpushed_settlements(now).await?;
            return Ok(json!({
                "state": "parked",
                "reason": "missing_report_secret_or_signer_uid",
                "host_events_pushed": pushed,
                "host_push_errors": push_errors
            }));
        };
        // Site throttling pauses even explicit rechecks. Leave the independent
        // Host ledger drain at the end of the tick available during cooldown.
        let mut reports = if self.store.distribution_retry_after()? > now {
            None
        } else {
            Some((
                self.sync_roster_from_host().await?,
                self.store.pending_passes(recheck_batches, now)?,
            ))
        };

        let mut applied = 0usize;
        let mut reversed = 0usize;
        let mut pending = 0usize;
        let mut errors = 0usize;
        let mut unreportable_passes = 0usize;
        let mut missing_roster_skips = 0usize;
        let mut pending_roster_approvals = 0usize;
        let mut rate_limited = reports.is_none();

        while let Some((roster, passes)) = reports.as_mut() {
            let Some((pass, explicit_recheck)) = passes.next_pass()? else {
                break;
            };
            let Some(desk) = pass.desk.as_deref() else {
                continue;
            };
            if pass.needs_roster_approval() {
                pending_roster_approvals += 1;
                missing_roster_skips += 1;
                unreportable_passes += 1;
                continue;
            }
            if !explicit_recheck && !pass.reportable() {
                if !pass.confirmed && !pass.reported && !pass.report_stuck {
                    unreportable_passes += 1;
                }
                continue;
            }
            let mut row_version = pass.row_version;
            if !explicit_recheck && pass.report_attempts >= MAX_REPORT_ATTEMPTS {
                self.store.update_pass_transport(
                    desk,
                    &pass.receipt_key,
                    row_version,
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
                let Some(payload) = pass.distribution_payload(roster) else {
                    continue;
                };
                if payload.members.is_empty() {
                    missing_roster_skips += 1;
                    continue;
                }
                let encoded = serde_json::to_string(&payload).map_err(StoreError::Json)?;
                let frozen_uids = uid_members_for_body(&encoded, roster);
                // Persist frozen body & UID mapping BEFORE the first send.
                if let Some(next_version) = self.store.update_pass_transport(
                    desk,
                    &pass.receipt_key,
                    row_version,
                    pass.reported,
                    attempts,
                    pass.report_stuck,
                    Some(&encoded),
                    frozen_uids.as_deref(),
                    now,
                )? {
                    row_version = next_version;
                }
                encoded
            };

            let sign_time = current_time().max(0.0) as u64;
            match self
                .site
                .post_distribution(signer_uid, secret, sign_time, &body)
                .await
            {
                Ok(outcome) => match &outcome {
                    ReportOutcome::Pending => {
                        // An inconclusive explicit recheck cannot reopen or
                        // reschedule a terminal or previously stopped pass.
                        if !pass.confirmed && !pass.reported && !pass.report_stuck {
                            if let Err(err) = self.store.defer_pending_report(
                                desk,
                                &pass.receipt_key,
                                row_version,
                                current_time(),
                            ) {
                                eprintln!(
                                    "settle batch ({desk}, {}) failed to save poll delay: {err}",
                                    pass.receipt_key
                                );
                                errors += 1;
                                continue;
                            }
                        }
                        pending += 1;
                    }
                    ReportOutcome::Posted { .. }
                    | ReportOutcome::Reversed
                    | ReportOutcome::NoCredit => {
                        match apply_report_result(
                            &self.store,
                            desk,
                            &pass.receipt_key,
                            &outcome,
                            roster,
                            now,
                        ) {
                            Ok(ApplyOutcome::Applied) => {
                                if matches!(outcome, ReportOutcome::Reversed) {
                                    reversed += 1;
                                } else {
                                    applied += 1;
                                }
                            }
                            Ok(ApplyOutcome::NotApplied) => {}
                            Err(err) => {
                                // Isolate per-batch contract/conflict failures so one
                                // poisoned batch cannot starve other batches or skip
                                // `push_unpushed_settlements`.
                                eprintln!(
                                    "settle batch ({desk}, {}) failed to apply verdict: {err}",
                                    pass.receipt_key
                                );
                                attempts = attempts.saturating_add(1);
                                let stuck = attempts >= MAX_REPORT_ATTEMPTS;
                                self.store.update_pass_transport(
                                    desk,
                                    &pass.receipt_key,
                                    row_version,
                                    pass.reported,
                                    attempts,
                                    stuck,
                                    None,
                                    None,
                                    now,
                                )?;
                                errors += 1;
                            }
                        }
                    }
                },
                Err(TransportError::RateLimited { retry_after_secs }) => {
                    self.store
                        .defer_distributions(current_time(), retry_after_secs)?;
                    rate_limited = true;
                    break;
                }
                Err(err) => {
                    eprintln!(
                        "settle batch ({desk}, {}) transport error: {err}",
                        pass.receipt_key
                    );
                    attempts = attempts.saturating_add(1);
                    let stuck = attempts >= MAX_REPORT_ATTEMPTS;
                    self.store.update_pass_transport(
                        desk,
                        &pass.receipt_key,
                        row_version,
                        pass.reported,
                        attempts,
                        stuck,
                        None,
                        None,
                        now,
                    )?;
                    errors += 1;
                }
            }
        }

        let (pushed, push_errors) = self.push_unpushed_settlements(now).await?;
        Ok(json!({
            "applied": applied,
            "reversed": reversed,
            "pending": pending,
            "errors": errors,
            "rate_limited": rate_limited,
            "unreportable_passes": unreportable_passes,
            "missing_roster_skips": missing_roster_skips,
            "pending_roster_approvals": pending_roster_approvals,
            "host_events_pushed": pushed,
            "host_push_errors": push_errors
        }))
    }

    async fn push_unpushed_settlements(&self, now: f64) -> Result<(usize, usize), RuntimeError> {
        if self.config.settlement_sink_url.is_none() {
            return Ok((0, 0));
        }
        let mut pushed = 0usize;
        let mut push_errors = 0usize;
        let mut outbox = self.store.pending_events()?;
        while let Some(event) = outbox.next_event()? {
            match self
                .host
                .push_configured_settlement(&self.config, &event)
                .await
            {
                Ok(_) => {
                    self.store.mark_ledger_event_pushed(&event.event_id, now)?;
                    pushed += 1;
                }
                Err(err) if err.rejects_single_event() => {
                    eprintln!(
                        "goldbach-adapter settlement sink rejected event {}: {err}",
                        event.event_id
                    );
                    push_errors += 1;
                }
                Err(err) => {
                    eprintln!(
                        "goldbach-adapter settlement sink push paused at event {}: {err}",
                        event.event_id
                    );
                    push_errors += 1;
                    break;
                }
            }
        }
        Ok((pushed, push_errors))
    }
}
