//! Signed distributions settlement/reversal loop, Host settlement sink push,
//! reflux congestion scan, and task breaker evaluation.

use super::{work_track_id, AdapterRuntime, DispatchLock, RuntimeError, MAX_REPORT_ATTEMPTS};
use crate::adapter::SubmissionStatus;
use crate::cutover_store::StoreError;
use crate::goldbach_report::{apply_report_result, ApplyOutcome, ReportOutcome, Roster};
use crate::http_client::{TransportError, MAX_REPORT_REQUEST_BYTES};
use crate::problem_pass::{equal_shares, uid_members_for_body};
use crate::reflux_congestion::{self, CongestionSnapshot, TaskCongestionInput};
use crate::task_breaker::{self, BreakerPassOutcome, TaskFailureFacts};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

impl AdapterRuntime {
    /// One-time, local-only upgrade. Require independent confirmation of both
    /// values and never allow an existing binding to be replaced.
    pub fn bind_legacy_settlements(
        config: &crate::config::RuntimeConfig,
        origin: &str,
        project: &str,
    ) -> Result<(), RuntimeError> {
        config.validate()?;
        if origin != config.host_origin()
            || project != config.project_id
            || !config.db_path.is_file()
        {
            return Err(StoreError::Query(
                "expected existing database and exact configured Host origin and project".into(),
            )
            .into());
        }
        let _lock =
            DispatchLock::acquire(&config.db_path).map_err(|_| RuntimeError::DispatchLock)?;
        crate::cutover_store::CutoverStore::open(&config.db_path)?
            .bind_settlement_target(config, true)?;
        Ok(())
    }

    /// Fetch the project's linked-GitHub member roster from ProofMesh Host
    /// `GET /api/v4/projects/{project}/roster` and persist it into local SQLite
    /// `cluster_roster` when non-empty. Never wipes an existing local roster on
    /// transport error or empty response; falls back to the cached SQLite roster.
    pub(super) async fn sync_roster_from_host(&self) -> Result<Roster, RuntimeError> {
        match self.host.configured_roster(&self.config).await {
            Ok(live) if !live.is_empty() => {
                self.store.save_roster(&live)?;
                return Ok(live);
            }
            Ok(_) => {}
            Err(err) => {
                eprintln!(
                    "goldbach-adapter roster sync failed for {}: {err}",
                    self.config.project_id
                );
            }
        }
        Ok(self.store.load_roster()?)
    }

    /// Approve one historical equal split. Only explicitly named bindings count.
    /// Never use later balances or cached bindings, and never POST from this command.
    pub async fn approve_roster(
        &self,
        desk: &str,
        receipt: &str,
        members: &[(String, u64)],
        now: f64,
    ) -> Result<(), RuntimeError> {
        let (_lock, _) = self.lock_tick()?;
        if members.is_empty() {
            return Err(StoreError::Query("historical roster is empty".into()).into());
        }
        let pass = self
            .store
            .load_staged_pass(desk, receipt)?
            .ok_or_else(|| StoreError::NotFound("staged pass".into()))?;
        if !pass.needs_roster_approval() {
            return Err(StoreError::Conflict("pass is not awaiting roster approval".into()).into());
        }

        let mut live = self.host.configured_roster(&self.config).await?;
        let mut approved = Roster::new();
        let mut uids = BTreeSet::new();
        for (member, uid) in members {
            let binding = live
                .remove(member)
                .filter(|(actual, _)| actual == uid && uids.insert(*uid))
                .ok_or_else(|| {
                    StoreError::Conflict("duplicate or unmatched roster binding".into())
                })?;
            approved.insert(member.clone(), binding);
        }
        if live.values().any(|(uid, _)| uids.contains(uid)) {
            return Err(StoreError::Conflict("ambiguous roster UID".into()).into());
        }

        self.store
            .update_staged_pass(desk, receipt, pass.row_version, now, |item| {
                if item.desk.as_deref() != Some(desk)
                    || item.receipt_key != receipt
                    || !item.needs_roster_approval()
                {
                    return Err(StoreError::Conflict("pass changed before approval".into()));
                }
                item.ratio_vector = equal_shares(&approved);
                let payload = item
                    .distribution_payload(&approved)
                    .filter(|p| {
                        item.reportable()
                            && p.run_id > 0
                            && p.version > 0
                            && p.members.len() == approved.len()
                    })
                    .ok_or_else(|| {
                        StoreError::Query("incomplete or invalid distribution".into())
                    })?;
                let body = serde_json::to_string(&payload)?;
                if body.len() > MAX_REPORT_REQUEST_BYTES {
                    return Err(StoreError::Query("distribution too large".into()));
                }
                let mapping = uid_members_for_body(&body, &approved)
                    .ok_or_else(|| StoreError::Conflict("missing approved UID".into()))?;
                item.frozen_request_body = Some(body);
                item.frozen_uid_members = Some(mapping);
                Ok(())
            })?
            .ok_or_else(|| StoreError::NotFound("staged pass".into()))?;
        Ok(())
    }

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
        let roster: Roster = self.sync_roster_from_host().await?;
        let recheck_set: BTreeSet<(&str, &str)> = recheck_batches.iter().copied().collect();
        let passes = self.store.list_staged_passes()?;

        let mut applied = 0usize;
        let mut reversed = 0usize;
        let mut pending = 0usize;
        let mut errors = 0usize;
        let mut unreportable_passes = 0usize;
        let mut missing_roster_skips = 0usize;
        let mut pending_roster_approvals = 0usize;
        let mut rate_limited = false;

        for pass in passes {
            let Some(desk) = pass.desk.as_deref() else {
                continue;
            };
            let explicit_recheck = recheck_set.contains(&(desk, pass.receipt_key.as_str()));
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
                let Some(payload) = pass.distribution_payload(&roster) else {
                    continue;
                };
                if payload.members.is_empty() {
                    missing_roster_skips += 1;
                    continue;
                }
                let encoded = serde_json::to_string(&payload).map_err(StoreError::Json)?;
                let frozen_uids = uid_members_for_body(&encoded, &roster);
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
                            row_version,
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
                        match apply_report_result(
                            &self.store,
                            desk,
                            &pass.receipt_key,
                            &outcome,
                            &roster,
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
                Err(TransportError::RateLimited { .. }) => {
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
        let mut failed_parents: BTreeSet<String> = BTreeSet::new();
        for event in self.store.unpushed_ledger_events()? {
            if event
                .reversal_of
                .as_deref()
                .is_some_and(|orig| failed_parents.contains(orig))
            {
                // Preserve causal FK order: skip reversals whose parent event
                // was rejected by the Host sink in this tick.
                continue;
            }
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
                    failed_parents.insert(event.event_id);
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

    /// Evaluate reflux congestion against ProofMesh `/api/v4/projects/{project}/work`
    /// and local `Adapter` submissions, persisting the snapshot to SQLite.
    pub async fn congestion_tick(&self, now: f64) -> Result<CongestionSnapshot, RuntimeError> {
        let (_lock, adapter) = self.lock_tick()?;
        let mut inputs = BTreeMap::new();
        let mut after: Option<String> = None;
        let max_pages = self.config.max_list_pages.max(1);
        let mut receipts = adapter.work_receipt_reader()?;
        let mut active = None;
        let mut truncated = true;
        for _ in 0..max_pages {
            let page = self
                .host
                .list_work(&self.config.project_id, after.as_deref(), 50)
                .await?;
            let items = page
                .get("items")
                .or_else(|| page.get("work"))
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mut page_inputs = Vec::with_capacity(items.len());
            for item in items {
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                let status = item["status"].as_str().unwrap_or("OPEN");
                let completed = reflux_congestion::is_completed(status);
                let leaves_total = item["leaves_total"].as_i64().unwrap_or(1);
                let verified = completed
                    || (status == "SUBMITTED" && item["verification_status"] == "verified");
                let mut input = TaskCongestionInput {
                    task_status: status.to_string(),
                    leaves_total,
                    leaves_verified: item["leaves_verified"].as_i64().unwrap_or(if verified {
                        leaves_total
                    } else {
                        0
                    }),
                    is_goldbach_gap: crate::is_goldbach_gap_id(work_id),
                    pushback_started: false,
                    received: false,
                };
                let delivery_id = item["delivery_id"].as_str();
                let mut pending_track = None;
                if input.is_goldbach_gap && completed {
                    let (started, received) = active.get_or_insert_with(|| adapter.pushback_ids());
                    let track = work_track_id(&self.config.project_id, work_id);
                    input.received = received.matches(&track, delivery_id, work_id);
                    input.pushback_started =
                        input.received || started.matches(&track, delivery_id, work_id);
                    if !input.received {
                        pending_track = Some(track);
                    }
                }
                page_inputs.push((work_id, delivery_id, pending_track, input));
            }
            let mut pending = crate::adapter::WorkIds::default();
            for (work, delivery, track, _) in &page_inputs {
                if let Some(track) = track {
                    pending.tracks.insert(track.as_str());
                    pending.deliveries.insert(*work);
                    pending.deliveries.extend(*delivery);
                }
            }
            let received = receipts.page(&pending)?;
            for (work, delivery, track, mut input) in page_inputs {
                if track.is_some_and(|t| received.matches(&t, delivery, work)) {
                    input.received = true;
                    input.pushback_started = true;
                }
                inputs.insert(work.to_string(), input);
            }
            let next_after = page["next_after"].as_str().filter(|c| !c.is_empty());
            if items.is_empty() || next_after.is_none() || next_after == after.as_deref() {
                truncated = false;
                break;
            }
            after = next_after.map(str::to_string);
        }
        if truncated {
            eprintln!(
                "goldbach-adapter congestion list_work pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_work",
                max_pages,
            });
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

    /// Derive `TaskFailureFacts` from real ProofMesh `/api/v4/projects/{project}/{work,deliveries}`
    /// and local adapter submissions, then evaluate and persist the breaker snapshot.
    pub async fn breaker_tick_from_host(
        &self,
        now: f64,
    ) -> Result<BreakerPassOutcome, RuntimeError> {
        let (lock, adapter) = self.lock_tick()?;
        let mut active_leases_by_work: BTreeMap<String, i64> = BTreeMap::new();
        let mut false_counts_by_work: BTreeMap<String, i64> = BTreeMap::new();
        let mut all_works: BTreeSet<String> = BTreeSet::new();
        let max_pages = self.config.max_list_pages.max(1);

        let mut after: Option<String> = None;
        let mut work_truncated = true;
        for _ in 0..max_pages {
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
                work_truncated = false;
                break;
            }
            let mut last_id = None;
            for item in &items {
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                last_id = Some(work_id.to_string());
                if !crate::is_goldbach_gap_id(work_id) {
                    continue;
                }
                all_works.insert(work_id.to_string());
                if item["status"].as_str() == Some("LEASED") {
                    let lease_churn = item["lease_epoch"].as_i64().unwrap_or(1).max(1);
                    let entry = active_leases_by_work
                        .entry(work_id.to_string())
                        .or_default();
                    *entry = entry.saturating_add(lease_churn);
                }
            }
            let has_next_cursor = page["next_after"].as_str().is_some_and(|c| !c.is_empty());
            let next_after = page["next_after"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .or(last_id);
            if !has_next_cursor || next_after == after {
                work_truncated = false;
                break;
            }
            after = next_after;
        }
        if work_truncated {
            eprintln!(
                "goldbach-adapter breaker list_work pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_work",
                max_pages,
            });
        }

        let mut del_after: Option<String> = None;
        let mut deliveries_truncated = true;
        for _ in 0..max_pages {
            let page = self
                .host
                .list_deliveries(&self.config.project_id, del_after.as_deref(), 50)
                .await?;
            let items = page
                .get("items")
                .or_else(|| page.get("deliveries"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if items.is_empty() {
                deliveries_truncated = false;
                break;
            }
            let mut last_id = None;
            for item in &items {
                let Some(delivery_id) = item["delivery_id"].as_str() else {
                    continue;
                };
                last_id = Some(delivery_id.to_string());
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                if !crate::is_goldbach_gap_id(work_id) {
                    continue;
                }
                all_works.insert(work_id.to_string());
                // Historical revisions count. Older Hosts omit the class, so
                // their revisions have no confirmed reason on this list.
                if item["project_id"].as_str() == Some(self.config.project_id.as_str())
                    && item["review_status"] == "needs_revision"
                    && item["review_failure_class"] == task_breaker::FALSE_CLASS
                {
                    *false_counts_by_work.entry(work_id.to_string()).or_default() += 1;
                }
            }
            let has_next_cursor = page["next_after"].as_str().is_some_and(|c| !c.is_empty());
            let next_after = page["next_after"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .or(last_id);
            if !has_next_cursor || next_after == del_after {
                deliveries_truncated = false;
                break;
            }
            del_after = next_after;
        }
        if deliveries_truncated {
            eprintln!(
                "goldbach-adapter breaker list_deliveries pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_deliveries",
                max_pages,
            });
        }

        let staged_passes = self.store.list_staged_passes()?;
        let mut facts = Vec::new();
        for work_id in all_works {
            let track = work_track_id(&self.config.project_id, &work_id);
            let sub_stuck = adapter
                .submissions
                .values()
                .filter(|s| {
                    s.project_id == track
                        && matches!(
                            s.status,
                            SubmissionStatus::FailedTerminal
                                | SubmissionStatus::UncertainAwaitingQuery
                                | SubmissionStatus::RetryScheduled
                        )
                })
                .count() as i64;
            let pass_stuck = staged_passes
                .iter()
                .filter(|p| p.task_id == work_id && p.report_stuck)
                .count() as i64;
            let false_count = false_counts_by_work.get(&work_id).copied().unwrap_or(0);
            let stuck_count = sub_stuck.saturating_add(pass_stuck);
            let active_leases = active_leases_by_work.get(&work_id).copied().unwrap_or(0);
            if false_count > 0 || stuck_count > 0 || active_leases > 0 {
                facts.push(TaskFailureFacts {
                    task_id: work_id,
                    false_count,
                    stuck_count,
                    active_leases,
                    reset_through: 0,
                });
            }
        }
        self.breaker_tick_locked(&lock, &facts, now)
    }

    /// Evaluate task breaker against `TaskFailureFacts` and persist snapshot to SQLite.
    pub fn breaker_tick(
        &self,
        facts: &[TaskFailureFacts],
        now: f64,
    ) -> Result<BreakerPassOutcome, RuntimeError> {
        let (lock, _) = self.lock_tick()?;
        self.breaker_tick_locked(&lock, facts, now)
    }

    fn breaker_tick_locked(
        &self,
        _lock: &DispatchLock,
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
