mod recovery;
mod sender;
mod submit;

use super::delivery::TargetUse;
use super::{work_track_id, AdapterRuntime, RuntimeError};
use crate::adapter::{Adapter, AdapterError, SubmissionStatus};
use crate::cutover_store::CutoverStore;
use crate::http_client::{DispatchTarget, GatewayBridge, QueryStatusOutcome};
use crate::problem_pass::{equal_shares, ratio_vector, StagedProblemPass};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Default)]
struct DispatchProgress {
    reconciled: usize,
    sent: usize,
    deferred: usize,
    uncertain: usize,
    first_release_err: Option<RuntimeError>,
    ratios: Option<BTreeMap<String, f64>>,
    release_errors: usize,
}

struct Receipt {
    receipt_id: String,
    source_sha256: String,
    run_id: Option<u64>,
    version: Option<u64>,
    total_points: Option<f64>,
}

impl DispatchProgress {
    fn release_error(&mut self, error: RuntimeError) -> Result<(), RuntimeError> {
        if !matches!(error, RuntimeError::Transport(_)) {
            return Err(error);
        }
        self.release_errors += 1;
        self.first_release_err.get_or_insert(error);
        Ok(())
    }
}

impl AdapterRuntime {
    /// Reconcile in-flight / uncertain submissions FIRST (crash recovery),
    /// then dispatch due `Pending` / `RetryScheduled` submissions with
    /// persist-before-send SQLite fencing.
    pub async fn reconcile_and_dispatch_tick(
        &mut self,
        bridge: &dyn GatewayBridge,
        now: u64,
    ) -> Result<Value, RuntimeError> {
        let (_dispatch_lock, mut fresh) = self.lock_tick()?;
        // Public adapter operations may have staged a newer local authorization
        // or recovery change since the last explicit persist. Preserve those
        // caller-owned changes while still discarding a waiting process's stale
        // snapshot after another runtime has committed.
        if self.adapter.checkpoint_revision() == fresh.checkpoint_revision() {
            self.adapter.persist(&self.writer, &self.config.db_path)?;
            fresh = Adapter::load(&self.config.db_path)?;
            if fresh.writer != self.writer {
                return Err(RuntimeError::Adapter(AdapterError::Fenced));
            }
        }
        self.adapter = fresh;
        let ts = now.max(self.adapter.updated_at_ms);
        let mut progress = DispatchProgress::default();
        let recovered_acquiring = self.recover_dispatch_guards(ts, &mut progress).await?;

        self.reconcile_pending_queries(bridge, ts, &mut progress)
            .await?;
        self.dispatch_candidates(bridge, ts, &recovered_acquiring, &mut progress)
            .await?;

        // A synchronous receipt may have been safely committed without all
        // settlement metadata. Re-query that exact receipt only; never submit it again.
        let mut passes = self.store.pending_passes(&[])?;
        while let Some((pass, _)) = passes.next_pass()? {
            if pass.confirmed
                || pass.reported
                || pass.report_stuck
                || pass.frozen_request_body.is_some()
                || (pass.run_id.is_some()
                    && pass.version.is_some_and(|version| version > 0)
                    && pass
                        .total_points
                        .is_some_and(|points| points.is_finite() && points > 0.0))
            {
                continue;
            }
            let expected_desk = pass.desk.as_deref().unwrap_or(&self.config.desk);
            let Some(sub) = self.adapter.submissions.values().find(|s| {
                s.status == SubmissionStatus::Reconciled
                    && s.official_receipt.as_ref().is_some_and(|r| {
                        r.desk == expected_desk && r.receipt_id == pass.receipt_key
                    })
                    && s.project_id == work_track_id(&self.config.project_id, &pass.task_id)
            }) else {
                continue;
            };
            let Some(target) = self
                .build_dispatch_target(&sub.key, TargetUse::Reconcile)
                .await?
            else {
                continue;
            };
            if target.target.desk_or(&self.config.desk) != expected_desk
                || (target.target.binding.is_some()
                    && bridge.check_checkout(&target.target).is_err())
            {
                continue;
            }
            if let QueryStatusOutcome::Found {
                receipt_id,
                source_sha256,
                run_id,
                version,
                total_points,
            } = bridge.query_status(&target.target).await
            {
                if receipt_id == pass.receipt_key
                    && source_sha256 == sub.source_sha256
                    && version == Some(sub.merge_version)
                {
                    self.store.fill_staged_pass_metadata(
                        expected_desk,
                        &pass.receipt_key,
                        &pass.task_id,
                        run_id,
                        version,
                        total_points,
                        ts as f64 / 1000.0,
                    )?;
                }
            }
        }

        let DispatchProgress {
            reconciled,
            sent,
            deferred,
            uncertain,
            first_release_err,
            release_errors,
            ..
        } = progress;
        // Surface unresolved ownership only after every independent send,
        // query and metadata repair has had a chance to finish.
        if let Some(sub) = self
            .adapter
            .submissions
            .values()
            .find(|s| s.dispatch_conflicted)
        {
            return Err(AdapterError::ReceiptConflict(sub.key.clone()).into());
        }
        if let Some(err) = first_release_err {
            eprintln!(
                "goldbach-adapter dispatch tick completed with {release_errors} guard release error(s)"
            );
            return Err(err);
        }

        Ok(json!({
            "reconciled": reconciled,
            "sent": sent,
            "deferred": deferred,
            "uncertain": uncertain
        }))
    }

    async fn release_submission_guard(
        &mut self,
        key: &str,
        work_id: &str,
        ts: u64,
    ) -> Result<(), RuntimeError> {
        let Some(guard_id) = self
            .adapter
            .submissions
            .get(key)
            .and_then(|s| s.dispatch_guard_id.clone())
        else {
            return Ok(());
        };
        let sub = self.adapter.submissions.get(key).unwrap();
        let project = sub
            .dispatch_guard_project_id
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        let host_digest = sub
            .dispatch_guard_host_digest
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        if project != self.config.project_id || host_digest != self.guard_environment_digest() {
            return Err(RuntimeError::DispatchLock);
        }
        self.host
            .release_dispatch_guard(project, work_id, &guard_id)
            .await?;
        if let Some(sub) = self.adapter.submissions.get_mut(key) {
            if sub.dispatch_guard_id.as_deref() == Some(&guard_id) {
                sub.dispatch_guard_id = None;
                sub.dispatch_guard_work_id = None;
                sub.dispatch_guard_project_id = None;
                sub.dispatch_guard_host_digest = None;
                sub.dispatch_guard_phase = None;
                sub.dispatch_prior_status = None;
                sub.dispatch_prior_attempts = None;
                sub.dispatch_prior_next_retry_at_ms = None;
                sub.updated_at_ms = ts;
                self.adapter.updated_at_ms = ts;
            }
        }
        self.adapter.persist(&self.writer, &self.config.db_path)?;
        Ok(())
    }

    async fn commit_receipt(
        &mut self,
        target: &DispatchTarget,
        receipt: Receipt,
        ts: u64,
        progress: &mut DispatchProgress,
    ) -> Result<bool, RuntimeError> {
        // Under the tick lock, freeze one capture-time split for all receipts.
        if progress.ratios.is_none() {
            let mut ratios = ratio_vector(&self.store.member_balances()?);
            if ratios.is_empty() {
                ratios = equal_shares(&self.capture_roster().await?);
            }
            progress.ratios = Some(ratios);
        }
        let prior = self.adapter.clone();
        let result = self.persist_reconciled_with_staged_pass(
            target,
            receipt,
            ts,
            progress.ratios.as_ref().unwrap().clone(),
        );
        if let Err(error) = result {
            // Restore the pre-receipt snapshot, including circuit counters and
            // the guard. Only a conflict for this specific attempt is local.
            self.adapter = prior;
            let key = &target.submission_key;
            if !matches!(&error, RuntimeError::Adapter(AdapterError::ReceiptConflict(k)) if k == key)
            {
                return Err(error);
            }
            let sub = self.adapter.submissions.get_mut(key).unwrap();
            if !sub.dispatch_conflicted {
                sub.dispatch_conflicted = true;
                self.adapter.persist(&self.writer, &self.config.db_path)?;
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// Commit the receipt and its staged pass in one SQLite transaction.
    fn persist_reconciled_with_staged_pass(
        &mut self,
        target: &DispatchTarget,
        receipt: Receipt,
        ts: u64,
        ratios: BTreeMap<String, f64>,
    ) -> Result<(), RuntimeError> {
        let Receipt {
            receipt_id: receipt_key,
            source_sha256,
            run_id,
            version,
            total_points,
        } = receipt;
        let desk = target.desk_or(&self.config.desk);
        self.adapter.record_desk_receipt(
            &self.writer,
            desk,
            target.submission_key.clone(),
            receipt_key.to_owned(),
            source_sha256,
            ts,
        )?;
        let now = ts as f64 / 1000.0;
        let pass = StagedProblemPass {
            receipt_key,
            task_id: target.task_id.clone(),
            desk: Some(desk.to_owned()),
            ratio_vector: ratios,
            captured_at: now,
            gap: Some(target.task_id.clone()),
            run_id,
            version,
            total_points,
            ..Default::default()
        };
        let (desk, data_json) = CutoverStore::prepare_staged_pass_row(&pass)?;
        let desk = desk.to_string();
        self.adapter
            .persist_with(&self.writer, &self.config.db_path, |tx| {
                let inserted = CutoverStore::insert_staged_pass_row(
                    tx,
                    &desk,
                    &pass.receipt_key,
                    &pass.task_id,
                    &data_json,
                    now,
                )?;
                if !inserted
                    && !CutoverStore::owns_staged_pass(tx, &desk, &pass.receipt_key, target)?
                {
                    return Err(AdapterError::ReceiptConflict(target.submission_key.clone()));
                }
                Ok(())
            })?;
        Ok(())
    }
}
