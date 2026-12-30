mod guard_release;
mod receipt;
mod recovery;
mod sender;
mod submit;

use super::delivery::TargetUse;
use super::{work_track_id, AdapterRuntime, RuntimeError};
use crate::adapter::{Adapter, AdapterError, SubmissionStatus};
use crate::http_client::{GatewayBridge, QueryStatusOutcome};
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
}
