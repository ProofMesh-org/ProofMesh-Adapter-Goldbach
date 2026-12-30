use super::{AdapterRuntime, DispatchProgress, Receipt, RuntimeError, TargetUse};
use crate::adapter::{DispatchGuardPhase, Effect, GatewayFact, SubmissionStatus};
use crate::http_client::{GatewayBridge, QueryStatusOutcome};
use std::collections::BTreeSet;

impl AdapterRuntime {
    pub(super) async fn recover_dispatch_guards(
        &mut self,
        ts: u64,
        progress: &mut DispatchProgress,
    ) -> Result<BTreeSet<String>, RuntimeError> {
        let mut recovered_acquiring = BTreeSet::new();

        let mut crashed_dispatching = Vec::new();
        let mut acquiring = Vec::new();
        for sub in self.adapter.submissions.values_mut() {
            // A late receipt can commit while release of an Acquiring guard
            // is failing. Leave it to the release-only pass below.
            if sub.status == SubmissionStatus::Reconciled || sub.official_receipt.is_some() {
                continue;
            }
            if sub.dispatch_guard_phase == Some(DispatchGuardPhase::Acquiring) {
                acquiring.push(sub.key.clone());
            } else if sub.status == SubmissionStatus::Dispatching {
                crashed_dispatching.push((sub.key.clone(), sub.attempts));
            } else if matches!(
                sub.status,
                SubmissionStatus::Pending | SubmissionStatus::RetryScheduled
            ) && sub.dispatch_guard_id.is_none()
                && sub.dispatch_guard_phase.is_none()
                && sub.finalize_cancelled_dispatch(ts).is_some()
            {
                // Older rollbacks could leave a cancelled retry that never
                // reaches DispatchStarted because the Host rejects recheck.
                self.adapter.updated_at_ms = ts;
            }
        }
        for (key, attempt) in crashed_dispatching {
            self.adapter.record_fact_with_production_jitter(
                &self.writer,
                GatewayFact::OutcomeUnknown { key, attempt },
                ts,
            )?;
        }
        for key in acquiring {
            let sub = self.adapter.submissions[&key].clone();
            if sub.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
                || sub.dispatch_guard_host_digest.as_deref()
                    != Some(&self.guard_environment_digest())
            {
                continue;
            }
            if let (Some(work), Some(id)) = (&sub.dispatch_guard_work_id, &sub.dispatch_guard_id) {
                if let Err(err) = self
                    .host
                    .release_dispatch_guard(&self.config.project_id, work, id)
                    .await
                {
                    eprintln!(
                        "goldbach-adapter failed to release acquiring guard {id} for {key}: {err}"
                    );
                    progress.release_error(err.into())?;
                    continue;
                }
            }
            if let Some(current) = self.adapter.submissions.get_mut(&key) {
                current.attempts = sub.attempts_before_acquiring();
                if current.attempts == 0 {
                    current.dispatch_binding = None;
                    current.dispatch_account = None;
                }
                // Ingest may have cancelled this delivery since the Acquiring checkpoint.
                if current.finalize_cancelled_dispatch(ts).is_none() {
                    current.status = sub
                        .dispatch_prior_status
                        .unwrap_or(SubmissionStatus::Pending);
                    current.next_retry_at_ms = sub.dispatch_prior_next_retry_at_ms;
                }
                current.dispatch_guard_id = None;
                current.dispatch_guard_work_id = None;
                current.dispatch_guard_project_id = None;
                current.dispatch_guard_host_digest = None;
                current.dispatch_guard_phase = None;
                current.dispatch_prior_status = None;
                current.dispatch_prior_attempts = None;
                current.dispatch_prior_next_retry_at_ms = None;
                current.updated_at_ms = ts;
            }
            self.adapter.updated_at_ms = ts;
            self.adapter.persist(&self.writer, &self.config.db_path)?;
            recovered_acquiring.insert(key);
        }
        if !self.adapter.submissions.is_empty() {
            self.adapter.persist(&self.writer, &self.config.db_path)?;
        }

        // A terminal/settled outcome may have been durably recorded while the
        // release response was lost. Retry only release; never repeat submit.
        let stale_guards: Vec<(String, String)> = self
            .adapter
            .submissions
            .values()
            .filter(|s| {
                s.dispatch_guard_id.is_some()
                    && !matches!(
                        s.status,
                        SubmissionStatus::Dispatching | SubmissionStatus::UncertainAwaitingQuery
                    )
            })
            .filter_map(|s| Some((s.key.clone(), s.dispatch_guard_work_id.clone()?)))
            .collect();
        for (key, work_id) in stale_guards {
            if self.sender_active(&key)? {
                progress.deferred += 1;
                continue;
            }
            let guard = self.adapter.submissions.get(&key).unwrap().clone();
            if guard.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
                || guard.dispatch_guard_host_digest.as_deref()
                    != Some(&self.guard_environment_digest())
            {
                continue;
            }
            if let Err(err) = self.release_submission_guard(&key, &work_id, ts).await {
                eprintln!("goldbach-adapter failed to release stale guard for {key}: {err}");
                progress.release_error(err)?;
                continue;
            }
        }
        Ok(recovered_acquiring)
    }

    pub(super) async fn reconcile_pending_queries(
        &mut self,
        bridge: &dyn GatewayBridge,
        ts: u64,
        progress: &mut DispatchProgress,
    ) -> Result<(), RuntimeError> {
        let queries = self.adapter.pending_queries();
        for effect in queries {
            let Effect::QueryGateway { key, attempt, .. } = effect else {
                continue;
            };
            if let Some(sub) = self.adapter.submissions.get(&key) {
                if sub.dispatch_guard_id.is_some()
                    && (sub.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
                        || sub.dispatch_guard_host_digest.as_deref()
                            != Some(&self.guard_environment_digest()))
                {
                    continue;
                }
            }
            // Probe before querying: a negative observation made while the
            // CLI is running can be stale by the time it exits.
            if self.sender_active(&key)? {
                progress.uncertain += 1;
                continue;
            }
            let Some(candidate) = self
                .build_dispatch_target(&key, TargetUse::Reconcile)
                .await?
            else {
                progress.deferred += 1;
                continue;
            };
            let target = candidate.target;
            if target.binding.is_some() && bridge.check_checkout(&target).is_err() {
                progress.deferred += 1;
                continue;
            }
            let status = bridge.query_status(&target).await;
            if self.adapter.submissions[&key].dispatch_conflicted
                && !matches!(status, QueryStatusOutcome::Found { .. })
            {
                continue;
            }
            match status {
                QueryStatusOutcome::Found {
                    receipt_id,
                    source_sha256,
                    run_id,
                    version,
                    total_points,
                } => {
                    let expected = self.adapter.submissions.get(&key).unwrap();
                    if source_sha256 != expected.source_sha256
                        || version != Some(expected.merge_version)
                    {
                        progress.uncertain += 1;
                        continue;
                    }
                    if !self
                        .commit_receipt(
                            &target,
                            Receipt {
                                receipt_id,
                                source_sha256,
                                run_id,
                                version,
                                total_points,
                            },
                            ts,
                            progress,
                        )
                        .await?
                    {
                        continue;
                    }
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after query Found for {key}: {err}"
                        );
                        progress.release_error(err)?;
                    }
                    progress.reconciled += 1;
                }
                QueryStatusOutcome::NotFound => {
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::StatusNotFound {
                            key: key.clone(),
                            attempt,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after query NotFound for {key}: {err}"
                        );
                        progress.release_error(err)?;
                    }
                }
                QueryStatusOutcome::Rejected { reason } => {
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::StatusRejected {
                            key: key.clone(),
                            attempt,
                            reason,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after query Rejected for {key}: {err}"
                        );
                        progress.release_error(err)?;
                    }
                }
                QueryStatusOutcome::Unavailable => {
                    progress.uncertain += 1;
                }
            }
        }
        Ok(())
    }
}
