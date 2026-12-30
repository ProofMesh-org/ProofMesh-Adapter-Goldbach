use super::{AdapterRuntime, DispatchProgress, Receipt, RuntimeError, TargetUse};
use crate::adapter::{DispatchBinding, Effect, GatewayFact, SubmissionStatus};
use crate::http_client::{DispatchGuardRequest, GatewayBridge, SubmitOutcome};
use std::collections::BTreeSet;

impl AdapterRuntime {
    pub(super) async fn dispatch_candidates(
        &mut self,
        bridge: &dyn GatewayBridge,
        ts: u64,
        recovered_acquiring: &BTreeSet<String>,
        progress: &mut DispatchProgress,
    ) -> Result<(), RuntimeError> {
        let breaker_snapshot = self.store.load_breaker_snapshot()?;
        let candidates: Vec<String> = self
            .adapter
            .submissions
            .values()
            .filter(|s| {
                matches!(
                    s.status,
                    SubmissionStatus::Pending | SubmissionStatus::RetryScheduled
                ) && s.dispatch_guard_id.is_none()
                    && !recovered_acquiring.contains(&s.key)
            })
            .map(|s| s.key.clone())
            .collect();

        let mut preflight_reason_changed = false;
        for key in candidates {
            let Some(candidate) = self.build_dispatch_target(&key, TargetUse::Submit).await? else {
                progress.deferred += 1;
                continue;
            };
            let target = candidate.target.clone();
            if breaker_snapshot
                .trip_state
                .get(&target.task_id)
                .is_some_and(|state| state.paused_by_breaker)
            {
                progress.deferred += 1;
                continue;
            }
            if let Err(reason) = bridge.check_checkout(&target) {
                let sub = self.adapter.submissions.get_mut(&key).unwrap();
                if sub.next_retry_at_ms.is_none_or(|due| ts >= due)
                    && sub.last_error.as_deref() != Some(reason)
                {
                    sub.last_error = Some(reason.into());
                    sub.updated_at_ms = ts;
                    self.adapter.updated_at_ms = ts;
                    preflight_reason_changed = true;
                }
                progress.deferred += 1;
                continue;
            }
            let before = self.adapter.submissions[&key].clone();
            let guard_id = candidate
                .generation
                .as_ref()
                .map(|_| uuid::Uuid::new_v4().to_string());
            let environment_digest = self.guard_environment_digest();
            let effect = self.adapter.record_fact_with_production_jitter(
                &self.writer,
                GatewayFact::DispatchStarted { key: key.clone() },
                ts,
            )?;
            let attempt = match effect {
                Effect::DispatchRecorded { attempt, .. } => attempt,
                Effect::Deferred { .. } | Effect::BlockedByAuthorization { .. } => {
                    progress.deferred += 1;
                    continue;
                }
                _ => {
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    continue;
                }
            };
            let durable = self.adapter.submissions.get_mut(&key).unwrap();
            durable.dispatch_binding = Some(match &target.binding {
                Some((desk, account)) => {
                    durable.dispatch_account = Some(account.clone());
                    DispatchBinding::Lease(desk.clone())
                }
                None => {
                    durable.dispatch_account = None;
                    DispatchBinding::Single(self.config.desk.clone())
                }
            });
            if let Some(ref gid) = guard_id {
                durable.dispatch_guard_id = Some(gid.clone());
                durable.dispatch_guard_work_id = Some(target.task_id.clone());
                durable.dispatch_guard_project_id = Some(self.config.project_id.clone());
                durable.dispatch_guard_host_digest = Some(environment_digest);
                durable.dispatch_guard_phase = Some(crate::adapter::DispatchGuardPhase::Acquiring);
                durable.dispatch_prior_status = Some(before.status);
                durable.dispatch_prior_attempts = Some(before.attempts);
                durable.dispatch_prior_next_retry_at_ms = before.next_retry_at_ms;
            }
            // First durable Dispatching checkpoint also records acquiring guard and rollback budget.
            self.adapter.persist(&self.writer, &self.config.db_path)?;

            // Bind the durable attempt to the same Host generation / task state.
            // No gateway call has begun, so a failed check is safe to roll back.
            let checked = self.build_dispatch_target(&key, TargetUse::Submit).await;
            if !matches!(&checked, Ok(Some(current)) if current == &candidate)
                || bridge.check_checkout(&target).is_err()
            {
                self.adapter.submissions.insert(key, before);
                self.adapter.persist(&self.writer, &self.config.db_path)?;
                checked?;
                progress.deferred += 1;
                continue;
            }
            if let (Some((lease_epoch, manifest_version)), Some(gid)) =
                (candidate.generation.clone(), guard_id)
            {
                let guard_request = DispatchGuardRequest {
                    guard_id: gid.clone(),
                    delivery_id: target.delivery_id.clone(),
                    work_version: target.merge_version,
                    lease_epoch,
                    manifest_version,
                    bench_id: self.config.bench_id.clone(),
                    kind: self.config.work_kind.clone(),
                    content_sha256: target.source_sha256.clone(),
                    evidence_level: Some("l2_merged".into()),
                };
                if self
                    .host
                    .acquire_dispatch_guard(
                        &self.config.project_id,
                        &target.task_id,
                        &guard_request,
                    )
                    .await
                    .is_err()
                {
                    // A failed response can still mean the Host created the guard.
                    // Keep its durable ID unless idempotent release confirms cleanup.
                    self.rollback_unsent_dispatch(before, None, ts).await?;
                    progress.deferred += 1;
                    continue;
                }
            }
            // Re-read the authoritative Host state after acquiring the guard.
            // This closes the final revocation/version window between the
            // guard request and the irreversible gateway submission.
            let final_checked = self.build_dispatch_target(&key, TargetUse::Submit).await;
            let final_matches =
                matches!(&final_checked, Ok(Some(current)) if current == &candidate);
            if !final_matches {
                self.rollback_unsent_dispatch(before, None, ts).await?;
                final_checked?;
                progress.deferred += 1;
                continue;
            }
            // Lock preparation cannot launch a worker. Stay in Acquiring so
            // even a lost release response restores the unsent attempt budget.
            let lock = match self.prepare_sender(&key) {
                Ok(lock) => lock,
                Err(err) => {
                    eprintln!("goldbach-adapter could not prepare submit lock for {key}: {err}");
                    self.rollback_unsent_dispatch(before, Some("submit_lock_failed"), ts)
                        .await?;
                    progress.deferred += 1;
                    continue;
                }
            };
            // Only mark the attempt as Sending after every final Host check has
            // passed, immediately before the irreversible gateway call. Until
            // this checkpoint, recovery must treat the attempt as Acquiring so
            // it can idempotently release the guard and restore the prior state.
            if candidate.generation.is_some() {
                self.adapter
                    .submissions
                    .get_mut(&key)
                    .unwrap()
                    .dispatch_guard_phase = Some(crate::adapter::DispatchGuardPhase::Sending);
                self.adapter.persist(&self.writer, &self.config.db_path)?;
            }
            let mut outcome = bridge.submit_with_lock(&target, lock).await;
            if self.sender_active(&key)? {
                outcome = SubmitOutcome::OutcomeUnknown;
            }
            match outcome {
                SubmitOutcome::LocalPreconditionFailed { reason } => {
                    self.rollback_unsent_dispatch(before, Some(reason), ts)
                        .await?;
                    progress.deferred += 1;
                }
                SubmitOutcome::Accepted {
                    receipt_id,
                    source_sha256,
                    run_id,
                    version,
                    total_points,
                } => {
                    if !self
                        .commit_receipt(
                            &target,
                            Receipt {
                                receipt_id,
                                source_sha256,
                                run_id,
                                version: version.or_else(|| {
                                    (target.merge_version > 0).then_some(target.merge_version)
                                }),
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
                            "goldbach-adapter failed to release guard after submit Accepted for {key}: {err}"
                        );
                        progress.release_error(err)?;
                    }
                    progress.sent += 1;
                }
                SubmitOutcome::ConfirmedAbsent {
                    http_status,
                    retry_after_ms,
                } => {
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::ConfirmedAbsent {
                            key: key.clone(),
                            attempt,
                            http_status,
                            retry_after_ms,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after submit ConfirmedAbsent for {key}: {err}"
                        );
                        progress.release_error(err)?;
                    }
                    progress.deferred += 1;
                }
                SubmitOutcome::OutcomeUnknown => {
                    let sub = self.adapter.submissions.get_mut(&key).unwrap();
                    if sub.dispatch_guard_id.is_some() {
                        sub.dispatch_guard_phase =
                            Some(crate::adapter::DispatchGuardPhase::Unknown);
                    }
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::OutcomeUnknown {
                            key: key.clone(),
                            attempt,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    progress.uncertain += 1;
                }
            }
        }

        // Batch diagnostics for missing mounts. No dispatch or guard was started.
        if preflight_reason_changed {
            self.adapter.persist(&self.writer, &self.config.db_path)?;
        }
        Ok(())
    }
}
