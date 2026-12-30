use super::*;
use crate::goldbach_retry::classify_http_error;

impl Submission {
    /// Apply cancellation only when we know no send is in flight.
    pub(crate) fn finalize_cancelled_dispatch(&mut self, now_ms: u64) -> Option<Effect> {
        let effect = if self.withdrawn {
            self.status = SubmissionStatus::Withdrawn;
            self.last_error = Some("delivery_retracted".into());
            Effect::Withdrawn {
                key: self.key.clone(),
            }
        } else {
            let by_version = self.superseded_by_version?;
            self.status = SubmissionStatus::Superseded;
            self.last_error = Some("superseded_by_newer_final_merge".into());
            Effect::Superseded {
                key: self.key.clone(),
                by_version,
            }
        };
        self.next_retry_at_ms = None;
        self.updated_at_ms = now_ms;
        Some(effect)
    }
}

impl Adapter {
    pub(super) fn apply_fact(
        &mut self,
        fact: GatewayFact,
        now_ms: u64,
        jitter_sample: f64,
    ) -> Result<Effect, AdapterError> {
        let effect = match fact {
            GatewayFact::GatewayOffline { until_ms } => {
                if until_ms < now_ms {
                    return Err(AdapterError::InvalidInput("offline deadline precedes now"));
                }
                self.gateway_offline_until_ms =
                    Some(self.gateway_offline_until_ms.unwrap_or(0).max(until_ms));
                Effect::GatewayOffline { until_ms }
            }
            GatewayFact::GatewayOnline => {
                self.gateway_offline_until_ms = None;
                Effect::None
            }
            GatewayFact::RecheckConfirmed {
                key,
                delivery_id,
                merge_version,
                source_sha256,
            } => {
                let current = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
                if current.delivery_id != delivery_id
                    || current.merge_version != merge_version
                    || current.source_sha256 != source_sha256
                {
                    return Err(AdapterError::SourceMismatch(key));
                }
                if current.status != SubmissionStatus::AwaitingRecheck
                    && current.status != SubmissionStatus::Pending
                {
                    return Err(self.invalid_transition(&key));
                }
                if !self.authorized_for(current) {
                    return Ok(Effect::BlockedByAuthorization { key });
                }
                let sub = self.submission_mut(&key)?;
                sub.status = SubmissionStatus::Pending;
                sub.updated_at_ms = now_ms;
                Effect::GatewaySendReady { key }
            }
            GatewayFact::DispatchStarted { key } => {
                let current = self.submission_mut(&key)?;
                match current.status {
                    SubmissionStatus::Withdrawn => return Ok(Effect::Withdrawn { key }),
                    SubmissionStatus::Superseded => {
                        return if let Some(by_version) = current.superseded_by_version {
                            Ok(Effect::Superseded { key, by_version })
                        } else {
                            Err(self.invalid_transition(&key))
                        };
                    }
                    SubmissionStatus::Pending | SubmissionStatus::RetryScheduled => {}
                    _ => return Err(self.invalid_transition(&key)),
                }
                if let Some(effect) = current.finalize_cancelled_dispatch(now_ms) {
                    return Ok(effect);
                }
                let current = &self.submissions[&key];
                if !self.authorized_for(current) {
                    return Ok(Effect::BlockedByAuthorization { key });
                }
                if self
                    .gateway_offline_until_ms
                    .is_some_and(|until| now_ms >= until)
                {
                    self.gateway_offline_until_ms = None;
                }
                if let Some(until_ms) = self.gateway_offline_until_ms {
                    return Ok(Effect::Deferred { key, until_ms });
                }
                if self
                    .circuit_open_until_ms
                    .is_some_and(|until| now_ms >= until)
                {
                    self.circuit_open_until_ms = None;
                    self.consecutive_retryable_failures = 0;
                }
                if let Some(until_ms) = self.circuit_open_until_ms {
                    return Ok(Effect::Deferred { key, until_ms });
                }
                if let Some(at_ms) = current.next_retry_at_ms.filter(|at| now_ms < *at) {
                    return Ok(Effect::Deferred {
                        key,
                        until_ms: at_ms,
                    });
                }
                if current.attempts >= self.config.max_attempts {
                    self.submission_mut(&key)?.updated_at_ms = now_ms;
                    self.submission_mut(&key)?.status = SubmissionStatus::FailedTerminal;
                    self.submission_mut(&key)?.last_error = Some("retry_budget_exhausted".into());
                    return Ok(Effect::DeadLettered {
                        key,
                        reason: "retry_budget_exhausted".into(),
                    });
                }
                let sub = self.submission_mut(&key)?;
                sub.status = SubmissionStatus::Dispatching;
                sub.attempts += 1;
                sub.next_retry_at_ms = None;
                sub.last_error = None;
                sub.updated_at_ms = now_ms;
                Effect::DispatchRecorded {
                    key,
                    attempt: sub.attempts,
                }
            }
            GatewayFact::OutcomeUnknown { key, attempt } => {
                let sub = self.submission_mut(&key)?;
                if sub.status != SubmissionStatus::Dispatching {
                    return Err(self.invalid_transition(&key));
                }
                sub.status = SubmissionStatus::UncertainAwaitingQuery;
                sub.last_error = Some("outcome_unknown_query_before_retry".into());
                sub.updated_at_ms = now_ms;
                Effect::QueryGateway {
                    key,
                    attempt,
                    reason: QueryReason::OutcomeUnknown,
                }
            }
            GatewayFact::ConfirmedAbsent {
                key,
                http_status,
                retry_after_ms,
                ..
            } => {
                let status = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?
                    .status;
                if status != SubmissionStatus::Dispatching {
                    return Err(self.invalid_transition(&key));
                }
                let Some(class) = classify_http_error(http_status) else {
                    return Err(AdapterError::InvalidInput("unclassified HTTP status"));
                };
                self.confirm_absent(
                    key,
                    now_ms,
                    Some(http_status),
                    class,
                    retry_after_ms,
                    jitter_sample,
                )?
            }
            GatewayFact::StatusNotFound { key, .. } => {
                let status = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?
                    .status;
                if !matches!(
                    status,
                    SubmissionStatus::UncertainAwaitingQuery | SubmissionStatus::Dispatching
                ) {
                    return Err(self.invalid_transition(&key));
                }
                self.confirm_absent(
                    key,
                    now_ms,
                    None,
                    ErrorClass::Retryable,
                    None,
                    jitter_sample,
                )?
            }
            GatewayFact::StatusRejected { key, reason, .. } => {
                let status = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?
                    .status;
                if !matches!(
                    status,
                    SubmissionStatus::UncertainAwaitingQuery | SubmissionStatus::Dispatching
                ) {
                    return Err(self.invalid_transition(&key));
                }
                let mut effect = self.confirm_absent(
                    key.clone(),
                    now_ms,
                    Some(422),
                    ErrorClass::Terminal,
                    None,
                    jitter_sample,
                )?;
                let trimmed = reason.trim();
                if !trimmed.is_empty() {
                    if let Effect::DeadLettered {
                        reason: ref mut eff_reason,
                        ..
                    } = effect
                    {
                        let detail = format!("status_rejected:{trimmed}");
                        *eff_reason = detail.clone();
                        if let Some(sub) = self.submissions.get_mut(&key) {
                            sub.last_error = Some(detail);
                        }
                    }
                }
                effect
            }
            GatewayFact::Receipt {
                key,
                receipt_id,
                source_sha256,
            } => self.apply_receipt("", key, receipt_id, source_sha256, now_ms)?,
        };
        Ok(effect)
    }
}
