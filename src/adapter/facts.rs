mod retry;

use super::*;
use crate::goldbach_retry::{classify_http_error, ErrorClass};

impl OfficialReceipt {
    // Unscoped ownership must still prevent reuse on any desk.
    pub(super) fn matches_desk(&self, desk: &str) -> bool {
        self.desk.is_empty() || desk.is_empty() || self.desk == desk
    }
}

impl Adapter {
    fn submission_mut(&mut self, key: &str) -> Result<&mut Submission, AdapterError> {
        self.submissions
            .get_mut(key)
            .ok_or_else(|| AdapterError::UnknownSubmission(key.to_string()))
    }

    fn invalid_transition(&self, key: &str) -> AdapterError {
        AdapterError::InvalidTransition {
            key: key.to_string(),
            status: self
                .submissions
                .get(key)
                .map(|s| s.status)
                .unwrap_or(SubmissionStatus::FailedTerminal),
        }
    }

    pub fn record_fact(
        &mut self,
        actor: &Writer,
        fact: GatewayFact,
        now_ms: u64,
    ) -> Result<Effect, AdapterError> {
        self.record_fact_with_jitter_sample(actor, fact, now_ms, 0.5)
    }

    /// Record a production fact with a fresh jitter sample. Offline replay uses
    /// `record_fact`, which intentionally keeps the historical midpoint sample.
    pub fn record_fact_with_production_jitter(
        &mut self,
        actor: &Writer,
        fact: GatewayFact,
        now_ms: u64,
    ) -> Result<Effect, AdapterError> {
        let entropy = uuid::Uuid::new_v4().as_u128();
        let sample = (entropy >> 75) as u64 as f64 / ((1_u64 << 53) - 1) as f64;
        self.record_fact_with_jitter_sample(actor, fact, now_ms, sample)
    }

    pub fn record_fact_with_jitter_sample(
        &mut self,
        actor: &Writer,
        fact: GatewayFact,
        now_ms: u64,
        jitter_sample: f64,
    ) -> Result<Effect, AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if !(0.0..=1.0).contains(&jitter_sample) || !jitter_sample.is_finite() {
            return Err(AdapterError::InvalidInput("invalid retry jitter sample"));
        }
        // A redelivered negative result is evidence for one attempt only.
        // A verified positive receipt remains valid for the business key.
        match &fact {
            GatewayFact::OutcomeUnknown { key, attempt }
            | GatewayFact::ConfirmedAbsent { key, attempt, .. }
            | GatewayFact::StatusNotFound { key, attempt }
            | GatewayFact::StatusRejected { key, attempt, .. } => {
                let current = self
                    .submissions
                    .get(key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
                if *attempt == 0 || *attempt != current.attempts {
                    return Err(AdapterError::InvalidInput("stale dispatch attempt"));
                }
            }
            _ => {}
        }
        let effect = self.apply_fact(fact, now_ms, jitter_sample)?;
        self.updated_at_ms = now_ms;
        Ok(effect)
    }

    fn apply_fact(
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
                let current = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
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
                if current.withdrawn {
                    return Ok(Effect::Withdrawn { key });
                }
                if let Some(by_version) = current.superseded_by_version {
                    return Ok(Effect::Superseded { key, by_version });
                }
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

    pub(crate) fn record_desk_receipt(
        &mut self,
        actor: &Writer,
        desk: &str,
        key: String,
        receipt_id: String,
        source_sha256: String,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        self.apply_receipt(desk, key, receipt_id, source_sha256, now_ms)?;
        self.updated_at_ms = now_ms;
        Ok(())
    }

    fn apply_receipt(
        &mut self,
        desk: &str,
        key: String,
        receipt_id: String,
        source_sha256: String,
        now_ms: u64,
    ) -> Result<Effect, AdapterError> {
        if receipt_id.is_empty()
            || receipt_id.len() > 200
            || receipt_id
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(AdapterError::InvalidInput("invalid official receipt id"));
        }
        // Check both the active checkpoint and durable ownership across versions.
        if self.submissions.values().any(|s| {
            s.key != key
                && s.official_receipt
                    .as_ref()
                    .is_some_and(|r| r.matches_desk(desk) && r.receipt_id == receipt_id)
        }) {
            return Err(AdapterError::ReceiptConflict(key));
        }
        if store::Ledger::open(self.store.as_ref())?.receipt_conflicts(desk, &receipt_id, &key)? {
            return Err(AdapterError::ReceiptConflict(key));
        }
        let current = self
            .submissions
            .get(&key)
            .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
        if current.source_sha256 != source_sha256 {
            return Err(AdapterError::SourceMismatch(key));
        }
        if let Some(receipt) = &current.official_receipt {
            return if receipt.matches_desk(desk)
                && receipt.receipt_id == receipt_id
                && current.status == SubmissionStatus::Reconciled
            {
                Ok(Effect::Reconciled {
                    key,
                    receipt_id: receipt.receipt_id.clone(),
                })
            } else {
                Err(AdapterError::ReceiptConflict(key))
            };
        }
        if current.attempts == 0
            || !matches!(
                current.status,
                SubmissionStatus::Dispatching
                    | SubmissionStatus::UncertainAwaitingQuery
                    | SubmissionStatus::RetryScheduled
                    | SubmissionStatus::FailedTerminal
                    | SubmissionStatus::Paused
                    | SubmissionStatus::AwaitingRecheck
                    | SubmissionStatus::Pending
                    | SubmissionStatus::Superseded
                    | SubmissionStatus::Withdrawn
            )
        {
            return Err(self.invalid_transition(&key));
        }
        let sub = self.submission_mut(&key)?;
        sub.status = SubmissionStatus::Reconciled;
        sub.dispatch_conflicted = false;
        sub.last_error = None;
        sub.next_retry_at_ms = None;
        sub.updated_at_ms = now_ms;
        sub.official_receipt = Some(OfficialReceipt {
            desk: desk.to_owned(),
            receipt_id: receipt_id.clone(),
            source_sha256,
            observed_at_ms: now_ms,
        });
        self.consecutive_retryable_failures = 0;
        self.circuit_open_until_ms = None;
        Ok(Effect::Reconciled { key, receipt_id })
    }
}
