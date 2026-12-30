use super::*;

impl Adapter {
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

    pub(super) fn apply_receipt(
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
