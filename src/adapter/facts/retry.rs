use super::*;
use crate::goldbach_retry::Backoff;

impl Adapter {
    fn retry_delay_ms(&self, attempt: u32, jitter_sample: f64) -> Option<u64> {
        let policy = Backoff {
            base_seconds: self.config.backoff_base_ms as f64 / 1000.,
            max_seconds: self.config.backoff_max_ms as f64 / 1000.,
            jitter_ratio: 0.25,
        };
        let seconds = policy.delay(u64::from(attempt), jitter_sample)?;
        Some((seconds * 1000.).round() as u64)
    }

    fn schedule_retry(
        &mut self,
        key: &str,
        now_ms: u64,
        retry_after_ms: Option<u64>,
        jitter_sample: f64,
    ) -> Result<Effect, AdapterError> {
        let attempts = self
            .submissions
            .get(key)
            .ok_or_else(|| AdapterError::UnknownSubmission(key.to_string()))?
            .attempts;
        let delay = self
            .retry_delay_ms(attempts, jitter_sample)
            .ok_or(AdapterError::InvalidInput("invalid retry policy"))?;
        let retry_floor = now_ms.saturating_add(retry_after_ms.unwrap_or(0));
        let until_ms = now_ms.saturating_add(delay).max(retry_floor);
        let sub = self.submission_mut(key)?;
        sub.status = SubmissionStatus::RetryScheduled;
        sub.next_retry_at_ms = Some(until_ms);
        sub.updated_at_ms = now_ms;
        self.consecutive_retryable_failures = self.consecutive_retryable_failures.saturating_add(1);
        if self.consecutive_retryable_failures >= self.config.circuit_failure_threshold {
            self.circuit_open_until_ms =
                Some(now_ms.saturating_add(self.config.circuit_cooldown_ms));
        }
        Ok(Effect::RetryScheduled {
            key: key.to_string(),
            at_ms: until_ms,
            attempt: attempts,
        })
    }

    pub(super) fn confirm_absent(
        &mut self,
        key: String,
        now_ms: u64,
        http_status: Option<u16>,
        class: ErrorClass,
        retry_after_ms: Option<u64>,
        jitter_sample: f64,
    ) -> Result<Effect, AdapterError> {
        let current = self.submissions.get(&key).expect("submission exists");
        if current.withdrawn {
            self.submission_mut(&key)?.updated_at_ms = now_ms;
            self.submission_mut(&key)?.status = SubmissionStatus::Withdrawn;
            self.submission_mut(&key)?.last_error =
                Some("confirmed_absent_after_retraction".into());
            return Ok(Effect::Withdrawn { key });
        }
        if let Some(by_version) = current.superseded_by_version {
            self.submission_mut(&key)?.updated_at_ms = now_ms;
            self.submission_mut(&key)?.status = SubmissionStatus::Superseded;
            self.submission_mut(&key)?.last_error = Some("confirmed_absent_after_supersede".into());
            return Ok(Effect::Superseded { key, by_version });
        }

        if class == ErrorClass::Terminal || current.attempts >= self.config.max_attempts {
            let reason = if class == ErrorClass::Terminal {
                format!(
                    "terminal_http_{}",
                    http_status.expect("classified HTTP failure")
                )
            } else {
                "retry_budget_exhausted".into()
            };
            let sub = self.submission_mut(&key)?;
            sub.status = SubmissionStatus::FailedTerminal;
            sub.last_error = Some(reason.clone());
            sub.next_retry_at_ms = None;
            sub.updated_at_ms = now_ms;
            Ok(Effect::DeadLettered { key, reason })
        } else if !self.authorized_for(current) {
            // A pause must not charge the shared circuit or erase the transport's retry floor.
            let delay = self
                .retry_delay_ms(current.attempts, jitter_sample)
                .ok_or(AdapterError::InvalidInput("invalid retry policy"))?;
            let sub = self.submission_mut(&key)?;
            sub.status = SubmissionStatus::Paused;
            sub.next_retry_at_ms =
                Some(now_ms.saturating_add(delay.max(retry_after_ms.unwrap_or(0))));
            sub.updated_at_ms = now_ms;
            sub.last_error = Some("paused_after_confirmed_absence".into());
            Ok(Effect::BlockedByAuthorization { key })
        } else {
            let sub = self.submission_mut(&key)?;
            sub.last_error = Some(
                http_status
                    .map(|status| format!("confirmed_absent_http_{status}"))
                    .unwrap_or_else(|| "confirmed_absent_after_query".into()),
            );
            sub.updated_at_ms = now_ms;
            self.schedule_retry(&key, now_ms, retry_after_ms, jitter_sample)
        }
    }
}
