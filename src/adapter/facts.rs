mod receipt;
mod retry;
mod transitions;

use super::*;
use crate::goldbach_retry::ErrorClass;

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
}
