use super::{Decision, Progress, Tier, Update};
use serde_json::Value;

impl Progress {
    /// Invalid individual counters in old documents default to zero. Reject a
    /// future document version so a v1 writer cannot silently overwrite it.
    pub fn read(raw: &Value) -> Option<Self> {
        if raw
            .get("schema_version")
            .is_some_and(|v| v.as_u64() != Some(1))
        {
            return None;
        }
        let time = |key: &str| {
            raw[key]
                .as_f64()
                .filter(|t| t.is_finite() && *t >= 0.)
                .unwrap_or_default()
        };
        let count = |key: &str| raw[key].as_u64().unwrap_or_default();
        Some(Self {
            schema_version: 1,
            last_full_sync_at: time("last_full_sync_at"),
            last_priority_sync_at: time("last_priority_sync_at"),
            retry_after: time("retry_after"),
            full_sync_runs: count("full_sync_runs"),
            priority_sync_runs: count("priority_sync_runs"),
            priority_checks: count("priority_checks"),
            priority_cursor: serde_json::from_value(raw["priority_cursor"].clone())
                .unwrap_or_default(),
            full_cursor: serde_json::from_value(raw["full_cursor"].clone()).ok(),
            grace_period_pauses: count("grace_period_pauses"),
            fast_retirements: count("fast_retirements"),
            rate_limit_deferrals: count("rate_limit_deferrals"),
        })
    }
    pub(crate) fn full_due(&self, now: f64, full_interval: f64) -> bool {
        now - self.last_full_sync_at >= full_interval.max(0.)
    }

    pub fn due(&self, now: f64, full_interval: f64, priority_interval: f64) -> Decision {
        if ![now, full_interval, priority_interval]
            .iter()
            .all(|n| n.is_finite())
            || now < 0.
        {
            return Decision::Idle;
        }
        if self.retry_after > now {
            return Decision::Deferred(self.retry_after);
        }
        // Finish a staged full scan before priority can mutate its prefix.
        if self.full_cursor.is_none() && self.priority_cursor.retry_pending {
            return Decision::Run(Tier::Priority);
        }
        if self.full_cursor.is_some() || self.full_due(now, full_interval) {
            Decision::Run(Tier::Full)
        } else if now - self.last_priority_sync_at >= priority_interval.max(0.) {
            Decision::Run(Tier::Priority)
        } else {
            Decision::Idle
        }
    }
    pub fn advance(&self, update: Update) -> Option<Self> {
        let mut next = self.clone();
        match update {
            Update::RateLimited { until } => {
                if !until.is_finite() || until < 0. {
                    return None;
                }
                next.retry_after = self.retry_after.max(until);
                next.rate_limit_deferrals = self.rate_limit_deferrals.checked_add(1)?;
            }
            Update::Finished {
                tier,
                at,
                checked,
                grace_pauses,
                retirements,
            } => {
                if !at.is_finite() || at < self.retry_after {
                    return None;
                }
                next.retry_after = 0.;
                next.priority_cursor.retry_pending = false;
                match tier {
                    Tier::Full => {
                        if at < self.last_full_sync_at {
                            return None;
                        }
                        next.full_cursor = None;
                        next.last_full_sync_at = at;
                        next.full_sync_runs = self.full_sync_runs.checked_add(1)?;
                    }
                    Tier::Priority => {
                        if at < self.last_priority_sync_at {
                            return None;
                        }
                        next.last_priority_sync_at = at;
                        next.priority_sync_runs = self.priority_sync_runs.checked_add(1)?;
                        next.priority_checks = self.priority_checks.checked_add(checked)?;
                    }
                }
                next.grace_period_pauses = self.grace_period_pauses.checked_add(grace_pauses)?;
                next.fast_retirements = self.fast_retirements.checked_add(retirements)?;
            }
        }
        Some(next)
    }
}
