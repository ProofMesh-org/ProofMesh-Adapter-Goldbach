//! Progress for the adapter's v4 Goldbach catalogue scheduler.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Source {
    Host,
}
impl Source {
    pub fn key(self) -> &'static str {
        "goldbach_host_sync_state"
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tier {
    Full,
    Priority,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Decision {
    Deferred(f64),
    Run(Tier),
    Idle,
}

/// Resume after the last attempted task in each desk, independently of
/// catalogue refresh timestamps. Rotate the starting desk across batches too.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PriorityCursor {
    pub after: BTreeMap<String, String>,
    pub last_desk: Option<String>,
    /// Reserve a turn after backoff before starting another full scan.
    #[serde(default)]
    pub retry_pending: bool,
}

/// The next detail to try, inclusive. The completed prefix is staged in
/// SQLite separately so status and the scheduler checkpoint stay small.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FullCursor {
    pub snapshot: String,
    pub next_task: String,
    pub started_at: f64,
    // import_max and the final counters cover the entire full scan.
    pub imported: usize,
    pub fetch_errors: u64,
    pub parse_errors: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Progress {
    pub schema_version: u8,
    pub last_full_sync_at: f64,
    pub last_priority_sync_at: f64,
    pub retry_after: f64,
    pub full_sync_runs: u64,
    pub priority_sync_runs: u64,
    pub priority_checks: u64,
    #[serde(default)]
    pub priority_cursor: PriorityCursor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_cursor: Option<FullCursor>,
    pub grace_period_pauses: u64,
    pub fast_retirements: u64,
    pub rate_limit_deferrals: u64,
}
#[derive(Clone, Copy, Debug)]
pub enum Update {
    RateLimited {
        until: f64,
    },
    Finished {
        tier: Tier,
        at: f64,
        checked: u64,
        grace_pauses: u64,
        retirements: u64,
    },
}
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
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn full_priority_idle_then_full_respects_deadline() {
        let mut progress = Progress::read(&json!({})).unwrap();
        for (now, expected) in [
            (1000., Decision::Run(Tier::Full)),
            (1020., Decision::Run(Tier::Priority)),
            (1025., Decision::Idle),
            (1310., Decision::Run(Tier::Full)),
        ] {
            let decision = progress.due(now, 300., 15.);
            assert_eq!(decision, expected);
            if let Decision::Run(tier) = decision {
                progress = progress
                    .advance(Update::Finished {
                        tier,
                        at: now,
                        checked: 1,
                        grace_pauses: 0,
                        retirements: 0,
                    })
                    .unwrap();
            }
        }
        progress = progress
            .advance(Update::RateLimited { until: 1400. })
            .unwrap();
        assert_eq!(progress.due(1350., 300., 15.), Decision::Deferred(1400.));
        assert_eq!(
            (progress.full_sync_runs, progress.priority_sync_runs),
            (2, 1)
        );
        assert_eq!(progress.retry_after, 1400.);
    }

    #[test]
    fn two_tier_tick_and_rate_limit_boundaries() {
        let mut p =
            Progress::read(&json!({"priority_checks":true,"last_full_sync_at":-1})).unwrap();
        let finish = |tier, at| Update::Finished {
            tier,
            at,
            checked: 3,
            grace_pauses: 1,
            retirements: 2,
        };
        for (now, tier) in [(1000., Tier::Full), (1001., Tier::Priority)] {
            assert_eq!(p.due(now, 300., 15.), Decision::Run(tier));
            p = p.advance(finish(tier, now)).unwrap();
        }
        assert_eq!(p.priority_checks, 3);
        assert_eq!(p.grace_period_pauses, 2);
        assert_eq!(p.fast_retirements, 4);
        assert_eq!(p.due(1002., 300., 15.), Decision::Idle);
        assert!(p.advance(finish(Tier::Full, 999.)).is_none());
        p = p
            .advance(Update::RateLimited { until: 1400. })
            .unwrap()
            .advance(Update::RateLimited { until: 1200. })
            .unwrap();
        assert_eq!(p.due(1350., 300., 15.), Decision::Deferred(1400.));
        assert!(p.advance(finish(Tier::Priority, 1350.)).is_none());
        assert_eq!(p.due(1400., 300., 15.), Decision::Run(Tier::Full));
        assert!(Progress::read(&json!({"schema_version":2})).is_none());
    }
}

/// Only a confirmed verdict permits retirement. An ambiguous status must
/// never reopen a task or clear its existing pause.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalState {
    Solved,
    Grace,
    Review,
    ClosedClaims,
    Open,
    Unknown,
}
pub struct Detail {
    pub task_id: String,
    pub module: String,
    pub statement: String,
    pub state: ExternalState,
}
impl Detail {
    pub fn parse(expected: &str, raw: &Value) -> Option<Self> {
        if expected.len() > 200
            || !crate::is_goldbach_gap_id(expected)
            || raw["id"].as_str() != Some(expected)
        {
            return None;
        }
        let module = match raw["module"].as_str().filter(|s| !s.is_empty()) {
            Some(value) => value.to_owned(),
            None => {
                let file = raw["file"].as_str()?;
                let file = file.strip_prefix("lean/").unwrap_or(file);
                file.strip_suffix(".lean").unwrap_or(file).replace('/', ".")
            }
        };
        let mut statement = String::new();
        let mut chars = raw["statement"].as_str()?.chars().peekable();
        while let Some(c) = chars.next() {
            statement.push(c);
            if (c.is_ascii_alphanumeric() || c == '_') && chars.next_if_eq(&'%').is_some() {
                statement.push_str(" % ");
                while chars.next_if(|v| matches!(v, ' ' | '\t')).is_some() {}
            }
        }
        let statement = statement.trim().replace("\r\n", "\n");
        if module.is_empty() || statement.is_empty() {
            return None;
        }
        let state = ExternalState::parse(raw)?;
        Some(Self {
            task_id: expected.into(),
            module,
            statement,
            state,
        })
    }
}

impl ExternalState {
    pub(crate) fn blocks_listing(&self) -> bool {
        matches!(
            self,
            Self::Solved | Self::Grace | Self::Review | Self::ClosedClaims
        )
    }

    /// Parse the common verdict fields of catalogue entries and detailed responses.
    pub fn parse(raw: &Value) -> Option<Self> {
        raw.as_object()?;
        let status = match &raw["status"] {
            Value::Null => String::new(),
            v => v.as_str()?.trim().to_ascii_lowercase(),
        };
        for key in [
            "proved",
            "resolved",
            "grace_period",
            "answer_review",
            "claims_closed",
        ] {
            if !raw[key].is_null() && !raw[key].is_boolean() {
                return None;
            }
        }
        // Live upstream `/api/task` returns `refutation` as either `null`, a
        // boolean, or a rich object `{"status": "verified", ...}`.
        let (refutation_verified, refutation_pending) = match &raw["refutation"] {
            Value::Null | Value::Bool(false) => (false, false),
            Value::Bool(true) => (true, false),
            Value::Object(obj) if obj.is_empty() => (false, false),
            Value::Object(obj) => {
                let verified = obj.get("status").and_then(Value::as_str).is_some_and(|s| {
                    matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "verified" | "accepted" | "proved"
                    )
                });
                (verified, !verified)
            }
            _ => return None,
        };
        let state = if raw["proved"] == true
            || raw["resolved"] == true
            || refutation_verified
            || matches!(
                status.as_str(),
                "proved" | "resolved" | "closed" | "refuted"
            ) {
            ExternalState::Solved
        } else if raw["grace_period"] == true || status == "grace_period" {
            ExternalState::Grace
        } else if raw["answer_review"] == true || status == "answer_review" {
            ExternalState::Review
        } else if raw["claims_closed"] == true {
            ExternalState::ClosedClaims
        } else if refutation_pending {
            ExternalState::Unknown
        } else if status == "open" || (status.is_empty() && raw["proved"] == false) {
            ExternalState::Open
        } else {
            ExternalState::Unknown
        };
        Some(state)
    }
}

#[cfg(test)]
mod external_state_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_live_upstream_refutation_object_as_solved() {
        let raw = json!({
            "id": "L-goldbach-acant-energy-s08",
            "proved": false,
            "resolved": true,
            "claims_closed": false,
            "refutation": {
                "status": "verified",
                "pr": 0,
                "handle": "wutuo6"
            },
            "file": "lean/Conjectures/Goldbach/AcantEnergyS08.lean",
            "statement": "True"
        });
        assert_eq!(ExternalState::parse(&raw), Some(ExternalState::Solved));
        let detail = Detail::parse("L-goldbach-acant-energy-s08", &raw).unwrap();
        assert_eq!(detail.state, ExternalState::Solved);
        assert_eq!(detail.module, "Conjectures.Goldbach.AcantEnergyS08");

        // Verified refutation even without `resolved: true` still retires as Solved.
        let verified_only = json!({
            "proved": false,
            "refutation": {"status": "verified"}
        });
        assert_eq!(
            ExternalState::parse(&verified_only),
            Some(ExternalState::Solved)
        );

        // Non-verified refutation object is not Open (stays Unknown until confirmed).
        let pending = json!({
            "proved": false,
            "resolved": false,
            "refutation": {"status": "pending"}
        });
        assert_eq!(ExternalState::parse(&pending), Some(ExternalState::Unknown));

        // Non-bool, non-object refutation remains invalid.
        assert_eq!(
            ExternalState::parse(&json!({"proved": false, "refutation": 123})),
            None
        );
    }
}
