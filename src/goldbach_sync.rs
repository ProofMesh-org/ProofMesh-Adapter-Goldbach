//! Progress for the adapter's v4 Goldbach catalogue scheduler.

mod detail;
mod progress;

#[cfg(test)]
mod external_state_tests;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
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
