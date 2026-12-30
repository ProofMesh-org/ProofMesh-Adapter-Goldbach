//! Ledger settlement, reversal, and correction-generation application for
//! Goldbach distribution verdicts, faithfully ported from `ProofMesh`
//! `pm-data::goldbach_report::settlement` (#949) onto local SQLite.
//!
//! Key invariants preserved verbatim:
//! - Batch identity is `(desk, submission_id)`; empty `desk` or `:` in `desk` is rejected.
//! - First settlement uses `{desk}:{submission_id}:settle:{member_id}`.
//! - Reversals match ONLY exact `{desk}:{submission_id}:settle:{member_id}` and
//!   `:g{n}` (`n >= 2`) unreversed `problem_pass` rows (never by `subject`), and
//!   append `source='reversal'`, `points=-orig.points`, `reversal_of=orig.event_id`,
//!   `idempotency_key=reversal:{event_id}`.
//! - Corrected `posted` after `reversed` allocates the next generation `:g2`, `:g3`, ...
//!   and validates the exact requested UID set against `frozen_uid_members` / reversed history.
//! - `no_credit` cannot replay over a `posted`/credited batch, nor can `posted`/`reversed`
//!   replay over a `no_credit` batch.

mod apply;
mod ledger;

pub use apply::apply_report_result;

use crate::cutover_store::StoreError;
use rusqlite::{params, Transaction};

/// First settlement keeps `{desk}:{submission}:settle:{member}`; later
/// correction generations after reversal append `:g2`, `:g3`, ...
pub fn next_settle_key(tx: &Transaction<'_>, base_key: &str) -> Result<String, StoreError> {
    let prefix = format!("{base_key}:g");
    let mut stmt = tx.prepare(
        "SELECT idempotency_key FROM score_ledger_events
         WHERE idempotency_key = ?1 OR substr(idempotency_key, 1, length(?2)) = ?2",
    )?;
    let rows = stmt.query_map(params![base_key, prefix], |r| r.get::<_, String>(0))?;
    let mut has_base = false;
    let mut max_generation: Option<u32> = None;
    for row in rows {
        let key = row?;
        if key == base_key {
            has_base = true;
        } else if let Some(generation) = key
            .strip_prefix(&prefix)
            .and_then(|rest| rest.parse::<u32>().ok())
            .filter(|generation| *generation >= 2)
        {
            max_generation = Some(match max_generation {
                Some(current) => current.max(generation),
                None => generation,
            });
        }
    }
    if !has_base {
        return Ok(base_key.to_string());
    }
    let generation = max_generation.map(|g| g.saturating_add(1)).unwrap_or(2);
    Ok(format!("{base_key}:g{generation}"))
}

/// Resolve the award chain from the full local key. A member ID can
/// itself end in `:g2`, so a numeric suffix alone does not imply a correction.
pub(crate) fn split_correction_key<'a>(key: &'a str, member_id: &str) -> Option<(&'a str, u32)> {
    let (base, suffix) = key.rsplit_once(":g")?;
    if !base.strip_suffix(member_id)?.ends_with(":settle:") {
        return None;
    }
    let generation = suffix.parse::<u32>().ok()?;
    (generation >= 2 && suffix.bytes().all(|b| b.is_ascii_digit())).then_some((base, generation))
}
