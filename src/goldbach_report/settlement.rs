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

use super::{ApplyOutcome, ReportOutcome, Roster};
use crate::cutover_store::{CutoverStore, StoreError};
use crate::problem_pass::StagedProblemPass;
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

fn append_settle_event(
    tx: &Transaction<'_>,
    key: &str,
    member_id: &str,
    subject: &str,
    points: f64,
    now: f64,
) -> Result<(), StoreError> {
    let event_id = Uuid::new_v4().to_string();
    let inserted = tx.execute(
        "INSERT OR IGNORE INTO score_ledger_events
            (event_id, source, member_id, subject, points, reversal_of, idempotency_key, created_at)
         VALUES (?1, 'problem_pass', ?2, ?3, ?4, NULL, ?5, ?6)",
        params![event_id, member_id, subject, points, key, now],
    )?;
    if inserted == 1 {
        return Ok(());
    }
    let stored: Option<(String, String, String, f64)> = tx
        .query_row(
            "SELECT source, member_id, subject, points
             FROM score_ledger_events WHERE idempotency_key=?1",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((source, stored_member, stored_subject, stored_points)) = stored else {
        return Err(StoreError::Conflict(
            "score ledger settle key could not be verified".into(),
        ));
    };
    let identical = source == "problem_pass"
        && stored_member == member_id
        && stored_subject == subject
        && (stored_points - points).abs() <= 1e-9;
    if !identical {
        return Err(StoreError::Conflict(
            "score ledger idempotency conflict on report settle key".into(),
        ));
    }
    Ok(())
}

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

fn split_correction_key(key: &str) -> Option<(&str, u32)> {
    let (base, suffix) = key.rsplit_once(":g")?;
    let generation = suffix.parse::<u32>().ok()?;
    (generation >= 2 && suffix.bytes().all(|b| b.is_ascii_digit())).then_some((base, generation))
}

/// Resolve the preceding credit from the full local key. A member ID can
/// itself end in `:g2`, so a numeric suffix alone does not imply a correction.
pub(crate) fn previous_settle_key(key: &str, member_id: &str) -> Option<String> {
    let (base, generation) = split_correction_key(key)?;
    if !base.strip_suffix(member_id)?.ends_with(":settle:") {
        return None;
    }
    Some(if generation == 2 {
        base.to_owned()
    } else {
        format!("{base}:g{}", generation - 1)
    })
}

fn is_exact_batch_settle_key(key_prefix: &str, member_id: &str, idempotency_key: &str) -> bool {
    let base_key = format!("{key_prefix}{member_id}");
    idempotency_key == base_key
        || split_correction_key(idempotency_key).is_some_and(|(base, _)| base == base_key)
}

fn reverse_report_batch(
    tx: &Transaction<'_>,
    desk: &str,
    submission_id: &str,
    now: f64,
) -> Result<usize, StoreError> {
    let key_prefix = format!("{desk}:{submission_id}:settle:");
    let rows: Vec<(String, String, f64, String)> = {
        let mut stmt = tx.prepare(
            "SELECT o.event_id, o.member_id, o.points, o.idempotency_key
             FROM score_ledger_events o
             WHERE o.source='problem_pass'
               AND substr(o.idempotency_key, 1, length(?1)) = ?1
               AND NOT EXISTS (
                   SELECT 1 FROM score_ledger_events r WHERE r.reversal_of = o.event_id
               )
             ORDER BY o.created_at, o.event_id",
        )?;
        let mapped = stmt.query_map([&key_prefix], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?;
        let mut collected = Vec::new();
        for row in mapped {
            collected.push(row?);
        }
        collected
    };

    let reason = format!("receiver reversed report {desk}:{submission_id}");
    let mut reversed = 0usize;
    for (event_id, member_id, points, idempotency_key) in rows {
        if !is_exact_batch_settle_key(&key_prefix, &member_id, &idempotency_key) {
            continue;
        }
        let reversal_points = -points;
        let key = format!("reversal:{event_id}");
        let rev_event_id = Uuid::new_v4().to_string();
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO score_ledger_events
                (event_id, source, member_id, subject, points, reversal_of, idempotency_key, created_at)
             VALUES (?1, 'reversal', ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                rev_event_id,
                member_id,
                reason,
                reversal_points,
                event_id,
                key,
                now
            ],
        )?;
        if inserted == 1 {
            reversed += 1;
            continue;
        }
        let existing: Option<(String, f64)> = tx
            .query_row(
                "SELECT member_id, points FROM score_ledger_events WHERE reversal_of=?1",
                [&event_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let matches = existing.is_some_and(|(stored_member, stored_points)| {
            stored_member == member_id && (stored_points - reversal_points).abs() <= 1e-9
        });
        if !matches {
            return Err(StoreError::Conflict(
                "score ledger reversal conflict for reversed report batch".into(),
            ));
        }
    }
    Ok(reversed)
}

fn persist_staged_pass(
    tx: &Transaction<'_>,
    desk: &str,
    submission_id: &str,
    item: &StagedProblemPass,
    now: f64,
) -> Result<(), StoreError> {
    let updated = serde_json::to_string(item)?;
    tx.execute(
        "UPDATE staged_passes SET data_json=?3, updated_at=?4, version=version+1
         WHERE desk=?1 AND receipt_key=?2",
        params![desk, submission_id, updated, now],
    )?;
    Ok(())
}

/// Apply one distributions verdict atomically in local SQLite (`BEGIN IMMEDIATE`).
pub fn apply_report_result(
    store: &CutoverStore,
    desk: &str,
    submission_id: &str,
    outcome: &ReportOutcome,
    roster: &Roster,
    now: f64,
) -> Result<ApplyOutcome, StoreError> {
    if desk.is_empty() || desk.contains(':') {
        return Err(StoreError::Query("invalid batch desk".into()));
    }
    if submission_id.is_empty() {
        return Err(StoreError::Query("invalid submission_id".into()));
    }
    if !now.is_finite() || now < 0. {
        return Err(StoreError::Query("invalid report time".into()));
    }
    if matches!(outcome, ReportOutcome::Pending) {
        return Ok(ApplyOutcome::NotApplied);
    }

    let mut db = store.connect()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let raw: Option<String> = tx
        .query_row(
            "SELECT data_json FROM staged_passes WHERE desk=?1 AND receipt_key=?2",
            params![desk, submission_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Err(StoreError::NotFound(format!(
            "staged problem pass ({desk:?}, {submission_id:?}) not found"
        )));
    };
    let mut item: StagedProblemPass = serde_json::from_str(&raw)?;
    if item.desk.as_deref() != Some(desk) || item.receipt_key != submission_id {
        return Err(StoreError::Conflict(
            "staged pass key does not match row identity".into(),
        ));
    }

    let mut frozen_members: BTreeSet<String> = item.ratio_vector.keys().cloned().collect();
    if frozen_members.is_empty() {
        frozen_members = roster.keys().cloned().collect();
    }
    let sent_uids: Option<BTreeSet<u64>> = item.frozen_request_body.as_deref().and_then(|body| {
        serde_json::from_str::<Value>(body).ok().and_then(|v| {
            v.get("members").and_then(Value::as_array).map(|arr| {
                arr.iter()
                    .filter_map(|m| m.get("uid").and_then(Value::as_u64))
                    .collect::<BTreeSet<u64>>()
            })
        })
    });

    // Frozen UID mappings take precedence over the live roster so an unbound or
    // renamed member keeps its attribution for settlement & reversal.
    let mut uid_to_member: BTreeMap<u64, String> = item
        .frozen_uid_members
        .iter()
        .flatten()
        .filter(|(_, member)| !member.trim().is_empty())
        .map(|(uid, member)| (*uid, member.clone()))
        .collect();
    for (member, (uid, _)) in roster {
        uid_to_member.entry(*uid).or_insert_with(|| member.clone());
    }

    let already_confirmed = item.confirmed;
    let previously_confirmed_points = item.confirmed_points;
    let previously_verdict = item.confirmed_verdict.clone();
    let previously_awards = item.confirmed_awards.clone();
    let subject = format!("{desk}:{submission_id}");
    let settle_key = |member: &str| format!("{desk}:{submission_id}:settle:{member}");
    let mut awarded_points = 0f64;

    if matches!(outcome, ReportOutcome::Reversed) {
        if already_confirmed && matches!(previously_verdict.as_deref(), Some("no_credit")) {
            return Err(StoreError::Conflict(
                "a no_credit batch cannot be replayed as reversed".into(),
            ));
        }
        let reversed = reverse_report_batch(&tx, desk, submission_id, now)?;
        if already_confirmed && previously_verdict.as_deref() == Some("reversed") && reversed == 0 {
            if !item.reported || item.report_stuck {
                item.reported = true;
                item.report_stuck = false;
                persist_staged_pass(&tx, desk, submission_id, &item, now)?;
            }
            tx.commit()?;
            return Ok(ApplyOutcome::Applied);
        }
        item.confirmed = true;
        item.reported = true;
        item.report_stuck = false;
        item.confirmed_verdict = Some("reversed".to_owned());
        if !already_confirmed {
            item.confirmed_points = 0.;
            item.confirmed_awards = Some(Vec::new());
        }
        persist_staged_pass(&tx, desk, submission_id, &item, now)?;
        tx.commit()?;
        return Ok(ApplyOutcome::Applied);
    }

    if let ReportOutcome::Posted { awards } = outcome {
        let mut seen = BTreeSet::new();
        for (uid, units) in awards {
            if !seen.insert(*uid) {
                return Err(StoreError::Decode("duplicate award uid".into()));
            }
            awarded_points += *units as f64;
        }
        let expected: BTreeMap<u64, String> = match &sent_uids {
            Some(uids) if !uids.is_empty() => uids
                .iter()
                .map(|uid| {
                    let member = uid_to_member.get(uid).cloned().ok_or_else(|| {
                        StoreError::Conflict(format!(
                            "frozen report UID {uid} has no stable member mapping"
                        ))
                    })?;
                    Ok((*uid, member))
                })
                .collect::<Result<BTreeMap<_, _>, StoreError>>()?,
            _ => roster
                .iter()
                .filter(|(member, _)| frozen_members.contains(*member))
                .map(|(member, (uid, _))| (*uid, member.clone()))
                .collect(),
        };
        let resettle_after_reversal =
            already_confirmed && matches!(previously_verdict.as_deref(), Some("reversed"));
        if already_confirmed && !resettle_after_reversal {
            if matches!(previously_verdict.as_deref(), Some("no_credit")) {
                return Err(StoreError::Conflict(
                    "a no_credit batch cannot be replayed as posted".into(),
                ));
            }
            if (awarded_points - previously_confirmed_points).abs() > 1e-9 {
                return Err(StoreError::Conflict(
                    "confirmed report batch replayed with different awards".into(),
                ));
            }
            if let Some(stored) = &previously_awards {
                let stored_map: BTreeMap<u64, f64> = stored.iter().cloned().collect();
                let incoming: BTreeMap<u64, f64> = awards
                    .iter()
                    .map(|(uid, units)| (*uid, *units as f64))
                    .collect();
                if stored_map.len() != incoming.len() || stored_map != incoming {
                    return Err(StoreError::Conflict(
                        "confirmed report batch replayed with different per-member awards".into(),
                    ));
                }
            } else {
                let stored_uids: BTreeSet<u64> = expected.keys().copied().collect();
                if !seen.is_subset(&stored_uids) || seen.len() != stored_uids.len() {
                    return Err(StoreError::Conflict(
                        "confirmed report batch replayed with a different member set".into(),
                    ));
                }
                for (uid, units) in awards {
                    let Some(member_id) = expected.get(uid) else {
                        return Err(StoreError::Conflict(
                            "confirmed batch is missing a recorded member award".into(),
                        ));
                    };
                    let key = settle_key(member_id);
                    let stored: Option<(String, String, f64)> = tx
                        .query_row(
                            "SELECT source, subject, points FROM score_ledger_events
                             WHERE idempotency_key=?1",
                            [&key],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                        )
                        .optional()?;
                    let Some((source, stored_subject, stored_points)) = stored else {
                        return Err(StoreError::Conflict(
                            "confirmed batch is missing a recorded member award".into(),
                        ));
                    };
                    if source != "problem_pass"
                        || stored_subject != subject
                        || (stored_points - *units as f64).abs() > 1e-9
                    {
                        return Err(StoreError::Conflict(
                            "confirmed report batch replayed with different per-member awards"
                                .into(),
                        ));
                    }
                }
            }
            if !item.reported || item.report_stuck {
                item.reported = true;
                item.report_stuck = false;
                persist_staged_pass(&tx, desk, submission_id, &item, now)?;
            }
            tx.commit()?;
            return Ok(ApplyOutcome::Applied);
        }
        if resettle_after_reversal {
            // Defensive: a batch recorded as reversed must have a zero net
            // ledger baseline before the corrected settlement is booked
            // (also repairs rows where only the staging flag moved).
            reverse_report_batch(&tx, desk, submission_id, now)?;
        }

        let required_uids: BTreeSet<u64> = if resettle_after_reversal {
            match &previously_awards {
                Some(stored) if !stored.is_empty() => stored.iter().map(|(uid, _)| *uid).collect(),
                _ => expected.keys().copied().collect(),
            }
        } else {
            expected.keys().copied().collect()
        };
        for (uid, _) in awards {
            if !required_uids.contains(uid) {
                return Err(StoreError::Query(
                    "distribution response names a UID that was not requested".into(),
                ));
            }
        }
        if seen.len() != required_uids.len() {
            return Err(StoreError::Query(
                "distribution response omits a requested member UID".into(),
            ));
        }
        for (uid, units) in awards {
            let Some(member_id) = expected.get(uid) else {
                return Err(StoreError::Query(
                    "distribution response names a UID that was not requested".into(),
                ));
            };
            let points = *units as f64;
            if !points.is_finite() || points < 0. {
                return Err(StoreError::Query("invalid report award".into()));
            }
            let base_key = settle_key(member_id);
            let key = if resettle_after_reversal {
                next_settle_key(&tx, &base_key)?
            } else {
                base_key
            };
            append_settle_event(&tx, &key, member_id, &subject, points, now)?;
        }
    } else if matches!(outcome, ReportOutcome::NoCredit) && already_confirmed {
        if matches!(previously_verdict.as_deref(), Some("posted")) {
            return Err(StoreError::Conflict(
                "a posted batch cannot be replayed as no_credit".into(),
            ));
        }
        if previously_confirmed_points.abs() > 1e-9 {
            return Err(StoreError::Conflict(
                "a credited batch cannot be replayed as no_credit".into(),
            ));
        }
        if let Some(stored) = &previously_awards {
            if !stored.is_empty() {
                return Err(StoreError::Conflict(
                    "a batch with recorded awards cannot be replayed as no_credit".into(),
                ));
            }
        }
        for member_id in &frozen_members {
            let key = settle_key(member_id);
            let exists: Option<i32> = tx
                .query_row(
                    "SELECT 1 FROM score_ledger_events WHERE idempotency_key=?1",
                    [&key],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_some() {
                return Err(StoreError::Conflict(
                    "a batch with recorded awards cannot be replayed as no_credit".into(),
                ));
            }
        }
        if !item.reported || item.report_stuck {
            item.reported = true;
            item.report_stuck = false;
            persist_staged_pass(&tx, desk, submission_id, &item, now)?;
        }
        tx.commit()?;
        return Ok(ApplyOutcome::Applied);
    }

    item.confirmed = true;
    item.reported = true;
    item.report_stuck = false;
    item.confirmed_points = awarded_points;
    item.confirmed_verdict = Some(match outcome {
        ReportOutcome::Posted { .. } => "posted".to_owned(),
        ReportOutcome::Reversed => "reversed".to_owned(),
        _ => "no_credit".to_owned(),
    });
    item.confirmed_awards = Some(match outcome {
        ReportOutcome::Posted { awards } => awards
            .iter()
            .map(|(uid, units)| (*uid, *units as f64))
            .collect(),
        _ => Vec::new(),
    });
    persist_staged_pass(&tx, desk, submission_id, &item, now)?;
    tx.commit()?;
    Ok(ApplyOutcome::Applied)
}
