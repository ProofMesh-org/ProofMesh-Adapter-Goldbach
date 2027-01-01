mod awards;
mod replay;

use super::ledger::reverse_report_batch;
use crate::cutover_store::{CutoverStore, StoreError};
use crate::goldbach_report::{ApplyOutcome, ReportOutcome, Roster};
use crate::problem_pass::StagedProblemPass;
use awards::PostedAwards;
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn persist_staged_pass(
    tx: &Transaction<'_>,
    desk: &str,
    submission_id: &str,
    item: &StagedProblemPass,
    now: f64,
) -> Result<(), StoreError> {
    let updated = serde_json::to_string(item)?;
    tx.execute(
        "DELETE FROM distribution_polls WHERE desk=?1 AND receipt_key=?2",
        params![desk, submission_id],
    )?;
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
    let previously_verdict = item.confirmed_verdict.clone();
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
        let posted = PostedAwards::new(
            awards,
            sent_uids.as_ref(),
            &uid_to_member,
            roster,
            &frozen_members,
        )?;
        awarded_points = posted.awarded_points;
        let resettle_after_reversal =
            already_confirmed && matches!(previously_verdict.as_deref(), Some("reversed"));
        if already_confirmed && !resettle_after_reversal {
            replay::validate_posted(&tx, &item, &posted, &subject, settle_key)?;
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

        posted.record(
            &tx,
            &item,
            resettle_after_reversal,
            &subject,
            settle_key,
            now,
        )?;
    } else if matches!(outcome, ReportOutcome::NoCredit) && already_confirmed {
        replay::validate_no_credit(&tx, &item, &frozen_members, settle_key)?;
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
