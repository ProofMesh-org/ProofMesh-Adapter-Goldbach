use super::PostedAwards;
use crate::cutover_store::StoreError;
use crate::problem_pass::StagedProblemPass;
use rusqlite::{OptionalExtension, Transaction};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn validate_posted(
    tx: &Transaction<'_>,
    item: &StagedProblemPass,
    posted: &PostedAwards<'_>,
    subject: &str,
    settle_key: impl Fn(&str) -> String,
) -> Result<(), StoreError> {
    let awards = posted.awards;
    let awarded_points = posted.awarded_points;
    let expected = &posted.expected;
    let seen = &posted.seen;
    if matches!(item.confirmed_verdict.as_deref(), Some("no_credit")) {
        return Err(StoreError::Conflict(
            "a no_credit batch cannot be replayed as posted".into(),
        ));
    }
    if (awarded_points - item.confirmed_points).abs() > 1e-9 {
        return Err(StoreError::Conflict(
            "confirmed report batch replayed with different awards".into(),
        ));
    }
    if let Some(stored) = &item.confirmed_awards {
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
                    "confirmed report batch replayed with different per-member awards".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn validate_no_credit(
    tx: &Transaction<'_>,
    item: &StagedProblemPass,
    frozen_members: &BTreeSet<String>,
    settle_key: impl Fn(&str) -> String,
) -> Result<(), StoreError> {
    if matches!(item.confirmed_verdict.as_deref(), Some("posted")) {
        return Err(StoreError::Conflict(
            "a posted batch cannot be replayed as no_credit".into(),
        ));
    }
    if item.confirmed_points.abs() > 1e-9 {
        return Err(StoreError::Conflict(
            "a credited batch cannot be replayed as no_credit".into(),
        ));
    }
    if let Some(stored) = &item.confirmed_awards {
        if !stored.is_empty() {
            return Err(StoreError::Conflict(
                "a batch with recorded awards cannot be replayed as no_credit".into(),
            ));
        }
    }
    for member_id in frozen_members {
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
    Ok(())
}
