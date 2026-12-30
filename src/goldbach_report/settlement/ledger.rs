use super::split_correction_key;
use crate::cutover_store::StoreError;
use rusqlite::{params, OptionalExtension, Transaction};
use uuid::Uuid;

pub(super) fn append_settle_event(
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

fn is_exact_batch_settle_key(key_prefix: &str, member_id: &str, idempotency_key: &str) -> bool {
    let base_key = format!("{key_prefix}{member_id}");
    idempotency_key == base_key
        || split_correction_key(idempotency_key, member_id)
            .is_some_and(|(base, _)| base == base_key)
}

pub(super) fn reverse_report_batch(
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
