//! Receipt ownership is local to a desk. An empty desk denotes unknown legacy
//! ownership and conservatively reserves that ID across all desks.
use super::*;
use rusqlite::Transaction;

fn has_desk(db: &Connection, table: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='desk')",
        [table],
        |r| r.get(0),
    )
}

pub(crate) fn migrate_receipts(
    tx: &Transaction<'_>,
    project: Option<&str>,
) -> Result<(), AdapterError> {
    let old_receipts =
        table_exists(tx, "reconciled_receipts")? && !has_desk(tx, "reconciled_receipts")?;
    let old_archive =
        table_exists(tx, "submissions_archive")? && !has_desk(tx, "submissions_archive")?;
    if old_receipts {
        tx.execute_batch("ALTER TABLE reconciled_receipts RENAME TO legacy_receipts;")?;
    }
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS reconciled_receipts (
        desk TEXT NOT NULL,
        receipt_id TEXT NOT NULL,
        submission_key TEXT NOT NULL,
        project_id TEXT NOT NULL,
        delivery_id TEXT NOT NULL,
        merge_version INTEGER NOT NULL,
        source_sha256 TEXT NOT NULL,
        PRIMARY KEY(desk, receipt_id)
    );",
    )?;
    if old_receipts {
        tx.execute_batch(
            "INSERT INTO reconciled_receipts
            SELECT '',receipt_id,submission_key,project_id,delivery_id,merge_version,source_sha256
            FROM legacy_receipts;
            DROP TABLE legacy_receipts;",
        )?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_reconciled_receipts_id
            ON reconciled_receipts(receipt_id);
        CREATE INDEX IF NOT EXISTS idx_reconciled_receipts_project
            ON reconciled_receipts(project_id);
        CREATE INDEX IF NOT EXISTS idx_reconciled_receipts_delivery
            ON reconciled_receipts(delivery_id);",
    )?;
    if old_archive {
        tx.execute_batch(
            "ALTER TABLE submissions_archive ADD COLUMN desk TEXT NOT NULL DEFAULT '';",
        )?;
    }
    if table_exists(tx, "submissions_archive")? {
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_archive_receipt
            ON submissions_archive(official_receipt_id, desk);",
        )?;
    }

    if let Some(project) = project {
        // The earliest SQLite checkpoints predate both owner tables. Seed
        // their reconciled submissions before resolving desks, in the same
        // transaction as the binding. Leave unresolved IDs globally reserved.
        if table_exists(tx, "checkpoint")? {
            let (_, checkpoint) = Adapter::read_checkpoint(tx)?;
            save_owners(tx, &checkpoint)?;
        }

        // Only a unique staged receipt with the same work track can resolve
        // ownership. Neither the current catalogue nor the default desk can.
        let mut stmt = tx.prepare(
            "SELECT receipt_key, desk, task_id FROM staged_passes
             GROUP BY receipt_key HAVING count(*)=1",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let receipt: String = row.get(0)?;
            let desk: String = row.get(1)?;
            let task: String = row.get(2)?;
            let track = crate::runtime::work_track_id(project, &task);
            tx.execute(
                "UPDATE reconciled_receipts SET desk=?1
                 WHERE desk='' AND receipt_id=?2 AND project_id=?3",
                params![desk, receipt, track],
            )?;
            if old_archive {
                tx.execute(
                    "UPDATE submissions_archive SET desk=?1
                    WHERE official_receipt_id=?2 AND project_id=?3",
                    params![desk, receipt, track],
                )?;
            }
        }
    }
    Ok(())
}

// Adapter::load also serves read-only status. Recover the migrated desk without
// rewriting checkpoint bytes or advancing the writer's revision during reads.
pub(super) fn restore_desks(db: &Connection, adapter: &mut Adapter) -> Result<(), AdapterError> {
    if !has_desk(db, "reconciled_receipts")? {
        return Ok(());
    }
    let mut stmt = db.prepare(
        "SELECT min(desk) FROM reconciled_receipts WHERE submission_key=?1 AND receipt_id=?2 HAVING count(*)=1",
    )?;
    for sub in adapter.submissions.values_mut() {
        if let Some(r) = sub.official_receipt.as_mut().filter(|r| r.desk.is_empty()) {
            r.desk = stmt
                .query_row(params![sub.key, r.receipt_id], |row| row.get(0))
                .optional()?
                .unwrap_or_default();
        }
    }
    Ok(())
}

pub(super) const SOURCES: [(&str, &str, &str); 2] = [
    ("reconciled_receipts", "receipt_id", "submission_key"),
    ("submissions_archive", "official_receipt_id", "key"),
];

// Offline replay has no desk and can read databases predating the desk column.
// Always bind the requested desk as parameter 3, including for that global lookup.
pub(super) fn desk_filter(desk: &str) -> &'static str {
    if desk.is_empty() {
        " AND ?3=''"
    } else {
        " AND desk IN ('',?3)"
    }
}

pub(super) fn save_owners(tx: &Transaction<'_>, adapter: &Adapter) -> Result<(), AdapterError> {
    let mut insert = tx.prepare(
        "INSERT INTO reconciled_receipts
            (desk, receipt_id, submission_key, project_id, delivery_id, merge_version, source_sha256)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(desk, receipt_id) DO NOTHING",
    )?;
    for sub in adapter.submissions.values() {
        let (SubmissionStatus::Reconciled, Some(receipt)) = (sub.status, &sub.official_receipt)
        else {
            continue;
        };
        if conflicts(tx, &receipt.desk, &receipt.receipt_id, &sub.key)? {
            return Err(AdapterError::ReceiptConflict(sub.key.clone()));
        }
        insert.execute(params![
            receipt.desk,
            receipt.receipt_id,
            sub.key,
            sub.project_id,
            sub.delivery_id,
            i64::try_from(sub.merge_version).unwrap_or(i64::MAX),
            sub.source_sha256,
        ])?;
    }
    Ok(())
}

pub(super) fn conflicts(
    db: &Connection,
    desk: &str,
    id: &str,
    key: &str,
) -> rusqlite::Result<bool> {
    let scope = desk_filter(desk);
    for (table, receipt, owner) in SOURCES {
        if !table_exists(db, table)? {
            continue;
        }
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM {table}
            WHERE {receipt}=?1 AND {owner}!=?2{scope})"
        );
        let mut stmt = db.prepare_cached(&sql)?;
        let args = [id, key, desk];
        if stmt.query_row(args, |r| r.get::<_, bool>(0))? {
            return Ok(true);
        }
    }
    Ok(false)
}
