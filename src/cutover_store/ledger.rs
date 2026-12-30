use super::{settlement, table_exists, CutoverStore, ScoreLedgerEvent, StoreError};
use rusqlite::{params, TransactionBehavior};
use std::collections::BTreeMap;

impl CutoverStore {
    /// Full history for inspection. Status uses SQL counts.
    pub fn list_ledger_events(&self) -> Result<Vec<ScoreLedgerEvent>, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "score_ledger_events")? {
            return Ok(Vec::new());
        }
        let mut stmt = db.prepare(
            "SELECT event_id, source, member_id, subject, points, reversal_of,
                    idempotency_key, created_at, host_pushed_at
             FROM score_ledger_events ORDER BY created_at ASC, event_id ASC",
        )?;
        let rows = stmt.query_map([], settlement::ledger_event)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Full queue for inspection, in append order. Delivery uses pending_events.
    pub fn unpushed_ledger_events(&self) -> Result<Vec<ScoreLedgerEvent>, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "score_ledger_events")? {
            return Ok(Vec::new());
        }
        let mut stmt = db.prepare(
            "SELECT event_id, source, member_id, subject, points, reversal_of,
                    idempotency_key, created_at, host_pushed_at
             FROM score_ledger_events
             WHERE host_pushed_at IS NULL ORDER BY rowid",
        )?;
        let rows = stmt.query_map([], settlement::ledger_event)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn mark_ledger_event_pushed(&self, event_id: &str, now: f64) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE score_ledger_events SET host_pushed_at=?2
             WHERE event_id=?1 AND host_pushed_at IS NULL",
            params![event_id, now],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn member_balances(&self) -> Result<BTreeMap<String, f64>, StoreError> {
        let db = self.connect()?;
        let mut stmt = db
            .prepare("SELECT member_id, SUM(points) FROM score_ledger_events GROUP BY member_id")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?)))?;
        let mut out = BTreeMap::new();
        for row in rows {
            let (member, total) = row?;
            out.insert(member, total);
        }
        Ok(out)
    }
}
