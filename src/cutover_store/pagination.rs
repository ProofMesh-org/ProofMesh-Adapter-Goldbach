//! Bounded settlement reads. No SQLite statement or read transaction spans HTTP.
use super::{
    settlement, table_exists, CutoverStore, ScoreLedgerEvent, StagedProblemPass, StoreError,
};
use crate::goldbach_report::settlement::split_correction_key;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const PAGE_SIZE: usize = 64;
// Older staged documents may omit the transport flags.
const PENDING: &str = "json_type(data_json, '$.confirmed') IS NOT 'true'
    AND json_type(data_json, '$.reported') IS NOT 'true'
    AND json_type(data_json, '$.report_stuck') IS NOT 'true'";

pub(super) fn create_indexes(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS idx_staged_pending
            ON staged_passes(updated_at, desk, receipt_key) WHERE {PENDING};
         CREATE INDEX IF NOT EXISTS idx_staged_stuck
            ON staged_passes(task_id) WHERE json_type(data_json, '$.report_stuck') = 'true';
         CREATE INDEX IF NOT EXISTS idx_staged_unconfirmed
            ON staged_passes(receipt_key, desk) WHERE json_type(data_json, '$.confirmed') IS NOT 'true';
         CREATE INDEX IF NOT EXISTS idx_ledger_unpushed
            ON score_ledger_events(host_pushed_at) WHERE host_pushed_at IS NULL;"
    ))
}

pub(crate) struct PendingPasses {
    db: Connection,
    after: (f64, String, String),
    page: VecDeque<(StagedProblemPass, bool)>,
}

pub(crate) struct PendingEvents {
    db: Connection,
    after: i64,
    page: VecDeque<ScoreLedgerEvent>,
}

#[derive(Default)]
pub(crate) struct SettlementStatus {
    pub staged: usize,
    pub approvals: Vec<Value>,
    pub unreportable: usize,
    pub events: usize,
    pub unpushed: usize,
}

impl CutoverStore {
    pub(crate) fn pending_passes(
        &self,
        rechecks: &[(&str, &str)],
        now: f64,
    ) -> Result<PendingPasses, StoreError> {
        // Freezing, retries and metadata repair all change updated_at. Snapshot
        // only the ordered keys under the dispatch lock so none can move ahead
        // of the cursor. The connection-local queue can spill to disk.
        let mut db = self.connect()?;
        db.execute_batch("PRAGMA temp_store=FILE")?;
        let tx = db.transaction()?;
        tx.execute_batch(
            "CREATE TEMP TABLE pass_queue (
                updated_at REAL, desk TEXT, receipt_key TEXT, recheck INTEGER,
                PRIMARY KEY(updated_at, desk, receipt_key)
             ) WITHOUT ROWID;",
        )?;
        // Skip cooled keys before paging their bodies. Explicit rechecks below
        // bypass only this per-batch delay, never the site-wide Retry-After.
        tx.execute(
            &format!(
                "INSERT INTO pass_queue
                 SELECT updated_at, desk, receipt_key, 0
                 FROM staged_passes INDEXED BY idx_staged_pending WHERE {PENDING}
                 AND NOT EXISTS (SELECT 1 FROM distribution_polls p
                     WHERE p.desk=staged_passes.desk AND p.receipt_key=staged_passes.receipt_key
                     AND p.next_poll_at > ?1)"
            ),
            [now],
        )?;
        {
            // Exact primary-key lookups also coalesce duplicates and overlap.
            let mut insert = tx.prepare(
                "INSERT OR REPLACE INTO pass_queue
                 SELECT updated_at, desk, receipt_key, 1 FROM staged_passes
                 WHERE desk=?1 AND receipt_key=?2",
            )?;
            for &(desk, receipt) in rechecks {
                insert.execute([desk, receipt])?;
            }
        }
        tx.commit()?;
        Ok(PendingPasses {
            db,
            after: (f64::NEG_INFINITY, String::new(), String::new()),
            page: VecDeque::new(),
        })
    }

    pub(crate) fn pending_events(&self) -> Result<PendingEvents, StoreError> {
        Ok(PendingEvents {
            db: self.connect()?,
            after: 0,
            page: VecDeque::new(),
        })
    }

    pub(crate) fn stuck_pass_counts(
        &self,
        works: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, i64>, StoreError> {
        let db = self.connect()?;
        let mut stmt = db.prepare(
            "SELECT task_id, COUNT(*) FROM staged_passes
             WHERE json_type(data_json, '$.report_stuck') = 'true' GROUP BY task_id",
        )?;
        let mut counts = BTreeMap::new();
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let task: String = row.get(0)?;
            if works.contains(&task) {
                counts.insert(task, row.get(1)?);
            }
        }
        Ok(counts)
    }

    pub(crate) fn settlement_status(&self) -> Result<SettlementStatus, StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction()?;
        let mut status = SettlementStatus::default();
        if table_exists(&tx, "score_ledger_events")? {
            (status.events, status.unpushed) = tx.query_row(
                "SELECT (SELECT COUNT(*) FROM score_ledger_events),
                        (SELECT COUNT(*) FROM score_ledger_events WHERE host_pushed_at IS NULL)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
        }
        if table_exists(&tx, "staged_passes")? {
            status.staged = tx.query_row("SELECT COUNT(*) FROM staged_passes", [], |r| r.get(0))?;
            // Keep the domain predicates in Rust. Stream one pending document at
            // a time and retain only the approval details required by status.
            let mut stmt = tx.prepare(&format!(
                "SELECT data_json FROM staged_passes WHERE {PENDING}
                 ORDER BY updated_at, desk, receipt_key"
            ))?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let pass: StagedProblemPass = serde_json::from_str(&row.get::<_, String>(0)?)?;
                if pass.needs_roster_approval() {
                    status.approvals.push(json!({
                        "desk": pass.desk, "receipt_key": pass.receipt_key, "captured_at": pass.captured_at
                    }));
                }
                if !pass.reportable() {
                    status.unreportable += 1;
                }
            }
        }
        tx.commit()?;
        Ok(status)
    }
}

impl PendingPasses {
    pub(crate) fn next_pass(&mut self) -> Result<Option<(StagedProblemPass, bool)>, StoreError> {
        if self.page.is_empty() {
            // Drive the join from the queue's ordered primary key, fetching
            // only this page of bodies from the live table.
            let mut stmt = self.db.prepare_cached(
                "SELECT q.updated_at, q.desk, q.receipt_key, q.recheck, s.data_json, s.version
                 FROM pass_queue q CROSS JOIN staged_passes s USING(desk, receipt_key)
                 WHERE (q.updated_at, q.desk, q.receipt_key) > (?1, ?2, ?3)
                 ORDER BY q.updated_at, q.desk, q.receipt_key LIMIT ?4",
            )?;
            let mut rows =
                stmt.query(params![self.after.0, self.after.1, self.after.2, PAGE_SIZE])?;
            while let Some(row) = rows.next()? {
                self.after = (row.get(0)?, row.get(1)?, row.get(2)?);
                let mut pass: StagedProblemPass = serde_json::from_str(&row.get::<_, String>(4)?)?;
                pass.row_version = row.get(5)?;
                let recheck: bool = row.get(3)?;
                if recheck
                    && (pass.desk.as_ref() != Some(&self.after.1)
                        || pass.receipt_key != self.after.2)
                {
                    return Err(StoreError::Conflict(
                        "recheck key does not match staged pass".into(),
                    ));
                }
                self.page.push_back((pass, recheck));
            }
        }
        Ok(self.page.pop_front())
    }
}

impl PendingEvents {
    fn earlier_credits_reversed(
        &self,
        base: &str,
        member: &str,
        generation: u32,
    ) -> rusqlite::Result<bool> {
        // Another member's base key can occupy a generation (e.g. alice:g2).
        // Bound the index scan to the base through the :g prefix, then match
        // exact keys and numeric generations, including gaps and double digits.
        let mut stmt = self.db.prepare_cached(
            "SELECT p.idempotency_key, p.host_pushed_at IS NOT NULL AND r.host_pushed_at IS NOT NULL
             FROM score_ledger_events p INDEXED BY idx_score_ledger_key
             LEFT JOIN score_ledger_events r ON r.reversal_of = p.event_id AND r.source = 'reversal'
             WHERE p.idempotency_key >= ?1 AND p.idempotency_key < ?1 || ':h'
               AND p.member_id = ?2 AND p.source = 'problem_pass'",
        )?;
        let mut rows = stmt.query(params![base, member])?;
        let mut found_base = false;
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            if key == base {
                found_base = true;
            } else if !split_correction_key(&key, member)
                .is_some_and(|(chain, n)| chain == base && n < generation)
            {
                continue;
            }
            if !row.get::<_, bool>(1)? {
                return Ok(false);
            }
        }
        Ok(found_base)
    }

    pub(crate) fn next_event(&mut self) -> Result<Option<ScoreLedgerEvent>, StoreError> {
        loop {
            if self.page.is_empty() {
                // Append order, independent of timestamps and UUIDs. Advance
                // past rejected events too, so they retry only on the next tick.
                let mut stmt = self.db.prepare_cached(
                    "SELECT event_id, source, member_id, subject, points, reversal_of,
                            idempotency_key, created_at, host_pushed_at, rowid
                     FROM score_ledger_events WHERE host_pushed_at IS NULL AND rowid > ?1
                     ORDER BY rowid LIMIT ?2",
                )?;
                let mut rows = stmt.query(params![self.after, PAGE_SIZE])?;
                while let Some(row) = rows.next()? {
                    self.after = row.get(9)?;
                    self.page.push_back(settlement::ledger_event(row)?);
                }
            }
            let Some(event) = self.page.pop_front() else {
                return Ok(None);
            };
            if let Some(parent) = &event.reversal_of {
                // Read the durable ack at delivery time, including for parents
                // in this same page. No unbounded set of failed IDs is needed.
                let pushed: bool = self.db.query_row(
                    "SELECT host_pushed_at IS NOT NULL FROM score_ledger_events WHERE event_id=?1",
                    [parent],
                    |row| row.get(0),
                )?;
                if !pushed {
                    continue;
                }
            } else if let Some((base, generation)) =
                split_correction_key(&event.idempotency_key, &event.member_id)
            {
                if !self.earlier_credits_reversed(base, &event.member_id, generation)? {
                    continue;
                }
            }
            return Ok(Some(event));
        }
    }
}

#[cfg(test)]
mod tests;
