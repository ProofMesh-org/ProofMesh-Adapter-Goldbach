use super::{CutoverStore, StoreError};
use rusqlite::{params, OptionalExtension, TransactionBehavior};

impl CutoverStore {
    /// Return the stable stream position assigned to `event_id`, if already ingested.
    /// Also checks `Adapter`'s `receipts` table as self-healing defense if a legacy DB
    /// ever crashed between `checkpoint` and `ingested_events`.
    pub fn event_position(&self, event_id: &str) -> Result<Option<u64>, StoreError> {
        let db = self.connect()?;
        let pos: Option<i64> = db
            .query_row(
                "SELECT position FROM ingested_events WHERE event_id=?1",
                [event_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(p) = pos.and_then(|v| u64::try_from(v).ok()) {
            return Ok(Some(p));
        }
        let has_receipts: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='receipts')",
            [],
            |r| r.get(0),
        )?;
        if has_receipts {
            let receipt_pos: Option<String> = db
                .query_row(
                    "SELECT position FROM receipts WHERE event_id=?1",
                    [event_id],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(p) = receipt_pos.and_then(|s| s.parse::<u64>().ok()) {
                return Ok(Some(p));
            }
        }
        Ok(None)
    }

    /// Highest allocated event position across `ingested_events` and `receipts` (0 if empty).
    pub fn max_event_position(&self) -> Result<u64, StoreError> {
        let db = self.connect()?;
        let max_ingested: Option<i64> =
            db.query_row("SELECT MAX(position) FROM ingested_events", [], |r| {
                r.get(0)
            })?;
        let mut max_pos = max_ingested
            .and_then(|p| u64::try_from(p).ok())
            .unwrap_or(0);
        let has_receipts: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='receipts')",
            [],
            |r| r.get(0),
        )?;
        if has_receipts {
            let max_receipt: Option<i64> = db.query_row(
                "SELECT MAX(CAST(position AS INTEGER)) FROM receipts",
                [],
                |r| r.get(0),
            )?;
            if let Some(p) = max_receipt.and_then(|v| u64::try_from(v).ok()) {
                max_pos = max_pos.max(p);
            }
        }
        Ok(max_pos)
    }

    /// Persist stable `(event_id, position)` pairs inside an existing SQLite transaction
    /// (used with `Adapter::persist_with` for single-transaction atomicity).
    pub(crate) fn record_event_positions_in_tx(
        tx: &rusqlite::Transaction<'_>,
        entries: &[(String, u64)],
    ) -> Result<(), rusqlite::Error> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut stmt =
            tx.prepare("INSERT OR IGNORE INTO ingested_events(event_id, position) VALUES(?1, ?2)")?;
        for (event_id, position) in entries {
            let pos = i64::try_from(*position).unwrap_or(i64::MAX);
            stmt.execute(params![event_id, pos])?;
        }
        Ok(())
    }

    /// Persist the stable `(event_id, position)` assignment after `Adapter::persist`.
    pub fn record_event_position(&self, event_id: &str, position: u64) -> Result<(), StoreError> {
        let pos = i64::try_from(position)
            .map_err(|_| StoreError::Query("event position exceeds i64".into()))?;
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT OR IGNORE INTO ingested_events(event_id, position) VALUES(?1, ?2)",
            params![event_id, pos],
        )?;
        tx.commit()?;
        Ok(())
    }
}
