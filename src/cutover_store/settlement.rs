//! A database has one settlement destination, including while the sink is disabled.
use super::{CutoverStore, ScoreLedgerEvent, StoreError};
use crate::config::RuntimeConfig;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

pub(super) fn ledger_event(r: &rusqlite::Row<'_>) -> rusqlite::Result<ScoreLedgerEvent> {
    Ok(ScoreLedgerEvent {
        event_id: r.get(0)?,
        source: r.get(1)?,
        member_id: r.get(2)?,
        subject: r.get(3)?,
        points: r.get(4)?,
        reversal_of: r.get(5)?,
        idempotency_key: r.get(6)?,
        created_at: r.get(7)?,
        host_pushed_at: r.get(8)?,
    })
}

fn matches_target(db: &Connection, config: &RuntimeConfig) -> Result<bool, StoreError> {
    let stored: Option<(String, String)> = db
        .query_row(
            "SELECT origin, project_id FROM settlement_target WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((origin, project)) = stored else {
        return Ok(false);
    };
    if origin != config.host_origin() || project != config.project_id {
        return Err(StoreError::Conflict(format!(
            "settlement database belongs to {origin} project {project:?}. Restore PROOFMESH_BASE_URL and PROOFMESH_PROJECT_ID or use a separate database"
        )));
    }
    Ok(true)
}

impl CutoverStore {
    /// A matching desk and task alone cannot distinguish successive submissions.
    /// Require the pre-existing owner and the original staged task on replay.
    pub(crate) fn owns_staged_pass(
        tx: &rusqlite::Transaction<'_>,
        desk: &str,
        receipt: &str,
        target: &crate::http_client::DispatchTarget,
    ) -> rusqlite::Result<bool> {
        tx.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM staged_passes s JOIN reconciled_receipts r
                  ON s.desk=r.desk AND s.receipt_key=r.receipt_id
                WHERE s.desk=?1 AND s.receipt_key=?2 AND s.task_id=?3
                  AND r.submission_key=?4 AND r.delivery_id=?5
                  AND r.merge_version=?6 AND r.source_sha256=?7
            )",
            params![
                desk,
                receipt,
                target.task_id,
                target.submission_key,
                target.delivery_id,
                target.merge_version,
                target.source_sha256
            ],
            |row| row.get(0),
        )
    }

    pub(crate) fn bind_settlement_target(
        &self,
        config: &RuntimeConfig,
        legacy: bool,
    ) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS settlement_target (
            id INTEGER PRIMARY KEY CHECK(id=1), origin TEXT NOT NULL, project_id TEXT NOT NULL
        );",
        )?;
        let bound = matches_target(&tx, config)?;
        if !bound {
            let history: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM score_ledger_events) OR EXISTS(SELECT 1 FROM staged_passes)",
                [], |r| r.get(0),
            )?;
            if history && !legacy {
                return Err(StoreError::Conflict(
                    "unscoped settlement history. Verify its original Host and project, then run settle --bind-legacy <origin> <project>".into(),
                ));
            }
            tx.execute(
                "INSERT INTO settlement_target VALUES(1,?1,?2)",
                params![config.host_origin(), config.project_id],
            )?;
        }
        // Explicit binding can also repair a previously bound legacy store.
        let backfill = (!bound || legacy).then_some(config.project_id.as_str());
        crate::adapter::migrate_receipts(&tx, backfill)
            .map_err(|err| StoreError::Decode(format!("receipt migration failed: {err}")))?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn verify_settlement_target(
        &self,
        config: &RuntimeConfig,
    ) -> Result<(), StoreError> {
        if !matches_target(&self.connect()?, config)? {
            return Err(StoreError::Conflict("missing settlement target".into()));
        }
        Ok(())
    }
}
