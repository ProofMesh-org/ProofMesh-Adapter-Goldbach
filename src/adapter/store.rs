//! One SQLite transaction publishes the intent snapshot, cursor and event index.
//! Only events since the previous checkpoint live in the in-memory replay buffer.
mod checkpoint;
mod receipts;

use super::*;
pub(crate) use receipts::migrate_receipts;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::path::{Path, PathBuf};
use std::time::Duration;

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub(super) struct Checkpoint {
    path: PathBuf,
    revision: i64,
}

impl From<rusqlite::Error> for AdapterError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Persistence(e.to_string())
    }
}

fn invalid(e: impl fmt::Display) -> AdapterError {
    AdapterError::Persistence(e.to_string())
}
fn table_exists(db: &Connection, name: &str) -> Result<bool, rusqlite::Error> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )
}

fn read_only(path: &Path) -> Result<Connection, AdapterError> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
    Ok(db)
}

fn reader(path: &Path) -> Result<Connection, AdapterError> {
    let db = read_only(path)?;
    db.execute_batch("BEGIN")?;
    Ok(db)
}

fn check_revision(db: &Connection, expected: i64) -> Result<(), AdapterError> {
    let revision: i64 = db.query_row("SELECT revision FROM checkpoint WHERE id=1", [], |row| {
        row.get(0)
    })?;
    if revision != expected {
        return Err(AdapterError::Fenced);
    }
    Ok(())
}

/// Reuse the connection, never a read transaction, across Host pages.
pub(crate) struct WorkReceiptReader(Option<(Connection, i64)>);

impl WorkReceiptReader {
    pub(crate) fn page(&mut self, ids: &WorkIds<&str>) -> Result<WorkIds<String>, AdapterError> {
        let mut received = WorkIds::default();
        let Some((db, revision)) = &mut self.0 else {
            return Ok(received);
        };
        if ids.tracks.is_empty() {
            // Even a page of OPEN work must notice a changed checkpoint after HTTP.
            check_revision(db, *revision)?;
            return Ok(received);
        }
        // Bind the two sets as JSON arrays to avoid a parameter limit on oversized pages.
        let tracks = serde_json::to_string(&ids.tracks).map_err(invalid)?;
        let deliveries = serde_json::to_string(&ids.deliveries).map_err(invalid)?;
        let tx = db.transaction()?;
        check_revision(&tx, *revision)?;
        for (table, filter) in [
            ("reconciled_receipts", ""),
            ("submissions_archive", "status='RECONCILED' AND"),
        ] {
            if !table_exists(&tx, table)? {
                continue;
            }
            // Only return requested keys. An old track may have many deliveries.
            for (column, keys, hits) in [
                ("project_id", &tracks, &mut received.tracks),
                ("delivery_id", &deliveries, &mut received.deliveries),
            ] {
                let mut stmt = tx.prepare_cached(&format!(
                    "SELECT DISTINCT {column} FROM {table} WHERE {filter}
                     {column} IN (SELECT value FROM json_each(?1))"
                ))?;
                let mut rows = stmt.query([keys])?;
                while let Some(row) = rows.next()? {
                    hits.insert(row.get(0)?);
                }
            }
        }
        tx.commit()?;
        Ok(received)
    }
}

pub(super) struct Ledger(Option<Connection>);
impl Ledger {
    pub(super) fn open(checkpoint: Option<&Checkpoint>) -> Result<Self, AdapterError> {
        let Some(saved) = checkpoint else {
            return Ok(Self(None));
        };
        let db = reader(&saved.path)?;
        check_revision(&db, saved.revision)?;
        Ok(Self(Some(db)))
    }
    pub(super) fn receipt(&self, id: &str) -> Result<Option<SeenEvent>, AdapterError> {
        let Some(db) = &self.0 else { return Ok(None) };
        let row: Option<Vec<u8>> = db
            .query_row("SELECT data FROM receipts WHERE event_id=?1", [id], |row| {
                row.get(0)
            })
            .optional()?;
        row.map(|bytes| serde_json::from_slice(&bytes).map_err(invalid))
            .transpose()
    }
    pub(super) fn contains(&self, position: u64) -> Result<bool, AdapterError> {
        let Some(db) = &self.0 else { return Ok(false) };
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM receipts WHERE position=?1)",
            [position.to_string()],
            |row| row.get(0),
        )?)
    }
    pub(super) fn submission_authorization_version(
        &self,
        key: &str,
    ) -> Result<Option<u64>, AdapterError> {
        let Some(db) = &self.0 else {
            return Ok(None);
        };
        if !table_exists(db, "submissions_archive")? {
            return Ok(None);
        }
        let sql = "SELECT data FROM submissions_archive WHERE key=?1";
        let row: Option<Vec<u8>> = db.query_row(sql, [key], |row| row.get(0)).optional()?;
        let Some(bytes) = row else {
            return Ok(None);
        };
        let sub: Submission = serde_json::from_slice(&bytes).map_err(invalid)?;
        Ok(Some(sub.authorization_version))
    }
    pub(super) fn receipt_conflicts(
        &self,
        desk: &str,
        id: &str,
        key: &str,
    ) -> Result<bool, AdapterError> {
        let Some(db) = &self.0 else { return Ok(false) };
        Ok(receipts::conflicts(db, desk, id, key)?)
    }
    pub(super) fn receipt_ids_for_project(
        &self,
        project_id: &str,
        exclude_key: &str,
        desk: &str,
    ) -> Result<BTreeSet<String>, AdapterError> {
        let mut ids = BTreeSet::new();
        let Some(db) = &self.0 else { return Ok(ids) };
        let scope = receipts::desk_filter(desk);
        for (table, receipt, owner) in receipts::SOURCES {
            if !table_exists(db, table)? {
                continue;
            }
            let mut stmt = db.prepare(&format!(
                "SELECT {receipt} FROM {table} WHERE project_id=?1 AND {owner}!=?2 AND {receipt} IS NOT NULL{scope}"
            ))?;
            let args = [project_id, exclude_key, desk];
            let rows = stmt.query_map(args, |row| row.get::<_, String>(0))?;
            for row in rows {
                ids.insert(row?);
            }
        }
        Ok(ids)
    }
    pub(super) fn archived_submission_count(&self) -> Result<usize, AdapterError> {
        let Some(db) = &self.0 else {
            return Ok(0);
        };
        if !table_exists(db, "submissions_archive")? {
            return Ok(0);
        }
        let sql = "SELECT COUNT(*) FROM submissions_archive";
        let count: i64 = db.query_row(sql, [], |row| row.get(0))?;
        Ok(usize::try_from(count).unwrap_or(0))
    }
}

impl Adapter {
    pub(crate) fn work_receipt_reader(&self) -> Result<WorkReceiptReader, AdapterError> {
        Ok(WorkReceiptReader(match &self.store {
            Some(saved) => Some((read_only(&saved.path)?, saved.revision)),
            None => None,
        }))
    }

    pub(crate) fn checkpoint_revision(&self) -> i64 {
        self.store.as_ref().map_or(0, |saved| saved.revision)
    }
}
