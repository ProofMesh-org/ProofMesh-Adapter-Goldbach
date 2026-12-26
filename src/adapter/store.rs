//! One SQLite transaction publishes the intent snapshot, cursor and event index.
//! Only events since the previous checkpoint live in the in-memory replay buffer.
use super::*;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;
const SOFT_CHECKPOINT_BYTES: usize = 16 * 1024 * 1024;
const MAX_ACTIVE_TERMINAL_SUBMISSIONS: usize = 500;

#[derive(Deserialize)]
struct PersistedHeader {
    writer: Writer,
}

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

fn unconfirmed_staged_receipts(
    tx: &rusqlite::Transaction<'_>,
) -> Result<BTreeSet<String>, AdapterError> {
    let mut out = BTreeSet::new();
    if !table_exists(tx, "staged_passes")? {
        return Ok(out);
    }
    let mut stmt = tx.prepare("SELECT receipt_key, data_json FROM staged_passes")?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    for row in rows {
        let (receipt_key, data_json) = row?;
        let confirmed = serde_json::from_str::<serde_json::Value>(&data_json)
            .ok()
            .and_then(|v| v.get("confirmed").and_then(serde_json::Value::as_bool))
            .unwrap_or(false);
        if !confirmed {
            out.insert(receipt_key);
        }
    }
    Ok(out)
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
    pub(super) fn receipt_id_owner(
        &self,
        receipt_id: &str,
    ) -> Result<Option<String>, AdapterError> {
        let Some(db) = &self.0 else {
            return Ok(None);
        };
        if table_exists(db, "reconciled_receipts")? {
            let owner: Option<String> = db
                .query_row(
                    "SELECT submission_key FROM reconciled_receipts WHERE receipt_id=?1",
                    [receipt_id],
                    |row| row.get(0),
                )
                .optional()?;
            if owner.is_some() {
                return Ok(owner);
            }
        }
        if table_exists(db, "submissions_archive")? {
            let owner: Option<String> = db
                .query_row(
                    "SELECT key FROM submissions_archive WHERE official_receipt_id=?1",
                    [receipt_id],
                    |row| row.get(0),
                )
                .optional()?;
            return Ok(owner);
        }
        Ok(None)
    }
    pub(super) fn receipt_ids_for_project(
        &self,
        project_id: &str,
        exclude_key: &str,
    ) -> Result<BTreeSet<String>, AdapterError> {
        let mut ids = BTreeSet::new();
        let Some(db) = &self.0 else {
            return Ok(ids);
        };
        if table_exists(db, "reconciled_receipts")? {
            let mut stmt = db.prepare(
                "SELECT receipt_id FROM reconciled_receipts
                 WHERE project_id=?1 AND submission_key!=?2",
            )?;
            let rows = stmt.query_map(params![project_id, exclude_key], |row| {
                row.get::<_, String>(0)
            })?;
            for row in rows {
                ids.insert(row?);
            }
        }
        if table_exists(db, "submissions_archive")? {
            let mut stmt = db.prepare(
                "SELECT official_receipt_id FROM submissions_archive
                 WHERE project_id=?1 AND key!=?2 AND official_receipt_id IS NOT NULL",
            )?;
            let rows = stmt.query_map(params![project_id, exclude_key], |row| {
                row.get::<_, String>(0)
            })?;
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
    /// Import legacy JSON with load(), then save to a new SQLite path.
    /// A live checkpoint must stay with its own receipt ledger.
    pub fn persist(&mut self, actor: &Writer, path: &Path) -> Result<(), AdapterError> {
        self.persist_with(actor, path, |_| Ok(()))
    }

    /// Persist checkpoint + receipts and execute `extra_writes` inside the
    /// exact same `BEGIN IMMEDIATE` SQLite transaction so cutover tables
    /// (`ingested_events`, `staged_passes`) cannot diverge on crash.
    pub(crate) fn persist_with<F>(
        &mut self,
        actor: &Writer,
        path: &Path,
        extra_writes: F,
    ) -> Result<(), AdapterError>
    where
        F: FnOnce(&rusqlite::Transaction<'_>) -> Result<(), rusqlite::Error>,
    {
        self.ensure_writer(actor)?;
        let expected = if let Some(saved) = &self.store {
            if std::fs::canonicalize(path).map_err(invalid)? != saved.path {
                return Err(AdapterError::Fenced);
            }
            saved.revision
        } else {
            0
        };
        let mut db = Connection::open(path)?;
        let path = std::fs::canonicalize(path).map_err(invalid)?;
        db.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
        db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS checkpoint (
            id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL, data BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS receipts (
            event_id TEXT PRIMARY KEY, position TEXT NOT NULL UNIQUE, data BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS submissions_archive (
            key TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            delivery_id TEXT NOT NULL,
            merge_version INTEGER NOT NULL,
            status TEXT NOT NULL,
            official_receipt_id TEXT,
            source_sha256 TEXT NOT NULL,
            data BLOB NOT NULL,
            archived_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_submissions_archive_delivery
            ON submissions_archive(delivery_id, status);
        CREATE INDEX IF NOT EXISTS idx_submissions_archive_project
            ON submissions_archive(project_id);
        CREATE TABLE IF NOT EXISTS reconciled_receipts (
            receipt_id TEXT PRIMARY KEY,
            submission_key TEXT NOT NULL,
            project_id TEXT NOT NULL,
            delivery_id TEXT NOT NULL,
            merge_version INTEGER NOT NULL,
            source_sha256 TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_reconciled_receipts_project
            ON reconciled_receipts(project_id);
        CREATE INDEX IF NOT EXISTS idx_reconciled_receipts_delivery
            ON reconciled_receipts(delivery_id);",
        )?;
        let current: Option<(i64, Vec<u8>)> = tx
            .query_row(
                "SELECT revision, data FROM checkpoint WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if current.as_ref().map(|(rev, _)| *rev) != self.store.as_ref().map(|s| s.revision) {
            return Err(AdapterError::Fenced);
        }
        if let Some((_, on_disk_data)) = current {
            let header: PersistedHeader = serde_json::from_slice(&on_disk_data).map_err(invalid)?;
            if header.writer.epoch > self.writer.epoch {
                return Err(AdapterError::Fenced);
            }
        }
        let revision = expected
            .checked_add(1)
            .ok_or_else(|| invalid("checkpoint revision exhausted"))?;
        {
            let mut insert =
                tx.prepare("INSERT INTO receipts(event_id,position,data) VALUES(?1,?2,?3)")?;
            for (id, event) in &self.event_receipts {
                insert.execute(params![
                    id,
                    event.receipt.position.to_string(),
                    serde_json::to_vec(event).map_err(invalid)?
                ])?;
            }
        }
        for sub in self.submissions.values() {
            if sub.status == SubmissionStatus::Reconciled {
                if let Some(receipt) = &sub.official_receipt {
                    let existing_owner: Option<String> = tx
                        .query_row(
                            "SELECT submission_key FROM reconciled_receipts WHERE receipt_id=?1",
                            [&receipt.receipt_id],
                            |row| row.get(0),
                        )
                        .optional()?;
                    if let Some(owner) = existing_owner {
                        if owner != sub.key {
                            return Err(AdapterError::ReceiptConflict(sub.key.clone()));
                        }
                    } else {
                        tx.execute(
                            "INSERT INTO reconciled_receipts
                                (receipt_id, submission_key, project_id, delivery_id, merge_version, source_sha256)
                             VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
                            params![
                                receipt.receipt_id,
                                sub.key,
                                sub.project_id,
                                sub.delivery_id,
                                i64::try_from(sub.merge_version).unwrap_or(i64::MAX),
                                sub.source_sha256,
                            ],
                        )?;
                    }
                }
            }
        }
        extra_writes(&tx)?;
        let unconfirmed_receipts = unconfirmed_staged_receipts(&tx)?;

        // The CLI can still serialize a standalone replay including its pending events.
        // Restore pending buffers and any staged archival removals if anything fails
        // before commit.
        let pending = std::mem::take(&mut self.event_receipts);
        let positions = std::mem::take(&mut self.positions);
        let mut staged_archive: Vec<(String, Submission)> = Vec::new();
        let write_result = (|| -> Result<(), AdapterError> {
            let mut eligible: Vec<(u64, String)> = self
                .submissions
                .values()
                .filter(|s| {
                    s.status.terminal()
                        && s.dispatch_guard_id.is_none()
                        && s.official_receipt
                            .as_ref()
                            .is_none_or(|r| !unconfirmed_receipts.contains(&r.receipt_id))
                })
                .map(|s| (s.updated_at_ms, s.key.clone()))
                .collect();
            eligible.sort_unstable();
            let terminal_count = self
                .submissions
                .values()
                .filter(|s| s.status.terminal())
                .count();
            let initial_archive = terminal_count
                .saturating_sub(MAX_ACTIVE_TERMINAL_SUBMISSIONS)
                .min(eligible.len());
            let mut next_idx = 0usize;
            while next_idx < initial_archive {
                let key = &eligible[next_idx].1;
                if let Some(sub) = self.submissions.remove(key) {
                    staged_archive.push((key.clone(), sub));
                }
                next_idx += 1;
            }
            let mut payload = serde_json::to_vec(&*self).map_err(invalid)?;
            while payload.len() > SOFT_CHECKPOINT_BYTES && next_idx < eligible.len() {
                let remaining = eligible.len() - next_idx;
                let batch = (remaining / 4).clamp(1, 64);
                let target_idx = (next_idx + batch).min(eligible.len());
                while next_idx < target_idx {
                    let key = &eligible[next_idx].1;
                    if let Some(sub) = self.submissions.remove(key) {
                        staged_archive.push((key.clone(), sub));
                    }
                    next_idx += 1;
                }
                payload = serde_json::to_vec(&*self).map_err(invalid)?;
            }
            if payload.len() > MAX_CHECKPOINT_BYTES {
                return Err(invalid("checkpoint exceeds size limit"));
            }
            if !staged_archive.is_empty() {
                let mut archive_stmt = tx.prepare(
                    "INSERT OR REPLACE INTO submissions_archive
                        (key, project_id, delivery_id, merge_version, status,
                         official_receipt_id, source_sha256, data, archived_at_ms)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                )?;
                let archived_at = i64::try_from(self.updated_at_ms).unwrap_or(i64::MAX);
                for (_, sub) in &staged_archive {
                    let status_str = serde_json::to_value(sub.status)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_else(|| format!("{:?}", sub.status));
                    let sub_bytes = serde_json::to_vec(sub).map_err(invalid)?;
                    archive_stmt.execute(params![
                        sub.key,
                        sub.project_id,
                        sub.delivery_id,
                        i64::try_from(sub.merge_version).unwrap_or(i64::MAX),
                        status_str,
                        sub.official_receipt.as_ref().map(|r| r.receipt_id.as_str()),
                        sub.source_sha256,
                        sub_bytes,
                        archived_at,
                    ])?;
                }
            }
            tx.execute(
                "INSERT INTO checkpoint(id,revision,data) VALUES(1,?1,?2)
                ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,data=excluded.data",
                params![revision, payload],
            )?;
            tx.commit()?;
            Ok(())
        })();
        if let Err(err) = write_result {
            self.event_receipts = pending;
            self.positions = positions;
            for (k, sub) in staged_archive {
                self.submissions.insert(k, sub);
            }
            return Err(err);
        }
        self.store = Some(Checkpoint { path, revision });
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self, AdapterError> {
        let mut file = std::fs::File::open(path).map_err(invalid)?;
        let mut header = [0; 16];
        file.read_exact(&mut header).map_err(invalid)?;
        let state: Self = if &header == b"SQLite format 3\0" {
            let db = reader(path)?;
            let (revision, data): (i64, Vec<u8>) = db.query_row(
                "SELECT revision,data FROM checkpoint WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if revision < 1 {
                return Err(invalid("invalid checkpoint revision"));
            }
            if data.len() > MAX_CHECKPOINT_BYTES {
                return Err(invalid("checkpoint exceeds size limit"));
            }
            let mut state: Self = serde_json::from_slice(&data).map_err(invalid)?;
            state.store = Some(Checkpoint {
                path: std::fs::canonicalize(path).map_err(invalid)?,
                revision,
            });
            state
        } else {
            if file.metadata().map_err(invalid)?.len() > 16 * 1024 * 1024 {
                return Err(invalid("legacy state exceeds size limit"));
            }
            let mut legacy: Self =
                serde_json::from_slice(&std::fs::read(path).map_err(invalid)?).map_err(invalid)?;
            // Older early returns advanced the submission clock but not the global clock.
            for sub in legacy.submissions.values() {
                legacy.updated_at_ms = legacy.updated_at_ms.max(sub.updated_at_ms);
            }
            legacy
        };
        state.check_settings()?;
        if state.schema_version != STATE_SCHEMA
            || state.submissions.iter().any(|(key, s)| {
                key != &s.key
                    || s.created_at_ms > s.updated_at_ms
                    || s.updated_at_ms > state.updated_at_ms
            })
            || state.projects.iter().any(|(project_id, grant)| {
                project_id != &grant.project_id
                    || !valid_id(&grant.project_id)
                    || grant.authorization_version == 0
            })
        {
            return Err(invalid("invalid snapshot schema or invariant"));
        }
        Ok(state)
    }
}
