//! One SQLite transaction publishes the intent snapshot, cursor and event index.
//! Only events since the previous checkpoint live in the in-memory replay buffer.
use super::*;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;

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
fn reader(path: &Path) -> Result<Connection, AdapterError> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
    db.execute_batch("BEGIN")?;
    Ok(db)
}

pub(super) struct Ledger(Option<Connection>);
impl Ledger {
    pub(super) fn open(checkpoint: Option<&Checkpoint>) -> Result<Self, AdapterError> {
        let Some(saved) = checkpoint else {
            return Ok(Self(None));
        };
        let db = reader(&saved.path)?;
        let revision: i64 =
            db.query_row("SELECT revision FROM checkpoint WHERE id=1", [], |row| {
                row.get(0)
            })?;
        if revision != saved.revision {
            return Err(AdapterError::Fenced);
        }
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
}

impl Adapter {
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
        );",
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
        // The CLI can still serialize a standalone replay including its pending events.
        // Restore both buffers before propagating any serialization or I/O error.
        let pending = std::mem::take(&mut self.event_receipts);
        let positions = std::mem::take(&mut self.positions);
        let payload = serde_json::to_vec(&self);
        self.event_receipts = pending;
        self.positions = positions;
        let payload = payload.map_err(invalid)?;
        if payload.len() > MAX_CHECKPOINT_BYTES {
            return Err(invalid("checkpoint exceeds size limit"));
        }
        tx.execute(
            "INSERT INTO checkpoint(id,revision,data) VALUES(1,?1,?2)
            ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,data=excluded.data",
            params![revision, payload],
        )?;
        extra_writes(&tx)?;
        tx.commit()?;
        self.store = Some(Checkpoint { path, revision });
        self.event_receipts.clear();
        self.positions.clear();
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
