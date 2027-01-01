//! SQLite-backed cutover state store sharing the adapter's local database.
//!
//! Uses `rusqlite` with `PRAGMA synchronous=FULL`, `busy_timeout(5s)`, and
//! `BEGIN IMMEDIATE` transactions (matching `src/adapter/store.rs`). No
//! `create_new` lock files exist, so `SIGKILL`/OOM never leaves a stale lock.
//! Zero connection to ProofMesh's main PostgreSQL database.

mod catalogue;
mod ledger;
mod pagination;
mod positions;
mod settlement;
mod snapshots;
mod staged_passes;

use crate::goldbach_gap::PublicGap;
use crate::goldbach_sync::Progress;
use crate::problem_pass::StagedProblemPass;
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::Duration;
use thiserror::Error;

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("invalid query or contract: {0}")]
    Query(String),
    #[error("decode error: {0}")]
    Decode(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScoreLedgerEvent {
    pub event_id: String,
    pub source: String,
    pub member_id: String,
    pub subject: String,
    pub points: f64,
    pub reversal_of: Option<String>,
    pub idempotency_key: String,
    pub created_at: f64,
    pub host_pushed_at: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncCheckpoint {
    pub source: String,
    pub version: i64,
    pub progress: Progress,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CachedGap {
    pub task_id: String,
    pub problem: String,
    pub revision: String,
    pub listed: bool,
    pub points: Option<i64>,
    pub readiness: Option<String>,
    pub gap: Option<PublicGap>,
    pub metadata: Value,
    pub updated_at: f64,
}

#[derive(Clone, Debug)]
pub struct CutoverStore {
    path: PathBuf,
    read_only: bool,
}

fn table_exists(db: &Connection, name: &str) -> Result<bool, rusqlite::Error> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )
}

fn column_exists(db: &Connection, table: &str, column: &str) -> Result<bool, rusqlite::Error> {
    if !table_exists(db, table)? {
        return Ok(false);
    }
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = db.prepare(&sql)?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    for row in rows {
        if row? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

impl CutoverStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| StoreError::Query(format!("create db dir failed: {e}")))?;
            }
        }
        let store = Self {
            path,
            read_only: false,
        };
        store.init_schema()?;
        Ok(store)
    }

    /// Open an existing SQLite database strictly read-only without creating
    /// directories, acquiring write locks, or executing DDL.
    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let store = Self {
            path: path.as_ref().to_path_buf(),
            read_only: true,
        };
        let _ = store.connect()?;
        Ok(store)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn connect(&self) -> Result<Connection, StoreError> {
        let db = if self.read_only {
            Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?
        } else {
            Connection::open(&self.path)?
        };
        db.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
        if self.read_only {
            db.execute_batch("PRAGMA query_only=ON;")?;
        } else {
            db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")?;
        }
        Ok(db)
    }

    /// Read only the dispatch identity for one work item on each Host recheck.
    pub(crate) fn dispatch_problem(
        &self,
        task_id: &str,
    ) -> Result<Option<(String, bool)>, StoreError> {
        use rusqlite::OptionalExtension;
        Ok(self
            .connect()?
            .query_row(
                "SELECT problem, listed FROM catalogue_cache WHERE task_id=?1",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    fn init_schema(&self) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS sync_checkpoints (
                source TEXT PRIMARY KEY,
                version INTEGER NOT NULL,
                progress_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS catalogue_cache (
                task_id TEXT PRIMARY KEY,
                problem TEXT NOT NULL,
                revision TEXT NOT NULL,
                listed INTEGER NOT NULL,
                points INTEGER,
                readiness TEXT,
                gap_json TEXT,
                metadata_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS imported_work (
                gap_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                work_id TEXT NOT NULL,
                imported_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS staged_passes (
                desk TEXT NOT NULL,
                receipt_key TEXT NOT NULL,
                task_id TEXT NOT NULL,
                data_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                version INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (desk, receipt_key)
            );
            CREATE TABLE IF NOT EXISTS distribution_polls (
                desk TEXT NOT NULL,
                receipt_key TEXT NOT NULL,
                polls INTEGER NOT NULL,
                next_poll_at REAL NOT NULL,
                PRIMARY KEY(desk, receipt_key),
                FOREIGN KEY(desk, receipt_key) REFERENCES staged_passes(desk, receipt_key)
                    ON DELETE CASCADE
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS score_ledger_events (
                event_id TEXT PRIMARY KEY,
                source TEXT NOT NULL CHECK(source IN ('problem_pass', 'reversal')),
                member_id TEXT NOT NULL,
                subject TEXT NOT NULL,
                points REAL NOT NULL,
                reversal_of TEXT UNIQUE REFERENCES score_ledger_events(event_id),
                idempotency_key TEXT NOT NULL UNIQUE,
                created_at REAL NOT NULL,
                host_pushed_at REAL
            );
            CREATE INDEX IF NOT EXISTS idx_score_ledger_key
                ON score_ledger_events(idempotency_key);
            CREATE INDEX IF NOT EXISTS idx_score_ledger_member
                ON score_ledger_events(member_id);
            CREATE TRIGGER IF NOT EXISTS trg_score_ledger_no_delete
                BEFORE DELETE ON score_ledger_events
            BEGIN
                SELECT RAISE(ABORT, 'score_ledger_events is append-only');
            END;
            CREATE TRIGGER IF NOT EXISTS trg_score_ledger_only_push_mark
                BEFORE UPDATE ON score_ledger_events
                WHEN OLD.event_id IS NOT NEW.event_id
                  OR OLD.source IS NOT NEW.source
                  OR OLD.member_id IS NOT NEW.member_id
                  OR OLD.subject IS NOT NEW.subject
                  OR OLD.points IS NOT NEW.points
                  OR OLD.reversal_of IS NOT NEW.reversal_of
                  OR OLD.idempotency_key IS NOT NEW.idempotency_key
                  OR OLD.created_at IS NOT NEW.created_at
                  OR OLD.host_pushed_at IS NOT NULL
            BEGIN
                SELECT RAISE(ABORT, 'score_ledger_events rows are immutable');
            END;
            CREATE TRIGGER IF NOT EXISTS trg_score_ledger_reversal_check
                BEFORE INSERT ON score_ledger_events
                WHEN NEW.source = 'reversal'
            BEGIN
                SELECT CASE
                    WHEN NEW.reversal_of IS NULL THEN
                        RAISE(ABORT, 'reversal must reference original event_id')
                    WHEN NOT EXISTS (
                        SELECT 1 FROM score_ledger_events o
                        WHERE o.event_id = NEW.reversal_of
                          AND o.source = 'problem_pass'
                          AND o.member_id = NEW.member_id
                          AND ABS(o.points + NEW.points) <= 1e-9
                    ) THEN
                        RAISE(ABORT, 'reversal must negate original problem_pass member and points')
                END;
            END;
            CREATE TABLE IF NOT EXISTS runtime_snapshots (
                name TEXT PRIMARY KEY,
                data_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cluster_roster (
                member_id TEXT PRIMARY KEY,
                uid INTEGER NOT NULL UNIQUE,
                login TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS ingested_events (
                event_id TEXT PRIMARY KEY,
                position INTEGER NOT NULL UNIQUE
            );",
        )?;
        pagination::create_indexes(&tx)?;
        if !column_exists(&tx, "staged_passes", "version")? {
            tx.execute_batch(
                "ALTER TABLE staged_passes ADD COLUMN version INTEGER NOT NULL DEFAULT 1;",
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}
