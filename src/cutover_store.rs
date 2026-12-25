//! SQLite-backed cutover state store sharing the adapter's local database.
//!
//! Uses `rusqlite` with `PRAGMA synchronous=FULL`, `busy_timeout(5s)`, and
//! `BEGIN IMMEDIATE` transactions (matching `src/adapter/store.rs`). No
//! `create_new` lock files exist, so `SIGKILL`/OOM never leaves a stale lock.
//! Zero connection to ProofMesh's main PostgreSQL database.

use crate::goldbach_gap::PublicGap;
use crate::goldbach_report::Roster;
use crate::goldbach_sync::{Progress, Source};
use crate::problem_pass::StagedProblemPass;
use crate::reflux_congestion::CongestionSnapshot;
use crate::task_breaker::BreakerSnapshot;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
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
        if !column_exists(&tx, "staged_passes", "version")? {
            tx.execute_batch(
                "ALTER TABLE staged_passes ADD COLUMN version INTEGER NOT NULL DEFAULT 1;",
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_sync_checkpoint(&self, source: Source) -> Result<SyncCheckpoint, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "sync_checkpoints")? {
            let progress = Progress::read(&Value::Null)
                .ok_or_else(|| StoreError::Decode("default progress failed".into()))?;
            return Ok(SyncCheckpoint {
                source: source.key().to_string(),
                version: 0,
                progress,
            });
        }
        let row: Option<(i64, String)> = db
            .query_row(
                "SELECT version, progress_json FROM sync_checkpoints WHERE source=?1",
                [source.key()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((version, raw)) = row else {
            let progress = Progress::read(&Value::Null)
                .ok_or_else(|| StoreError::Decode("default progress failed".into()))?;
            return Ok(SyncCheckpoint {
                source: source.key().to_string(),
                version: 0,
                progress,
            });
        };
        let value: Value = serde_json::from_str(&raw)?;
        let progress = Progress::read(&value)
            .ok_or_else(|| StoreError::Decode("unsupported sync checkpoint schema".into()))?;
        Ok(SyncCheckpoint {
            source: source.key().to_string(),
            version,
            progress,
        })
    }

    pub fn save_sync_checkpoint_cas(
        &self,
        source: Source,
        expected_version: i64,
        progress: &Progress,
    ) -> Result<i64, StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let raw = serde_json::to_string(progress)?;
        let next_version = expected_version
            .checked_add(1)
            .ok_or_else(|| StoreError::Conflict("sync checkpoint version overflow".into()))?;
        let changed = if expected_version == 0 {
            tx.execute(
                "INSERT OR IGNORE INTO sync_checkpoints(source, version, progress_json)
                 VALUES(?1, 1, ?2)",
                params![source.key(), raw],
            )?
        } else {
            tx.execute(
                "UPDATE sync_checkpoints SET version=?3, progress_json=?2
                 WHERE source=?1 AND version=?4",
                params![source.key(), raw, next_version, expected_version],
            )?
        };
        if changed != 1 {
            return Err(StoreError::Conflict("sync checkpoint changed".into()));
        }
        tx.commit()?;
        Ok(next_version)
    }

    pub fn upsert_catalogue_items(&self, items: &[CachedGap]) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO catalogue_cache
                    (task_id, problem, revision, listed, points, readiness, gap_json, metadata_json, updated_at)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(task_id) DO UPDATE SET
                    problem=excluded.problem,
                    revision=excluded.revision,
                    listed=excluded.listed,
                    points=excluded.points,
                    readiness=excluded.readiness,
                    gap_json=COALESCE(excluded.gap_json, catalogue_cache.gap_json),
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at",
            )?;
            for item in items {
                let gap_json = item.gap.as_ref().map(serde_json::to_string).transpose()?;
                let meta_json = serde_json::to_string(&item.metadata)?;
                stmt.execute(params![
                    item.task_id,
                    item.problem,
                    item.revision,
                    i64::from(item.listed),
                    item.points,
                    item.readiness,
                    gap_json,
                    meta_json,
                    item.updated_at
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_catalogue_cache(&self) -> Result<BTreeMap<String, CachedGap>, StoreError> {
        let db = self.connect()?;
        let mut stmt = db.prepare(
            "SELECT task_id, problem, revision, listed, points, readiness, gap_json, metadata_json, updated_at
             FROM catalogue_cache ORDER BY task_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? != 0,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, f64>(8)?,
            ))
        })?;
        let mut out = BTreeMap::new();
        for row in rows {
            let (
                task_id,
                problem,
                revision,
                listed,
                points,
                readiness,
                gap_raw,
                meta_raw,
                updated_at,
            ) = row?;
            let gap = gap_raw
                .as_deref()
                .map(serde_json::from_str::<Value>)
                .transpose()?
                .and_then(|v| {
                    Some(PublicGap {
                        task_id: v.get("task_id")?.as_str()?.to_string(),
                        module_name: v.get("module_name")?.as_str()?.to_string(),
                        frozen_statement: v.get("frozen_statement")?.as_str()?.to_string(),
                        imports: v
                            .get("imports")?
                            .as_array()?
                            .iter()
                            .filter_map(|x| x.as_str().map(str::to_string))
                            .collect(),
                    })
                });
            let metadata: Value = serde_json::from_str(&meta_raw)?;
            out.insert(
                task_id.clone(),
                CachedGap {
                    task_id,
                    problem,
                    revision,
                    listed,
                    points,
                    readiness,
                    gap,
                    metadata,
                    updated_at,
                },
            );
        }
        Ok(out)
    }

    pub fn imported_gap_ids(&self, project_id: &str) -> Result<BTreeSet<String>, StoreError> {
        let db = self.connect()?;
        let mut stmt = db.prepare("SELECT gap_id FROM imported_work WHERE project_id=?1")?;
        let rows = stmt.query_map([project_id], |r| r.get::<_, String>(0))?;
        let mut ids = BTreeSet::new();
        for row in rows {
            ids.insert(row?);
        }
        Ok(ids)
    }

    pub fn record_imported_work(
        &self,
        gap_id: &str,
        project_id: &str,
        work_id: &str,
        now: f64,
    ) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT OR IGNORE INTO imported_work(gap_id, project_id, work_id, imported_at)
             VALUES(?1, ?2, ?3, ?4)",
            params![gap_id, project_id, work_id, now],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn save_roster(&self, roster: &Roster) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("DELETE FROM cluster_roster", [])?;
        {
            let mut stmt =
                tx.prepare("INSERT INTO cluster_roster(member_id, uid, login) VALUES(?1, ?2, ?3)")?;
            for (member_id, (uid, login)) in roster {
                stmt.execute(params![member_id, *uid as i64, login])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_roster(&self) -> Result<Roster, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "cluster_roster")? {
            return Ok(Roster::new());
        }
        let mut stmt = db.prepare("SELECT member_id, uid, login FROM cluster_roster")?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        let mut roster = Roster::new();
        for row in rows {
            let (member_id, uid, login) = row?;
            if uid >= 0 {
                roster.insert(member_id, (uid as u64, login));
            }
        }
        Ok(roster)
    }

    pub fn stage_pass(&self, pass: &StagedProblemPass, now: f64) -> Result<bool, StoreError> {
        let (desk, raw) = Self::prepare_staged_pass_row(pass)?;
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let inserted =
            Self::insert_staged_pass_row(&tx, desk, &pass.receipt_key, &pass.task_id, &raw, now)?;
        tx.commit()?;
        Ok(inserted)
    }

    pub(crate) fn prepare_staged_pass_row(
        pass: &StagedProblemPass,
    ) -> Result<(&str, String), StoreError> {
        let desk = pass
            .desk
            .as_deref()
            .filter(|d| !d.is_empty() && !d.contains(':'))
            .ok_or_else(|| {
                StoreError::Query("staged pass requires valid desk without ':'".into())
            })?;
        if pass.receipt_key.is_empty() {
            return Err(StoreError::Query("staged pass requires receipt_key".into()));
        }
        let raw = serde_json::to_string(pass)?;
        Ok((desk, raw))
    }

    pub(crate) fn insert_staged_pass_row(
        tx: &rusqlite::Transaction<'_>,
        desk: &str,
        receipt_key: &str,
        task_id: &str,
        data_json: &str,
        now: f64,
    ) -> Result<bool, rusqlite::Error> {
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO staged_passes(desk, receipt_key, task_id, data_json, updated_at)
             VALUES(?1, ?2, ?3, ?4, ?5)",
            params![desk, receipt_key, task_id, data_json, now],
        )?;
        Ok(inserted == 1)
    }

    pub fn load_staged_pass(
        &self,
        desk: &str,
        receipt_key: &str,
    ) -> Result<Option<StagedProblemPass>, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "staged_passes")? {
            return Ok(None);
        }
        let has_version = !self.read_only || column_exists(&db, "staged_passes", "version")?;
        let row: Option<(String, i64)> = if has_version {
            db.query_row(
                "SELECT data_json, version FROM staged_passes WHERE desk=?1 AND receipt_key=?2",
                params![desk, receipt_key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
        } else {
            db.query_row(
                "SELECT data_json FROM staged_passes WHERE desk=?1 AND receipt_key=?2",
                params![desk, receipt_key],
                |r| Ok((r.get(0)?, 1)),
            )
            .optional()?
        };
        row.map(|(raw, version)| {
            let mut item: StagedProblemPass = serde_json::from_str(&raw)?;
            item.row_version = version;
            Ok(item)
        })
        .transpose()
    }

    pub fn list_staged_passes(&self) -> Result<Vec<StagedProblemPass>, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "staged_passes")? {
            return Ok(Vec::new());
        }
        let has_version = !self.read_only || column_exists(&db, "staged_passes", "version")?;
        let mut out = Vec::new();
        if has_version {
            let mut stmt = db.prepare(
                "SELECT data_json, version FROM staged_passes
                 ORDER BY updated_at ASC, desk ASC, receipt_key ASC",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            for row in rows {
                let (raw, version) = row?;
                let mut item: StagedProblemPass = serde_json::from_str(&raw)?;
                item.row_version = version;
                out.push(item);
            }
        } else {
            let mut stmt = db.prepare(
                "SELECT data_json FROM staged_passes
                 ORDER BY updated_at ASC, desk ASC, receipt_key ASC",
            )?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for row in rows {
                let mut item: StagedProblemPass = serde_json::from_str(&row?)?;
                item.row_version = 1;
                out.push(item);
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn fill_staged_pass_metadata(
        &self,
        desk: &str,
        receipt: &str,
        task: &str,
        run_id: Option<u64>,
        version: Option<u64>,
        points: Option<f64>,
        now: f64,
    ) -> Result<bool, StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let raw: Option<String> = tx
            .query_row(
                "SELECT data_json FROM staged_passes WHERE desk=?1 AND receipt_key=?2",
                params![desk, receipt],
                |r| r.get(0),
            )
            .optional()?;
        let Some(raw) = raw else { return Ok(false) };
        let mut pass: StagedProblemPass = serde_json::from_str(&raw)?;
        if pass.task_id != task
            || pass.confirmed
            || pass.reported
            || pass.report_stuck
            || pass.frozen_request_body.is_some()
        {
            return Ok(false);
        }
        let run_id = run_id.filter(|value| *value > 0);
        let version = version.filter(|value| *value > 0);
        let points = points.filter(|value| value.is_finite() && *value > 0.0);
        if pass
            .run_id
            .filter(|value| *value > 0)
            .zip(run_id)
            .is_some_and(|(a, b)| a != b)
            || pass
                .version
                .filter(|value| *value > 0)
                .zip(version)
                .is_some_and(|(a, b)| a != b)
            || pass
                .total_points
                .filter(|value| value.is_finite() && *value > 0.0)
                .zip(points)
                .is_some_and(|(a, b)| (a - b).abs() > f64::EPSILON)
        {
            return Ok(false);
        }
        let before = (pass.run_id, pass.version, pass.total_points);
        if pass.run_id.is_none_or(|value| value == 0) && run_id.is_some() {
            pass.run_id = run_id;
        }
        if pass.version.is_none_or(|value| value == 0) && version.is_some() {
            pass.version = version;
        }
        if pass
            .total_points
            .is_none_or(|value| !value.is_finite() || value <= 0.0)
            && points.is_some()
        {
            pass.total_points = points;
        }
        if before == (pass.run_id, pass.version, pass.total_points) {
            return Ok(false);
        }
        let data = serde_json::to_string(&pass)?;
        tx.execute(
            "UPDATE staged_passes SET data_json=?3, updated_at=?4, version=version+1
             WHERE desk=?1 AND receipt_key=?2",
            params![desk, receipt, data, now],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Persist transport state (`reported`, `report_attempts`, `report_stuck`, frozen body/UIDs,
    /// and initial `ratio_vector`) scoped by `(desk, receipt_key)` with optimistic CAS.
    #[allow(clippy::too_many_arguments)]
    pub fn update_pass_transport(
        &self,
        desk: &str,
        receipt_key: &str,
        expected_version: i64,
        reported: bool,
        attempts: u32,
        stuck: bool,
        frozen_body: Option<&str>,
        frozen_uid_members: Option<&[(u64, String)]>,
        frozen_ratio_vector: Option<&BTreeMap<String, f64>>,
        now: f64,
    ) -> Result<Option<i64>, StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some((raw, current_version)): Option<(String, i64)> = tx
            .query_row(
                "SELECT data_json, version FROM staged_passes WHERE desk=?1 AND receipt_key=?2",
                params![desk, receipt_key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
        else {
            return Ok(None);
        };
        if current_version != expected_version {
            return Err(StoreError::Conflict(format!(
                "staged pass ({desk}, {receipt_key}) version mismatch: expected {expected_version}, found {current_version}"
            )));
        }
        let mut item: StagedProblemPass = serde_json::from_str(&raw)?;
        item.reported = reported;
        item.report_attempts = attempts;
        item.report_stuck = stuck;
        if item.frozen_request_body.is_none() {
            if item.ratio_vector.is_empty() {
                if let Some(ratios) = frozen_ratio_vector.filter(|r| !r.is_empty()) {
                    item.ratio_vector = ratios.clone();
                }
            }
            item.frozen_request_body = frozen_body.map(str::to_string);
        }
        if item.frozen_uid_members.is_none() {
            item.frozen_uid_members = frozen_uid_members.map(<[_]>::to_vec);
        }
        let updated = serde_json::to_string(&item)?;
        let next_version = current_version
            .checked_add(1)
            .ok_or_else(|| StoreError::Conflict("staged pass version overflow".into()))?;
        let changed = tx.execute(
            "UPDATE staged_passes SET data_json=?3, updated_at=?4, version=version+1
             WHERE desk=?1 AND receipt_key=?2 AND version=?5",
            params![desk, receipt_key, updated, now, expected_version],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict("staged pass changed".into()));
        }
        tx.commit()?;
        Ok(Some(next_version))
    }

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
        let rows = stmt.query_map([], |r| {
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
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn unpushed_ledger_events(&self) -> Result<Vec<ScoreLedgerEvent>, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "score_ledger_events")? {
            return Ok(Vec::new());
        }
        let mut stmt = db.prepare(
            "SELECT event_id, source, member_id, subject, points, reversal_of,
                    idempotency_key, created_at, host_pushed_at
             FROM score_ledger_events
             WHERE host_pushed_at IS NULL
             ORDER BY created_at ASC, event_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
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
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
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

    pub fn load_congestion_snapshot(&self) -> Result<CongestionSnapshot, StoreError> {
        self.load_snapshot("reflux_congestion")
            .map(|opt| opt.unwrap_or_else(CongestionSnapshot::empty))
    }

    pub fn save_congestion_snapshot(
        &self,
        snapshot: &CongestionSnapshot,
        now: f64,
    ) -> Result<(), StoreError> {
        self.save_snapshot("reflux_congestion", snapshot, now)
    }

    pub fn load_breaker_snapshot(&self) -> Result<BreakerSnapshot, StoreError> {
        self.load_snapshot("task_breaker")
            .map(|opt| opt.unwrap_or_else(BreakerSnapshot::empty))
    }

    pub fn save_breaker_snapshot(
        &self,
        snapshot: &BreakerSnapshot,
        now: f64,
    ) -> Result<(), StoreError> {
        self.save_snapshot("task_breaker", snapshot, now)
    }

    pub fn load_catalogue_history(&self) -> Result<Value, StoreError> {
        self.load_snapshot::<Value>("goldbach_gateway_catalogue")
            .map(|opt| opt.unwrap_or(Value::Null))
    }

    pub fn save_catalogue_history(&self, history: &Value, now: f64) -> Result<(), StoreError> {
        self.save_snapshot("goldbach_gateway_catalogue", history, now)
    }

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

    fn load_snapshot<T: for<'de> Deserialize<'de>>(
        &self,
        name: &str,
    ) -> Result<Option<T>, StoreError> {
        let db = self.connect()?;
        if self.read_only && !table_exists(&db, "runtime_snapshots")? {
            return Ok(None);
        }
        let raw: Option<String> = db
            .query_row(
                "SELECT data_json FROM runtime_snapshots WHERE name=?1",
                [name],
                |r| r.get(0),
            )
            .optional()?;
        raw.as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(StoreError::from)
    }

    fn save_snapshot<T: Serialize>(
        &self,
        name: &str,
        value: &T,
        now: f64,
    ) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let raw = serde_json::to_string(value)?;
        tx.execute(
            "INSERT INTO runtime_snapshots(name, data_json, updated_at)
             VALUES(?1, ?2, ?3)
             ON CONFLICT(name) DO UPDATE SET data_json=excluded.data_json, updated_at=excluded.updated_at",
            params![name, raw, now],
        )?;
        tx.commit()?;
        Ok(())
    }
}
