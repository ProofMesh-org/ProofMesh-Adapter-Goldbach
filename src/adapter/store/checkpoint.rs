use super::*;
use rusqlite::TransactionBehavior;
use std::io::Read;

const MAX_CHECKPOINT_BYTES: usize = 64 * 1024 * 1024;
const SOFT_CHECKPOINT_BYTES: usize = 16 * 1024 * 1024;
const MAX_ACTIVE_TERMINAL_SUBMISSIONS: usize = 500;

#[derive(Deserialize)]
struct PersistedHeader {
    writer: Writer,
}

// Only active terminal submissions can be archived. Check their receipt
// keys directly, preserving the all-desk reservation for unknown legacy desks.
fn archive_candidates(
    tx: &rusqlite::Transaction<'_>,
    adapter: &Adapter,
) -> Result<Vec<(u64, String)>, AdapterError> {
    let mut pending = if table_exists(tx, "staged_passes")? {
        Some(tx.prepare(
            "SELECT EXISTS(SELECT 1 FROM staged_passes
             WHERE receipt_key=?1 AND (?2='' OR desk=?2)
             AND json_type(data_json, '$.confirmed') IS NOT 'true')",
        )?)
    } else {
        None
    };
    let mut eligible = Vec::new();
    for sub in adapter.submissions.values() {
        if !sub.status.terminal() || sub.dispatch_guard_id.is_some() {
            continue;
        }
        if let (Some(query), Some(r)) = (&mut pending, &sub.official_receipt) {
            if query.query_row([&r.receipt_id, &r.desk], |row| row.get::<_, bool>(0))? {
                continue;
            }
        }
        eligible.push((sub.updated_at_ms, sub.key.clone()));
    }
    eligible.sort_unstable();
    Ok(eligible)
}

impl Adapter {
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
        F: FnOnce(&rusqlite::Transaction<'_>) -> Result<(), AdapterError>,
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
            archived_at_ms INTEGER NOT NULL,
            desk TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_submissions_archive_delivery
            ON submissions_archive(delivery_id, status);
        CREATE INDEX IF NOT EXISTS idx_submissions_archive_project
            ON submissions_archive(project_id);",
        )?;
        migrate_receipts(&tx, None)?;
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
        // A duplicate staged pass must be checked against ownership that
        // predates this receipt. Never let a new owner prove its own claim.
        extra_writes(&tx)?;
        receipts::save_owners(&tx, self)?;
        let eligible = archive_candidates(&tx, self)?;

        // The CLI can still serialize a standalone replay including its pending events.
        // Restore pending buffers and any staged archival removals if anything fails
        // before commit.
        let pending = std::mem::take(&mut self.event_receipts);
        let positions = std::mem::take(&mut self.positions);
        let mut staged_archive: Vec<(String, Submission)> = Vec::new();
        let write_result = (|| -> Result<(), AdapterError> {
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
                         official_receipt_id, source_sha256, data, archived_at_ms, desk)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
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
                        sub.official_receipt.as_ref().map_or("", |r| &r.desk),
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

    pub(super) fn read_checkpoint(db: &Connection) -> Result<(i64, Self), AdapterError> {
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
        receipts::restore_desks(db, &mut state)?;
        Ok((revision, state))
    }

    pub fn load(path: &Path) -> Result<Self, AdapterError> {
        Self::load_checked(path).map(|(state, _)| state)
    }

    /// Readers normalize the clock in memory. Only a fenced runtime holding
    /// the dispatch lock may publish a repair of an existing checkpoint.
    pub(crate) fn load_checked(path: &Path) -> Result<(Self, bool), AdapterError> {
        let mut file = std::fs::File::open(path).map_err(invalid)?;
        let mut header = [0; 16];
        file.read_exact(&mut header).map_err(invalid)?;
        let mut state: Self = if &header == b"SQLite format 3\0" {
            let db = reader(path)?;
            let (revision, mut state) = Self::read_checkpoint(&db)?;
            state.store = Some(Checkpoint {
                path: std::fs::canonicalize(path).map_err(invalid)?,
                revision,
            });
            state
        } else {
            if file.metadata().map_err(invalid)?.len() > 16 * 1024 * 1024 {
                return Err(invalid("legacy state exceeds size limit"));
            }
            serde_json::from_slice(&std::fs::read(path).map_err(invalid)?).map_err(invalid)?
        };
        state.check_settings()?;
        if state.schema_version != STATE_SCHEMA
            || state
                .submissions
                .iter()
                .any(|(key, s)| key != &s.key || s.created_at_ms > s.updated_at_ms)
            || state.projects.iter().any(|(project_id, grant)| {
                project_id != &grant.project_id
                    || !valid_id(&grant.project_id)
                    || grant.authorization_version == 0
            })
        {
            return Err(invalid("invalid snapshot schema or invariant"));
        }
        // Older guard-release retries advanced only the submission clock.
        let original = state.updated_at_ms;
        for sub in state.submissions.values() {
            state.updated_at_ms = state.updated_at_ms.max(sub.updated_at_ms);
        }
        let repaired = state.updated_at_ms > original;
        Ok((state, repaired))
    }
}
