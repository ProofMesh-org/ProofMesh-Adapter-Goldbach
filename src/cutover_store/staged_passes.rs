use super::{column_exists, table_exists, CutoverStore, StagedProblemPass, StoreError};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

impl CutoverStore {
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
            "INSERT INTO staged_passes(desk, receipt_key, task_id, data_json, updated_at)
             VALUES(?1, ?2, ?3, ?4, ?5) ON CONFLICT(desk, receipt_key) DO NOTHING",
            params![desk, receipt_key, task_id, data_json, now],
        )?;
        Ok(inserted == 1)
    }

    pub fn load_staged_pass(
        &self,
        desk: &str,
        receipt_key: &str,
    ) -> Result<Option<StagedProblemPass>, StoreError> {
        self.read_staged_pass(&self.connect()?, desk, receipt_key)
    }

    fn read_staged_pass(
        &self,
        db: &Connection,
        desk: &str,
        receipt_key: &str,
    ) -> Result<Option<StagedProblemPass>, StoreError> {
        if self.read_only && !table_exists(db, "staged_passes")? {
            return Ok(None);
        }
        let sql = if self.read_only && !column_exists(db, "staged_passes", "version")? {
            "SELECT data_json, 1 FROM staged_passes WHERE desk=?1 AND receipt_key=?2"
        } else {
            "SELECT data_json, version FROM staged_passes WHERE desk=?1 AND receipt_key=?2"
        };
        let row: Option<(String, i64)> = db
            .query_row(sql, [desk, receipt_key], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        row.map(|(raw, version)| {
            let mut item: StagedProblemPass = serde_json::from_str(&raw)?;
            item.row_version = version;
            Ok(item)
        })
        .transpose()
    }

    /// Full history for inspection. Runtime ticks use pending_passes instead.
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

    /// Persist the pool's own backoff and rotate the queue atomically,
    /// leaving the frozen document and error budget intact.
    pub(crate) fn defer_pending_report(
        &self,
        desk: &str,
        receipt: &str,
        version: i64,
        now: f64,
    ) -> Result<(), StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let next_version = version
            .checked_add(1)
            .ok_or_else(|| StoreError::Conflict("staged pass version overflow".into()))?;
        if tx.execute(
            "UPDATE staged_passes SET updated_at=?4, version=?5
             WHERE desk=?1 AND receipt_key=?2 AND version=?3",
            params![desk, receipt, version, now, next_version],
        )? != 1
        {
            return Err(StoreError::Conflict("pending report changed".into()));
        }
        let previous: Option<u32> = tx
            .query_row(
                "SELECT polls FROM distribution_polls WHERE desk=?1 AND receipt_key=?2",
                [desk, receipt],
                |row| row.get(0),
            )
            .optional()?;
        let polls = previous.unwrap_or(0).saturating_add(1);
        let policy = crate::goldbach_retry::Backoff {
            base_seconds: 30.,
            max_seconds: 900.,
            ..Default::default()
        };
        let sample = f64::from(uuid::Uuid::new_v4().as_fields().0) / f64::from(u32::MAX);
        let delay = policy
            .delay(u64::from(polls), sample)
            .ok_or_else(|| StoreError::Query("invalid pending report backoff".into()))?;
        tx.execute(
            "INSERT OR REPLACE INTO distribution_polls(desk,receipt_key,polls,next_poll_at)
             VALUES(?1,?2,?3,?4)",
            params![desk, receipt, polls, now + delay],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Update transport counters without replacing a frozen request or settlement.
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
        now: f64,
    ) -> Result<Option<i64>, StoreError> {
        self.update_staged_pass(desk, receipt_key, expected_version, now, |item| {
            item.reported = reported;
            item.report_attempts = attempts;
            item.report_stuck = stuck;
            if item.frozen_request_body.is_none() {
                item.frozen_request_body = frozen_body.map(str::to_owned);
            }
            if item.frozen_uid_members.is_none() {
                item.frozen_uid_members = frozen_uid_members.map(<[_]>::to_vec);
            }
            Ok(())
        })
    }

    pub(crate) fn update_staged_pass(
        &self,
        desk: &str,
        receipt_key: &str,
        expected_version: i64,
        now: f64,
        edit: impl FnOnce(&mut StagedProblemPass) -> Result<(), StoreError>,
    ) -> Result<Option<i64>, StoreError> {
        let mut db = self.connect()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(mut item) = self.read_staged_pass(&tx, desk, receipt_key)? else {
            return Ok(None);
        };
        let current_version = item.row_version;
        if current_version != expected_version {
            return Err(StoreError::Conflict(format!(
                "staged pass ({desk}, {receipt_key}) version mismatch: expected {expected_version}, found {current_version}"
            )));
        }
        edit(&mut item)?;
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
}
