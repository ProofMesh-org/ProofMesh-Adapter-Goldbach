use super::{table_exists, CutoverStore, StoreError};
use crate::reflux_congestion::CongestionSnapshot;
use crate::task_breaker::BreakerSnapshot;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

impl CutoverStore {
    pub(crate) fn distribution_retry_after(&self) -> Result<f64, StoreError> {
        Ok(self
            .load_snapshot("distribution_retry_after")?
            .unwrap_or(0.))
    }

    pub(crate) fn defer_distributions(&self, now: f64, delay: f64) -> Result<(), StoreError> {
        self.save_snapshot("distribution_retry_after", &(now + delay), now)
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
