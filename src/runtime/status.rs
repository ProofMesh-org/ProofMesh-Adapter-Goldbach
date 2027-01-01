use super::{AdapterRuntime, RuntimeError};
use crate::adapter::{Adapter, Writer};
use crate::config::RuntimeConfig;
use crate::cutover_store::{CutoverStore, StoreError, SyncCheckpoint};
use crate::goldbach_sync::{Progress, Source};
use serde_json::{json, Value};

impl AdapterRuntime {
    /// Lock-free, read-only status summary against rollback-journal SQLite.
    /// Never acquires `DispatchLock` or creates/mutates database files.
    pub fn status_readonly(config: &RuntimeConfig) -> Result<Value, RuntimeError> {
        config.validate()?;
        let writer = Writer::new(config.writer_id.clone(), config.writer_epoch)?;
        if !config.db_path.exists() {
            let sync = SyncCheckpoint {
                source: Source::Host.key().to_string(),
                version: 0,
                progress: Progress::read(&Value::Null)
                    .ok_or_else(|| StoreError::Decode("default progress failed".into()))?,
            };
            return Ok(json!({
                "db_initialized": false,
                "host_delivery_mode": "v4_delivery",
                "pending_dispatch_guards": 0,
                "project_id": config.project_id,
                "desk": config.desk,
                "problems": config.problems(),
                "v4_static_mirror": config.v4_static_mirror,
                "writer": writer,
                "contiguous_position": 0,
                "submissions": 0,
                "archived_submissions": 0,
                "pending_queries": 0,
                "sync_checkpoint": sync,
                "roster_members": 0,
                "staged_passes": 0,
                "pending_roster_approvals": 0,
                "pending_roster_batches": [],
                "unreportable_passes": 0,
                "ledger_events": 0,
                "unpushed_ledger_events": 0,
                "congestion_records": 0,
                "breaker_records": 0,
            }));
        }
        let adapter = Adapter::load(&config.db_path)?;
        let store = CutoverStore::open_readonly(&config.db_path)?;
        Self::build_status_summary(config, &adapter.writer, &adapter, &store)
    }

    fn build_status_summary(
        config: &RuntimeConfig,
        writer: &Writer,
        adapter: &Adapter,
        store: &CutoverStore,
    ) -> Result<Value, RuntimeError> {
        let sync = store.load_sync_checkpoint(Source::Host)?;
        let roster = store.load_roster()?;
        let status = store.settlement_status()?;
        let congestion = store.load_congestion_snapshot()?;
        let breaker = store.load_breaker_snapshot()?;
        let archived = adapter.archived_submission_count()?;
        // A receipt may be durable while Host release still needs retry.
        // Count checkpoint IDs independently of pending gateway queries.
        let pending_guards = adapter
            .submissions
            .values()
            .filter(|sub| sub.dispatch_guard_id.is_some())
            .count();
        Ok(json!({
            "db_initialized": true,
            "host_delivery_mode": "v4_delivery",
            "pending_dispatch_guards": pending_guards,
            "project_id": config.project_id,
            "desk": config.desk,
            "problems": config.problems(),
            "v4_static_mirror": config.v4_static_mirror,
            "writer": writer,
            "contiguous_position": adapter.contiguous_position,
            "submissions": adapter.submissions.len(),
            "archived_submissions": archived,
            "pending_queries": adapter.pending_queries().len(),
            "sync_checkpoint": sync,
            "roster_members": roster.len(),
            "staged_passes": status.staged,
            "pending_roster_approvals": status.approvals.len(),
            "pending_roster_batches": status.approvals,
            "unreportable_passes": status.unreportable,
            "ledger_events": status.events,
            "unpushed_ledger_events": status.unpushed,
            "congestion_records": congestion.records.len(),
            "breaker_records": breaker.records.len(),
        }))
    }

    /// JSON status summary (never includes any tokens or secrets).
    pub fn status_summary(&self) -> Result<Value, RuntimeError> {
        Self::build_status_summary(&self.config, &self.writer, &self.adapter, &self.store)
    }
}
