//! Two-tier Goldbach catalogue sync (`Full` / `Priority`) and idempotent work
//! import into ProofMesh `POST /api/v4/projects/{project}/work`.

mod full;
mod priority;

use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::{CachedGap, SyncCheckpoint};
use crate::goldbach_sync::{Decision, Detail, ExternalState, Source, Tier, Update};
use crate::http_client::GatewayBridge;
use serde_json::{json, Value};
use std::collections::BTreeSet;

// Reserved cache metadata, always derived locally. An explicit null marks
// a catalogue-only exclusion (e.g. a task missing from the active list).
const DETAIL_BLOCK: &str = "_sync_detail_block";
// Set by a completed Host listing. Older rows keep their checks until refreshed.
const HOST_WORK: &str = "_sync_host_work";

impl CachedGap {
    fn detail_block(&self) -> Option<ExternalState> {
        if self.listed {
            return None;
        }
        match self.metadata.get(DETAIL_BLOCK) {
            Some(block) => serde_json::from_value(block["reason"].clone()).ok(),
            // Older caches merged detail verdicts directly into metadata.
            None => ExternalState::parse(&self.metadata).filter(ExternalState::blocks_listing),
        }
    }

    fn needs_priority_check(&self) -> bool {
        self.listed || self.metadata[DETAIL_BLOCK]["recheck"] == true
    }
}

fn record_block(metadata: &mut Value, reason: Option<ExternalState>, active: bool) {
    metadata[DETAIL_BLOCK] = match reason {
        Some(state) => {
            json!({"reason": state, "recheck": active && state != ExternalState::Solved})
        }
        None => Value::Null,
    };
}

fn matches_task(raw: &Value, task_id: &str, problem: &str) -> bool {
    raw["id"].as_str() == Some(task_id)
        && raw["problem"].as_str().is_none_or(|p| p == problem)
        && raw["desk"].as_str().is_none_or(|p| p == problem)
}

// A negative verdict can stand alone. Reopening requires a complete detail,
// never the "proved: false" flag from a compact publication.
fn updated_block(
    task_id: &str,
    raw: &Value,
    previous: Option<ExternalState>,
) -> Option<ExternalState> {
    match ExternalState::parse(raw) {
        Some(state) if state.blocks_listing() => Some(state),
        Some(ExternalState::Open) if Detail::parse(task_id, raw).is_some() => None,
        _ => previous,
    }
}

impl AdapterRuntime {
    /// Two-tier sync tick (`goldbach_sync::Progress::due` -> `gateway_catalogue::merge`
    /// -> `goldbach_gap::public_gap` -> `POST /api/v4/projects/{project}/work`).
    pub async fn sync_tick(
        &mut self,
        bridge: &dyn GatewayBridge,
        now: f64,
    ) -> Result<Value, RuntimeError> {
        let (_lock, _) = self.lock_tick()?;
        let checkpoint = self.store.load_sync_checkpoint(Source::Host)?;
        let decision = checkpoint.progress.due(
            now,
            self.config.full_sync_interval_secs,
            self.config.priority_sync_interval_secs,
        );
        match decision {
            Decision::Idle => Ok(json!({
                "state": "idle",
                "version": checkpoint.version
            })),
            Decision::Deferred(until) => Ok(json!({
                "state": "deferred",
                "retry_after": until,
                "version": checkpoint.version
            })),
            Decision::Run(Tier::Full) => self.run_full_sync(bridge, checkpoint, now).await,
            Decision::Run(Tier::Priority) => self.run_priority_sync(checkpoint, now).await,
        }
    }

    fn defer_sync(
        &self,
        checkpoint: &SyncCheckpoint,
        until: f64,
        items: &[CachedGap],
        prefix: Option<(&Value, f64)>,
    ) -> Result<Value, RuntimeError> {
        let next = checkpoint
            .progress
            .advance(Update::RateLimited { until })
            .ok_or_else(|| RuntimeError::Catalogue("invalid sync deferral".into()))?;
        self.store
            .save_sync_batch_cas(Source::Host, checkpoint.version, &next, items, prefix)?;
        Ok(json!({"state": "deferred", "retry_after": until}))
    }

    async fn fetch_all_host_work_ids(&self) -> Result<BTreeSet<String>, RuntimeError> {
        let mut ids = BTreeSet::new();
        let mut cursors = BTreeSet::new();
        let mut after: Option<String> = None;
        let max_pages = self.config.max_list_pages.max(1);
        for _ in 0..max_pages {
            let page = self
                .host
                .list_work(&self.config.project_id, after.as_deref(), 50)
                .await?;
            // Full sync treats absent work as withdrawn. Never publish a partial
            // membership set if a successful HTTP response is malformed.
            let items = page
                .get("items")
                .or_else(|| page.get("work"))
                .and_then(Value::as_array)
                .ok_or_else(|| RuntimeError::Catalogue("list_work: missing work array".into()))?;
            for item in items {
                let id = item["work_id"]
                    .as_str()
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| RuntimeError::Catalogue("list_work: invalid work_id".into()))?;
                ids.insert(id.to_owned());
            }
            // Legacy single-page replies omit the cursor. Once pagination
            // starts, only an explicit null confirms a complete snapshot.
            let next = match page.get("next_after") {
                None if after.is_none() => return Ok(ids),
                Some(Value::Null) => return Ok(ids),
                cursor => cursor.and_then(Value::as_str),
            }
            .filter(|cursor| !cursor.trim().is_empty() && !items.is_empty())
            .ok_or_else(|| RuntimeError::Catalogue("list_work: invalid next_after".into()))?;
            if !cursors.insert(next.to_owned()) {
                return Err(RuntimeError::Catalogue(
                    "list_work: repeated next_after".into(),
                ));
            }
            after = Some(next.to_owned());
        }
        eprintln!(
            "goldbach-adapter sync list_work pagination truncated after {max_pages} pages (project={})",
            self.config.project_id
        );
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages,
        })
    }
}
