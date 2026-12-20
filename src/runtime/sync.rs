//! Two-tier Goldbach catalogue sync (`Full` / `Priority`) and idempotent work
//! import into ProofMesh `POST /api/v4/projects/{project}/work`.

use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::{CachedGap, SyncCheckpoint};
use crate::gateway_catalogue::{self, DeskSnapshot, ReadError};
use crate::goldbach_gap::public_gap;
use crate::goldbach_sync::{Decision, Source, Tier, Update};
use crate::http_client::{GatewayBridge, NewWorkRequest, TransportError};
use serde_json::{json, Value};
use std::collections::BTreeSet;

impl AdapterRuntime {
    /// Two-tier sync tick (`goldbach_sync::Progress::due` -> `gateway_catalogue::merge`
    /// -> `goldbach_gap::public_gap` -> `POST /api/v4/projects/{project}/work`).
    pub async fn sync_tick(
        &mut self,
        bridge: &dyn GatewayBridge,
        now: f64,
    ) -> Result<Value, RuntimeError> {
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

    async fn run_full_sync(
        &mut self,
        bridge: &dyn GatewayBridge,
        checkpoint: SyncCheckpoint,
        now: f64,
    ) -> Result<Value, RuntimeError> {
        let _project = self.host.get_project(&self.config.project_id).await?;
        let existing_work = self.fetch_all_host_work_ids().await?;
        let mut known_imported = self.store.imported_gap_ids(&self.config.project_id)?;
        known_imported.extend(existing_work.iter().cloned());

        let (manifest, registry, active_rows) = match bridge.read_catalogue("goldbach") {
            Ok(data) => data,
            Err(TransportError::RateLimited { retry_after_secs }) => {
                let until = now + retry_after_secs;
                if let Some(next) = checkpoint.progress.advance(Update::RateLimited { until }) {
                    let _ = self.store.save_sync_checkpoint_cas(
                        Source::Host,
                        checkpoint.version,
                        &next,
                    );
                }
                return Ok(json!({"state": "deferred", "retry_after": until}));
            }
            Err(err) => return Err(RuntimeError::Transport(err)),
        };

        let total_rows = active_rows.len();
        let confirmed_map = gateway_catalogue::active_tasks(
            |offset, limit| {
                let slice: Vec<Value> = active_rows
                    .iter()
                    .skip(offset)
                    .take(limit)
                    .cloned()
                    .collect();
                std::future::ready(Ok(json!({
                    "tasks": slice,
                    "available": total_rows
                })))
            },
            total_rows.max(1),
        )
        .await
        .map_err(|e: ReadError| RuntimeError::Catalogue(format!("{e:?}")))?;
        let confirmed_rows: Vec<Value> = confirmed_map.into_values().collect();

        let desk = DeskSnapshot {
            problem: "goldbach",
            manifest: &manifest,
            registry: &registry,
            active: &confirmed_rows,
            available: Some(confirmed_rows.len()),
        };
        let merged = gateway_catalogue::merge(&[desk], &known_imported, &Value::Null, now)
            .map_err(|e| RuntimeError::Catalogue(e.to_string()))?;

        let mut cached_batch = Vec::new();
        let mut imported = 0usize;
        let mut checked = 0u64;

        for (task_id, item) in &merged.items {
            checked = checked.saturating_add(1);
            let mut raw_gap = item.registered.clone();
            if raw_gap.is_none() && item.listed {
                match self.site.fetch_task_detail(task_id).await {
                    Ok(detail) => raw_gap = Some(detail),
                    Err(TransportError::RateLimited { retry_after_secs }) => {
                        let until = now + retry_after_secs;
                        if let Some(next) =
                            checkpoint.progress.advance(Update::RateLimited { until })
                        {
                            let _ = self.store.save_sync_checkpoint_cas(
                                Source::Host,
                                checkpoint.version,
                                &next,
                            );
                        }
                        return Ok(json!({"state": "deferred", "retry_after": until}));
                    }
                    Err(_) => {}
                }
            }
            let validated_gap = raw_gap.as_ref().and_then(|g| public_gap(g).ok());
            cached_batch.push(CachedGap {
                task_id: task_id.clone(),
                problem: item.problem.clone(),
                revision: item.revision.clone(),
                listed: item.listed,
                points: item.points,
                readiness: item.readiness.clone(),
                gap: validated_gap.clone(),
                metadata: item.metadata.clone(),
                updated_at: now,
            });

            let points_ok = item.points.unwrap_or(0) >= self.config.import_min_points;
            if item.listed
                && points_ok
                && imported < self.config.import_max
                && !known_imported.contains(task_id)
            {
                if let Some(gap) = validated_gap {
                    let req = NewWorkRequest {
                        work_id: gap.task_id.clone(),
                        bench_id: self.config.bench_id.clone(),
                        manifest_version: self.config.manifest_version.clone(),
                        kind: self.config.work_kind.clone(),
                        title: format!("Goldbach gap {}", gap.task_id),
                        spec: json!({
                            "task_id": gap.task_id,
                            "module_name": gap.module_name,
                            "frozen_statement": gap.frozen_statement,
                            "imports": gap.imports,
                            "catalogue_revision": item.revision,
                            "points": item.points,
                        }),
                        source: None,
                    };
                    self.host.create_work(&self.config.project_id, &req).await?;
                    self.store.record_imported_work(
                        &gap.task_id,
                        &self.config.project_id,
                        &gap.task_id,
                        now,
                    )?;
                    known_imported.insert(gap.task_id);
                    imported += 1;
                }
            }
        }

        self.store.upsert_catalogue_items(&cached_batch)?;
        let next_progress = checkpoint
            .progress
            .advance(Update::Finished {
                tier: Tier::Full,
                at: now,
                checked,
                grace_pauses: 0,
                retirements: 0,
            })
            .ok_or_else(|| RuntimeError::Catalogue("invalid sync progress transition".into()))?;
        let new_version = self.store.save_sync_checkpoint_cas(
            Source::Host,
            checkpoint.version,
            &next_progress,
        )?;
        Ok(json!({
            "state": "ok",
            "tier": "full",
            "version": new_version,
            "checked": checked,
            "imported": imported
        }))
    }

    async fn run_priority_sync(
        &mut self,
        checkpoint: SyncCheckpoint,
        now: f64,
    ) -> Result<Value, RuntimeError> {
        let cached = self.store.load_catalogue_cache()?;
        let mut checked = 0u64;
        for (task_id, _) in cached.iter().filter(|(_, g)| g.listed).take(32) {
            match self.site.fetch_task_detail(task_id).await {
                Ok(_) => checked = checked.saturating_add(1),
                Err(TransportError::RateLimited { retry_after_secs }) => {
                    let until = now + retry_after_secs;
                    if let Some(next) = checkpoint.progress.advance(Update::RateLimited { until }) {
                        let _ = self.store.save_sync_checkpoint_cas(
                            Source::Host,
                            checkpoint.version,
                            &next,
                        );
                    }
                    return Ok(json!({"state": "deferred", "retry_after": until}));
                }
                Err(_) => {}
            }
        }
        let next_progress = checkpoint
            .progress
            .advance(Update::Finished {
                tier: Tier::Priority,
                at: now,
                checked,
                grace_pauses: 0,
                retirements: 0,
            })
            .ok_or_else(|| RuntimeError::Catalogue("invalid priority progress".into()))?;
        let new_version = self.store.save_sync_checkpoint_cas(
            Source::Host,
            checkpoint.version,
            &next_progress,
        )?;
        Ok(json!({
            "state": "ok",
            "tier": "priority",
            "version": new_version,
            "checked": checked
        }))
    }

    async fn fetch_all_host_work_ids(&self) -> Result<BTreeSet<String>, RuntimeError> {
        let mut ids = BTreeSet::new();
        let mut after: Option<String> = None;
        for _ in 0..200 {
            let page = self
                .host
                .list_work(&self.config.project_id, after.as_deref(), 50)
                .await?;
            let items = page
                .get("items")
                .or_else(|| page.get("work"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if items.is_empty() {
                break;
            }
            let mut last_id = None;
            for item in &items {
                if let Some(id) = item["work_id"].as_str() {
                    ids.insert(id.to_string());
                    last_id = Some(id.to_string());
                }
            }
            let next_after = page["next_after"].as_str().map(str::to_string).or(last_id);
            if items.len() < 50 || next_after == after {
                break;
            }
            after = next_after;
        }
        Ok(ids)
    }
}
