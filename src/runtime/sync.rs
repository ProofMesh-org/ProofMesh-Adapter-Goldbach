//! Two-tier Goldbach catalogue sync (`Full` / `Priority`) and idempotent work
//! import into ProofMesh `POST /api/v4/projects/{project}/work`.

use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::{CachedGap, SyncCheckpoint};
use crate::gateway_catalogue::{self, DeskSnapshot, ReadError};
use crate::goldbach_gap::public_gap;
use crate::goldbach_sync::{Decision, Detail, ExternalState, Source, Tier, Update};
use crate::http_client::{GatewayBridge, NewWorkRequest, TransportError};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

impl AdapterRuntime {
    /// Two-tier sync tick (`goldbach_sync::Progress::due` -> `gateway_catalogue::merge`
    /// -> `goldbach_gap::public_gap` -> `POST /api/v4/projects/{project}/work`).
    pub async fn sync_tick(
        &mut self,
        bridge: &dyn GatewayBridge,
        now: f64,
    ) -> Result<Value, RuntimeError> {
        let _lock = super::DispatchLock::acquire(&self.config.db_path)
            .map_err(|_| RuntimeError::DispatchLock)?;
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
        self.host.get_project(&self.config.project_id).await?;
        let _ = self.sync_roster_from_host().await?;
        let existing_work = self.fetch_all_host_work_ids().await?;
        let mut known_imported = self.store.imported_gap_ids(&self.config.project_id)?;
        known_imported.extend(existing_work.iter().cloned());

        let mut bundles = Vec::new();
        for problem in self.config.problems() {
            let (manifest, registry, active_rows) = match bridge.read_catalogue(problem).await {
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

            bundles.push((problem, manifest, registry, confirmed_rows));
        }
        let desks: Vec<_> = bundles
            .iter()
            .map(
                |(problem, manifest, registry, confirmed_rows)| DeskSnapshot {
                    problem,
                    manifest,
                    registry,
                    active: confirmed_rows,
                    available: Some(confirmed_rows.len()),
                },
            )
            .collect();
        let previous_history = self.store.load_catalogue_history()?;
        let merged = gateway_catalogue::merge(&desks, &known_imported, &previous_history, now)
            .map_err(|e| RuntimeError::Catalogue(e.to_string()))?;

        let mut cached_batch = Vec::new();
        let mut next_catalogue_doc = merged.retained.clone();
        let mut imported = 0usize;
        let mut checked = 0u64;
        let mut fetch_errors = 0u64;
        let mut parse_errors = 0u64;

        for (task_id, item) in &merged.items {
            checked = checked.saturating_add(1);
            let mut raw_gap = item.registered.clone();
            let mut effective_points = item.points;
            let mut effective_readiness = item.readiness.clone();
            let mut effective_metadata = item.metadata.clone();
            let mut listed = item.listed
                && !matches!(
                    ExternalState::parse(&effective_metadata),
                    Some(
                        ExternalState::Solved
                            | ExternalState::ClosedClaims
                            | ExternalState::Review
                            | ExternalState::Grace
                    )
                );
            let want_detail = listed
                && imported < self.config.import_max
                && !known_imported.contains(task_id)
                && effective_points.is_none_or(|p| p >= self.config.import_min_points);
            let has_full_gap = raw_gap
                .as_ref()
                .is_some_and(|g| g["statement"].as_str().is_some_and(|s| !s.is_empty()));
            if !has_full_gap && want_detail {
                match self.site.fetch_desk_task(&item.problem, task_id).await {
                    Ok(detail) => {
                        if effective_points.is_none() {
                            effective_points = detail["points"].as_i64();
                        }
                        if effective_readiness.is_none() {
                            effective_readiness = detail["readiness"].as_str().map(str::to_string);
                        }
                        if let Some(obj) = detail.as_object() {
                            let mut merged_meta = effective_metadata
                                .as_object()
                                .cloned()
                                .unwrap_or_else(Map::new);
                            for key in [
                                "proved",
                                "resolved",
                                "refutation",
                                "grace_period",
                                "answer_review",
                                "claims_closed",
                                "status",
                                "points",
                                "readiness",
                                "file",
                                "module",
                            ] {
                                if let Some(val) = obj.get(key) {
                                    merged_meta.insert(key.to_string(), val.clone());
                                }
                            }
                            effective_metadata = Value::Object(merged_meta);
                        }
                        raw_gap = Some(detail);
                    }
                    Err(TransportError::RateLimited { retry_after_secs }) => {
                        if !cached_batch.is_empty() {
                            self.store.upsert_catalogue_items(&cached_batch)?;
                        }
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
                    Err(err) => {
                        fetch_errors = fetch_errors.saturating_add(1);
                        if fetch_errors <= 5 {
                            eprintln!(
                                "goldbach-adapter sync detail fetch failed for {}:{}: {}",
                                item.problem, task_id, err
                            );
                        }
                    }
                }
            }
            if let Some(ref detail) = raw_gap {
                if matches!(
                    ExternalState::parse(detail),
                    Some(
                        ExternalState::Solved
                            | ExternalState::ClosedClaims
                            | ExternalState::Review
                            | ExternalState::Grace
                    )
                ) {
                    listed = false;
                }
            }
            let can_import = listed
                && imported < self.config.import_max
                && !known_imported.contains(task_id)
                && effective_points.unwrap_or(0) >= self.config.import_min_points;
            let validated_gap = match raw_gap.as_ref() {
                Some(g) => match public_gap(g) {
                    Ok(parsed) => Some(parsed),
                    Err(err) => {
                        if can_import {
                            parse_errors = parse_errors.saturating_add(1);
                            if parse_errors <= 5 {
                                eprintln!(
                                    "goldbach-adapter sync gap parse failed for {}:{}: {}",
                                    item.problem, task_id, err
                                );
                            }
                        }
                        None
                    }
                },
                None => None,
            };
            let stored_gap_value = raw_gap
                .clone()
                .filter(|g| g["id"].as_str() == Some(task_id.as_str()))
                .unwrap_or_else(|| json!({"id": task_id}));
            next_catalogue_doc.insert(
                task_id.clone(),
                json!({
                    "problem": item.problem,
                    "revision": item.revision,
                    "listed": listed,
                    "points": effective_points,
                    "readiness": effective_readiness,
                    "first_seen_at": item.first_seen_at,
                    "generated": effective_metadata["generated"],
                    "gap": stored_gap_value,
                }),
            );
            cached_batch.push(CachedGap {
                task_id: task_id.clone(),
                problem: item.problem.clone(),
                revision: item.revision.clone(),
                listed,
                points: effective_points,
                readiness: effective_readiness.clone(),
                gap: validated_gap.clone(),
                metadata: effective_metadata.clone(),
                updated_at: now,
            });

            if can_import {
                if let Some(gap) = validated_gap {
                    let req = NewWorkRequest {
                        work_id: gap.task_id.clone(),
                        bench_id: self.config.bench_id.clone(),
                        manifest_version: self.config.manifest_version.clone(),
                        kind: self.config.work_kind.clone(),
                        title: format!("Goldbach gap {}", gap.task_id),
                        spec: json!({
                            "task_id": gap.task_id,
                            "problem": item.problem,
                            "module_name": gap.module_name,
                            "frozen_statement": gap.frozen_statement,
                            "imports": gap.imports,
                            "catalogue_revision": item.revision,
                            "points": effective_points,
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

        if fetch_errors > 5 || parse_errors > 5 {
            eprintln!(
                "goldbach-adapter full sync completed with fetch_errors={} parse_errors={}",
                fetch_errors, parse_errors
            );
        }
        self.store.upsert_catalogue_items(&cached_batch)?;
        let history_doc = json!({
            "catalogue": Value::Object(next_catalogue_doc),
            "first_seen": Value::Object(merged.first_seen),
        });
        self.store.save_catalogue_history(&history_doc, now)?;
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
            "imported": imported,
            "fetch_errors": fetch_errors,
            "parse_errors": parse_errors
        }))
    }

    async fn run_priority_sync(
        &mut self,
        mut checkpoint: SyncCheckpoint,
        now: f64,
    ) -> Result<Value, RuntimeError> {
        let _ = self.sync_roster_from_host().await?;
        let cached = self.store.load_catalogue_cache()?;
        let mut checked = 0u64;
        let mut grace_pauses = 0u64;
        let mut retirements = 0u64;
        let mut fetch_errors = 0u64;
        let mut updated_batch = Vec::new();
        let mut problems = self.config.problems();
        let cursor = &checkpoint.progress.priority_cursor;
        if let Some(last) = cursor.last_desk.as_deref() {
            if let Some(index) = problems.iter().position(|&desk| desk == last) {
                problems.rotate_left(index + 1);
            }
        }
        let mut groups: Vec<_> = problems
            .iter()
            .map(|slug| {
                let mut rows: Vec<_> = cached
                    .iter()
                    .filter(|(_, g)| g.listed && g.problem == **slug)
                    .collect();
                // BTreeMap iteration gives task-id order. Resume at the next
                // listed id even when the previous task has since disappeared.
                if let Some(after) = cursor.after.get(*slug) {
                    let start = rows.partition_point(|(id, _)| *id <= after);
                    rows.rotate_left(start);
                }
                rows.into_iter()
            })
            .collect();
        for (task_id, entry) in (0..32)
            .flat_map(|_| {
                groups
                    .iter_mut()
                    .filter_map(Iterator::next)
                    .collect::<Vec<_>>()
            })
            .take(32)
        {
            match self.site.fetch_desk_task(&entry.problem, task_id).await {
                Ok(raw) => {
                    checked = checked.saturating_add(1);
                    let state = Detail::parse(task_id, &raw)
                        .map(|d| d.state)
                        .or_else(|| ExternalState::parse(&raw));
                    let mut next_entry = entry.clone();
                    next_entry.updated_at = now;
                    if let Ok(parsed_gap) = public_gap(&raw) {
                        next_entry.gap = Some(parsed_gap);
                    }
                    if let Some(obj) = raw.as_object() {
                        let mut merged_meta = next_entry
                            .metadata
                            .as_object()
                            .cloned()
                            .unwrap_or_else(Map::new);
                        for (k, v) in obj {
                            merged_meta.insert(k.clone(), v.clone());
                        }
                        next_entry.metadata = Value::Object(merged_meta);
                    }
                    match state {
                        Some(ExternalState::Solved) => {
                            next_entry.listed = false;
                            retirements = retirements.saturating_add(1);
                        }
                        Some(
                            ExternalState::Grace
                            | ExternalState::Review
                            | ExternalState::ClosedClaims,
                        ) => {
                            next_entry.listed = false;
                            grace_pauses = grace_pauses.saturating_add(1);
                        }
                        Some(ExternalState::Open | ExternalState::Unknown) | None => {}
                    }
                    updated_batch.push(next_entry);
                }
                Err(TransportError::RateLimited { retry_after_secs }) => {
                    if !updated_batch.is_empty() {
                        self.store.upsert_catalogue_items(&updated_batch)?;
                    }
                    let until = now + retry_after_secs;
                    if let Some(next) = checkpoint.progress.advance(Update::RateLimited { until }) {
                        self.store.save_sync_checkpoint_cas(
                            Source::Host,
                            checkpoint.version,
                            &next,
                        )?;
                    }
                    return Ok(json!({"state": "deferred", "retry_after": until}));
                }
                Err(err) => {
                    fetch_errors = fetch_errors.saturating_add(1);
                    if fetch_errors <= 5 {
                        eprintln!(
                            "goldbach-adapter priority sync fetch failed for {}:{}: {}",
                            entry.problem, task_id, err
                        );
                    }
                }
            }
            // A failed task gets another turn on wraparound. A 429 returns
            // above, leaving the rate-limited task next in line.
            let cursor = &mut checkpoint.progress.priority_cursor;
            cursor.after.insert(entry.problem.clone(), task_id.clone());
            cursor.last_desk = Some(entry.problem.clone());
        }
        if fetch_errors > 5 {
            eprintln!(
                "goldbach-adapter priority sync completed with fetch_errors={}",
                fetch_errors
            );
        }
        if !updated_batch.is_empty() {
            self.store.upsert_catalogue_items(&updated_batch)?;
        }
        let next_progress = checkpoint
            .progress
            .advance(Update::Finished {
                tier: Tier::Priority,
                at: now,
                checked,
                grace_pauses,
                retirements,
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
            "checked": checked,
            "grace_pauses": grace_pauses,
            "retirements": retirements,
            "fetch_errors": fetch_errors
        }))
    }

    async fn fetch_all_host_work_ids(&self) -> Result<BTreeSet<String>, RuntimeError> {
        let mut ids = BTreeSet::new();
        let mut after: Option<String> = None;
        let max_pages = self.config.max_list_pages.max(1);
        let mut truncated = true;
        for _ in 0..max_pages {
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
                truncated = false;
                break;
            }
            let mut last_id = None;
            for item in &items {
                if let Some(id) = item["work_id"].as_str() {
                    ids.insert(id.to_string());
                    last_id = Some(id.to_string());
                }
            }
            let has_next_cursor = page["next_after"].as_str().is_some_and(|c| !c.is_empty());
            let next_after = page["next_after"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .or(last_id);
            if !has_next_cursor || next_after == after {
                truncated = false;
                break;
            }
            after = next_after;
        }
        if truncated {
            eprintln!(
                "goldbach-adapter sync list_work pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_work",
                max_pages,
            });
        }
        Ok(ids)
    }
}
