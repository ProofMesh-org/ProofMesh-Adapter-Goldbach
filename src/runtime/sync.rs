//! Two-tier Goldbach catalogue sync (`Full` / `Priority`) and idempotent work
//! import into ProofMesh `POST /api/v4/projects/{project}/work`.

use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::{CachedGap, SyncCheckpoint};
use crate::gateway_catalogue::{self, DeskSnapshot, ReadError};
use crate::goldbach_gap::public_gap;
use crate::goldbach_sync::{Decision, Detail, ExternalState, FullCursor, Source, Tier, Update};
use crate::http_client::{GatewayBridge, NewWorkRequest, TransportError};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

// Reserved cache metadata, always derived locally. An explicit null marks
// a catalogue-only exclusion (e.g. a task missing from the active list).
const DETAIL_BLOCK: &str = "_sync_detail_block";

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

    async fn run_full_sync(
        &mut self,
        bridge: &dyn GatewayBridge,
        mut checkpoint: SyncCheckpoint,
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
                    // A catalogue read can also exhaust the window before a new
                    // scan starts. Give any monitoring due at expiry a turn.
                    let progress = &mut checkpoint.progress;
                    progress.priority_cursor.retry_pending = progress.full_cursor.is_none()
                        && progress.full_sync_runs > 0
                        && until - progress.last_priority_sync_at
                            >= self.config.priority_sync_interval_secs;
                    return self.defer_sync(&checkpoint, until, &[], None);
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
        let snapshot = DeskSnapshot::scan_key(&desks);
        let cursor = checkpoint
            .progress
            .full_cursor
            .as_ref()
            .filter(|c| c.snapshot == snapshot);
        let started_at = cursor.map_or(now, |c| c.started_at);
        let previous_history = self.store.load_catalogue_history()?;
        let merged =
            gateway_catalogue::merge(&desks, &known_imported, &previous_history, started_at)
                .map_err(|e| RuntimeError::Catalogue(e.to_string()))?;
        let cached = self.store.load_catalogue_cache()?;
        let mut completed = Map::new();
        let mut imported = 0usize;
        let mut fetch_errors = 0u64;
        let mut parse_errors = 0u64;
        if let Some(cursor) = cursor {
            // Host work can change even with an unchanged publication. Only
            // skip an exact, durable prefix of this ordered scan.
            if let Some(prefix) = self.store.load_catalogue_prefix()? {
                let before = merged.items.keys().take_while(|id| *id < &cursor.next_task);
                if merged.items.contains_key(&cursor.next_task)
                    && before.eq(prefix.keys())
                    && prefix.keys().all(|id| cached.contains_key(id))
                {
                    completed = prefix;
                    imported = cursor.imported;
                    fetch_errors = cursor.fetch_errors;
                    parse_errors = cursor.parse_errors;
                }
            }
        }

        // A discarded prefix may leave only the cache identifying an import's
        // desk. Stage all confirmed withdrawals before fetching any detail so
        // a 429 cannot leave later IDs dispatchable. For IDs in published
        // history the normal scan also writes the refreshed row when reached.
        let mut cached_batch = Vec::new();
        for (id, entry) in &cached {
            if entry.needs_priority_check()
                && !merged.items.get(id).is_some_and(|item| item.listed)
                && desks.iter().any(|desk| desk.problem == entry.problem)
            {
                let mut withdrawn = entry.clone();
                withdrawn.listed = false;
                record_block(&mut withdrawn.metadata, entry.detail_block(), false);
                withdrawn.updated_at = now;
                cached_batch.push(withdrawn);
            }
        }
        let checked = merged.items.len() as u64;
        for (task_id, item) in merged.items.iter().skip(completed.len()) {
            let mut raw_gap = item.registered.clone();
            let mut effective_points = item.points;
            let mut effective_readiness = item.readiness.clone();
            let mut effective_metadata = item.metadata.clone();
            let catalogue_open = item.listed
                && !ExternalState::parse(&effective_metadata).is_some_and(|s| s.blocks_listing())
                && !raw_gap
                    .as_ref()
                    .and_then(ExternalState::parse)
                    .is_some_and(|s| s.blocks_listing());
            let mut block = cached.get(task_id).and_then(CachedGap::detail_block);
            let want_detail = catalogue_open
                && imported < self.config.import_max
                && !known_imported.contains(task_id)
                && effective_points.is_none_or(|p| p >= self.config.import_min_points);
            let has_full_gap = raw_gap
                .as_ref()
                .is_some_and(|g| g["statement"].as_str().is_some_and(|s| !s.is_empty()));
            if !has_full_gap && want_detail {
                match self.site.fetch_desk_task(&item.problem, task_id).await {
                    Ok(detail) if matches_task(&detail, task_id, &item.problem) => {
                        block = updated_block(task_id, &detail, block);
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
                    Ok(_) => fetch_errors = fetch_errors.saturating_add(1),
                    Err(TransportError::RateLimited { retry_after_secs }) => {
                        checkpoint.progress.full_cursor = Some(FullCursor {
                            snapshot,
                            next_task: task_id.clone(),
                            started_at,
                            imported,
                            fetch_errors,
                            parse_errors,
                        });
                        return self.defer_sync(
                            &checkpoint,
                            now + retry_after_secs,
                            &cached_batch,
                            Some((&Value::Object(completed), now)),
                        );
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
            record_block(&mut effective_metadata, block, catalogue_open);
            let listed = catalogue_open && block.is_none();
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
                .filter(|g| g["id"].as_str() == Some(task_id.as_str()))
                .unwrap_or_else(|| json!({"id": task_id}));
            completed.insert(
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
                readiness: effective_readiness,
                gap: validated_gap.clone(),
                metadata: effective_metadata,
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
        let mut next_catalogue_doc = merged.retained;
        next_catalogue_doc.extend(completed);
        let history_doc = json!({
            "catalogue": Value::Object(next_catalogue_doc),
            "first_seen": Value::Object(merged.first_seen),
        });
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
        let new_version = self.store.save_sync_batch_cas(
            Source::Host,
            checkpoint.version,
            &next_progress,
            &cached_batch,
            Some((&history_doc, now)),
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
        // At a full-sync boundary reserve exactly one attempt. Even another
        // 429 must give the overdue full scan the following turn.
        let reserved = checkpoint
            .progress
            .full_due(now, self.config.full_sync_interval_secs);
        let limit = if reserved { 1 } else { 32 };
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
                    .filter(|(_, g)| g.needs_priority_check() && g.problem == **slug)
                    .collect();
                // BTreeMap iteration gives task-id order. Resume at the next
                // eligible id even when the previous task has since disappeared.
                if let Some(after) = cursor.after.get(*slug) {
                    let start = rows.partition_point(|(id, _)| *id <= after);
                    rows.rotate_left(start);
                }
                rows.into_iter()
            })
            .collect();
        for (task_id, entry) in (0..limit)
            .flat_map(|_| {
                groups
                    .iter_mut()
                    .filter_map(Iterator::next)
                    .collect::<Vec<_>>()
            })
            .take(limit)
        {
            match self.site.fetch_desk_task(&entry.problem, task_id).await {
                Ok(raw) if matches_task(&raw, task_id, &entry.problem) => {
                    checked = checked.saturating_add(1);
                    let mut next_entry = entry.clone();
                    next_entry.updated_at = now;
                    if let Ok(parsed_gap) = public_gap(&raw) {
                        next_entry.gap = Some(parsed_gap);
                    }
                    let previous = entry.detail_block();
                    let block = updated_block(task_id, &raw, previous);
                    if block == Some(ExternalState::Solved) {
                        retirements = retirements.saturating_add(1);
                    } else if block.is_some() && previous.is_none() {
                        grace_pauses = grace_pauses.saturating_add(1);
                    }
                    if let Some(obj) = raw.as_object() {
                        let mut metadata =
                            next_entry.metadata.as_object().cloned().unwrap_or_default();
                        // Never combine a new verdict with stale flags from an earlier response.
                        for key in [
                            "proved",
                            "resolved",
                            "refutation",
                            "grace_period",
                            "answer_review",
                            "claims_closed",
                            "status",
                        ] {
                            metadata.remove(key);
                        }
                        metadata.extend(obj.clone());
                        next_entry.metadata = Value::Object(metadata);
                    }
                    record_block(&mut next_entry.metadata, block, true);
                    next_entry.listed = block.is_none();
                    updated_batch.push(next_entry);
                }
                Ok(_) => fetch_errors = fetch_errors.saturating_add(1),
                Err(TransportError::RateLimited { retry_after_secs }) => {
                    checkpoint.progress.priority_cursor.retry_pending = !reserved;
                    return self.defer_sync(
                        &checkpoint,
                        now + retry_after_secs,
                        &updated_batch,
                        None,
                    );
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
        let new_version = self.store.save_sync_batch_cas(
            Source::Host,
            checkpoint.version,
            &next_progress,
            &updated_batch,
            None,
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
