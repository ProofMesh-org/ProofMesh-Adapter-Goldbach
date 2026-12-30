use super::{matches_task, record_block, updated_block, AdapterRuntime, RuntimeError};
use crate::cutover_store::{CachedGap, SyncCheckpoint};
use crate::gateway_catalogue::{self, DeskSnapshot, ReadError};
use crate::goldbach_gap::public_gap;
use crate::goldbach_sync::{ExternalState, FullCursor, Source, Tier, Update};
use crate::http_client::{GatewayBridge, NewWorkRequest, TransportError};
use serde_json::{json, Map, Value};

impl AdapterRuntime {
    pub(super) async fn run_full_sync(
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
}
