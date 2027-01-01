use super::super::{matches_task, record_block, updated_block, HOST_WORK};
use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::CachedGap;
use crate::gateway_catalogue::CatalogueItem;
use crate::goldbach_gap::public_gap;
use crate::goldbach_sync::ExternalState;
use crate::http_client::{NewWorkRequest, TransportError};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct Scan {
    // History prevents re-imports, but only a current Host item needs polling.
    pub(super) known_imported: BTreeSet<String>,
    pub(super) host_work: BTreeSet<String>,
    pub(super) completed: Map<String, Value>,
    pub(super) cached_batch: Vec<CachedGap>,
    pub(super) imported: usize,
    pub(super) fetch_errors: u64,
    pub(super) parse_errors: u64,
}

pub(super) enum ScanStep {
    Complete,
    RateLimited { retry_after_secs: f64 },
}

impl Scan {
    pub(super) async fn process_item(
        &mut self,
        runtime: &AdapterRuntime,
        task_id: &str,
        item: &CatalogueItem,
        cached: &BTreeMap<String, CachedGap>,
        now: f64,
    ) -> Result<ScanStep, RuntimeError> {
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
        // Existing import budgets are limits, never consent to create v4 work.
        let known = self.known_imported.contains(task_id);
        let import_candidate =
            runtime.config.v4_static_mirror && !known && self.imported < runtime.config.import_max;
        let want_detail = catalogue_open
            && import_candidate
            && effective_points.is_none_or(|p| p >= runtime.config.import_min_points);
        let has_full_gap = raw_gap
            .as_ref()
            .is_some_and(|g| g["statement"].as_str().is_some_and(|s| !s.is_empty()));
        if !has_full_gap && want_detail {
            match runtime.site.fetch_desk_task(&item.problem, task_id).await {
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
                Ok(_) => self.fetch_errors = self.fetch_errors.saturating_add(1),
                Err(TransportError::RateLimited { retry_after_secs }) => {
                    return Ok(ScanStep::RateLimited { retry_after_secs });
                }
                Err(err) => {
                    self.fetch_errors = self.fetch_errors.saturating_add(1);
                    if self.fetch_errors <= 5 {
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
        effective_metadata[HOST_WORK] = json!(self.host_work.contains(task_id));
        let can_import = listed
            && import_candidate
            && effective_points.unwrap_or(0) >= runtime.config.import_min_points;
        let validated_gap = match raw_gap.as_ref() {
            Some(g) => match public_gap(g) {
                Ok(parsed) => Some(parsed),
                Err(err) => {
                    if can_import {
                        self.parse_errors = self.parse_errors.saturating_add(1);
                        if self.parse_errors <= 5 {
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
            .filter(|g| g["id"].as_str() == Some(task_id))
            .unwrap_or_else(|| json!({"id": task_id}));
        self.completed.insert(
            task_id.to_owned(),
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
        if can_import {
            if let Some(gap) = validated_gap.as_ref() {
                let req = NewWorkRequest {
                    work_id: gap.task_id.clone(),
                    bench_id: runtime.config.bench_id.clone(),
                    manifest_version: runtime.config.manifest_version.clone(),
                    kind: runtime.config.work_kind.clone(),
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
                runtime
                    .host
                    .create_work(&runtime.config.project_id, &req)
                    .await?;
                runtime.store.record_imported_work(
                    &gap.task_id,
                    &runtime.config.project_id,
                    &gap.task_id,
                    now,
                )?;
                // An operator can disable the mirror immediately after this tick.
                effective_metadata[HOST_WORK] = json!(true);
                self.known_imported.insert(gap.task_id.clone());
                self.imported += 1;
            }
        }
        self.cached_batch.push(CachedGap {
            task_id: task_id.to_owned(),
            problem: item.problem.clone(),
            revision: item.revision.clone(),
            listed,
            points: effective_points,
            readiness: effective_readiness,
            gap: validated_gap,
            metadata: effective_metadata,
            updated_at: now,
        });
        Ok(ScanStep::Complete)
    }
}
