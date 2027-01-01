mod catalogue;
mod scan;

use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::SyncCheckpoint;
use crate::gateway_catalogue::{self, DeskSnapshot};
use crate::goldbach_sync::{FullCursor, Source, Tier, Update};
use crate::http_client::{GatewayBridge, TransportError};
use scan::{Scan, ScanStep};
use serde_json::{json, Value};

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

            let confirmed_rows = catalogue::confirm_rows(&active_rows).await?;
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
            // A saved prefix can include imports made before the operator
            // switched to monitor-only. Refresh every row under the new policy.
            .filter(|c| self.config.v4_static_mirror && c.snapshot == snapshot);
        let started_at = cursor.map_or(now, |c| c.started_at);
        let previous_history = self.store.load_catalogue_history()?;
        let merged =
            gateway_catalogue::merge(&desks, &known_imported, &previous_history, started_at)
                .map_err(|e| RuntimeError::Catalogue(e.to_string()))?;
        let cached = self.store.load_catalogue_cache()?;
        let mut scan = Scan {
            known_imported,
            host_work: existing_work,
            ..Scan::default()
        };
        if let Some(cursor) = cursor {
            // Host work can change even with an unchanged publication. Only
            // skip an exact, durable prefix of this ordered scan.
            if let Some(prefix) = self.store.load_catalogue_prefix()? {
                let before = merged.items.keys().take_while(|id| *id < &cursor.next_task);
                if merged.items.contains_key(&cursor.next_task)
                    && before.eq(prefix.keys())
                    && prefix.keys().all(|id| cached.contains_key(id))
                {
                    scan.completed = prefix;
                    scan.imported = cursor.imported;
                    scan.fetch_errors = cursor.fetch_errors;
                    scan.parse_errors = cursor.parse_errors;
                }
            }
        }

        scan.cached_batch = catalogue::withdrawals(&cached, &merged, &desks, now);
        let checked = merged.items.len() as u64;
        for (task_id, item) in merged.items.iter().skip(scan.completed.len()) {
            if let ScanStep::RateLimited { retry_after_secs } =
                scan.process_item(self, task_id, item, &cached, now).await?
            {
                checkpoint.progress.full_cursor = Some(FullCursor {
                    snapshot,
                    next_task: task_id.clone(),
                    started_at,
                    imported: scan.imported,
                    fetch_errors: scan.fetch_errors,
                    parse_errors: scan.parse_errors,
                });
                return self.defer_sync(
                    &checkpoint,
                    now + retry_after_secs,
                    &scan.cached_batch,
                    Some((&Value::Object(scan.completed), now)),
                );
            }
        }

        let Scan {
            completed,
            cached_batch,
            imported,
            fetch_errors,
            parse_errors,
            ..
        } = scan;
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
