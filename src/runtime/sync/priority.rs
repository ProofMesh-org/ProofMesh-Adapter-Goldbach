use super::{matches_task, record_block, updated_block, AdapterRuntime, RuntimeError, HOST_WORK};
use crate::cutover_store::SyncCheckpoint;
use crate::goldbach_gap::public_gap;
use crate::goldbach_sync::{ExternalState, Source, Tier, Update};
use crate::http_client::TransportError;
use serde_json::{json, Value};

impl AdapterRuntime {
    pub(super) async fn run_priority_sync(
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
                    .filter(|(_, g)| {
                        g.needs_priority_check()
                            && g.problem == **slug
                            && (self.config.v4_static_mirror || g.metadata[HOST_WORK] != false)
                    })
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
                        // A site response cannot change local Host membership.
                        metadata.insert(HOST_WORK.into(), entry.metadata[HOST_WORK].clone());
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
}
