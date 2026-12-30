use super::delivery::{allows_root, TargetUse};
use super::{work_track_id, AdapterRuntime, RuntimeError};
use crate::adapter::{
    AdapterError, Disposition, Effect, EventEnvelope, GatewayEvent, GatewayFact, ProjectGrant,
    SubmissionStatus,
};
use crate::cutover_store::CutoverStore;
use serde_json::{json, Value};

impl AdapterRuntime {
    /// Poll `/api/v4/projects/{project}/deliveries`, ingest accepted root
    /// deliveries into `Adapter` using per-work tracks and stable SQLite-assigned
    /// event positions (idempotent & atomic across ticks), and perform
    /// recheck both the historical delivery and the work's current revision.
    pub async fn ingest_deliveries_tick(&mut self, now: u64) -> Result<Value, RuntimeError> {
        let (_lock, fresh) = self.lock_tick()?;
        if fresh.checkpoint_revision() != self.adapter.checkpoint_revision() {
            self.adapter = fresh;
        }
        let prior = self.adapter.clone();
        match self.ingest_deliveries_locked(now).await {
            Ok(out) => Ok(out),
            Err(err) => {
                self.adapter = prior;
                Err(err)
            }
        }
    }

    async fn ingest_deliveries_locked(&mut self, now: u64) -> Result<Value, RuntimeError> {
        let ts = now.max(self.adapter.updated_at_ms);
        let project_grant = self.adapter.projects.get(&self.config.project_id).cloned();
        let auth_version = project_grant
            .as_ref()
            .map(|g| g.authorization_version)
            .unwrap_or(1);
        let project_authorized = project_grant.as_ref().is_some_and(|g| g.authorized);

        let mut ingested = 0usize;
        let mut rechecked = 0usize;
        let mut after: Option<String> = None;
        let mut next_position = self
            .adapter
            .contiguous_position
            .max(self.store.max_event_position()?)
            .saturating_add(1)
            .max(1);
        let mut newly_assigned: Vec<(String, u64)> = Vec::new();
        let max_pages = self.config.max_list_pages.max(1);
        let mut truncated = true;

        for _ in 0..max_pages {
            let page = self
                .host
                .list_deliveries(&self.config.project_id, after.as_deref(), 50)
                .await?;
            let items = page
                .get("items")
                .or_else(|| page.get("deliveries"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if items.is_empty() {
                truncated = false;
                break;
            }
            let mut last_id = None;
            for item in &items {
                let Some(delivery_id) = item["delivery_id"].as_str() else {
                    continue;
                };
                last_id = Some(delivery_id.to_string());
                // Real ProofMesh `/api/v4/projects/{project}/deliveries` returns
                // `review_status` (`pending | accepted | needs_revision`).
                let review_status = item["review_status"].as_str().unwrap_or("");
                let kind = match review_status {
                    "accepted" => "delivery.accepted",
                    "retracted" | "withdrawn" => "delivery.retracted",
                    _ => continue,
                };
                let root = allows_root(item);
                if kind == "delivery.accepted"
                    && (!project_authorized
                        || !root
                        || item["project_id"].as_str() != Some(self.config.project_id.as_str())
                        || item["is_current"].as_bool() != Some(true))
                {
                    continue;
                }
                let work_id = item["work_id"].as_str().filter(|s| !s.trim().is_empty());
                let Some(work_id) = work_id else {
                    continue;
                };
                let track_id = work_track_id(&self.config.project_id, work_id);
                if let Some(existing) = self.adapter.projects.get(&track_id) {
                    // Never overwrite an existing track grant here: it may be
                    // an independent revocation. A parent-version mismatch is
                    // not a valid grant for this new event, so leave its event
                    // position unassigned until an explicit track grant exists.
                    if !existing.authorized || existing.authorization_version != auth_version {
                        continue;
                    }
                } else {
                    self.adapter.authorize_project(
                        &self.writer,
                        ProjectGrant {
                            project_id: track_id.clone(),
                            authorization_version: auth_version,
                            authorized: project_authorized,
                        },
                        ts,
                    )?;
                }

                let merge_version = item["version"].as_u64().unwrap_or(0);
                let source_sha256 = item["content_sha256"]
                    .as_str()
                    .or_else(|| item["source_sha256"].as_str())
                    .unwrap_or("")
                    .to_string();
                let evidence_level = item["evidence_level"].as_str().unwrap_or("").to_string();
                let event_id = format!("ev:{delivery_id}:{merge_version}:{kind}");

                let (position, is_new_pos) = match self.store.event_position(&event_id)? {
                    Some(existing_pos) => (existing_pos, false),
                    None => (next_position, true),
                };

                // Real v4 list rows have no root flag. Resolve the gap binding
                // before a new accepted event can advance this track's version.
                if is_new_pos
                    && kind == "delivery.accepted"
                    && evidence_level == "l2_merged"
                    && self
                        .current_gap_work(work_id, delivery_id, merge_version)
                        .await?
                        .is_none()
                {
                    continue;
                }

                // Authorization changes must not mutate the fingerprint of a
                // previously persisted event. Send eligibility uses today's grant.
                let event_grant = if !is_new_pos && kind == "delivery.accepted" {
                    let key = crate::adapter::submission_key(&track_id, delivery_id, merge_version);
                    self.adapter
                        .submission_authorization_version(&key)?
                        .unwrap_or(auth_version)
                } else {
                    auth_version
                };
                let envelope = EventEnvelope {
                    position,
                    event: GatewayEvent {
                        schema_version: 1,
                        event_id: event_id.clone(),
                        project_id: track_id,
                        delivery_id: delivery_id.to_string(),
                        kind: kind.to_string(),
                        root,
                        evidence_level,
                        merge_version,
                        source_sha256,
                        authorization_version: event_grant,
                    },
                };
                match self.adapter.ingest_from_feed(&self.writer, envelope, ts) {
                    Ok(receipt) => {
                        if !receipt.deduplicated {
                            if is_new_pos {
                                newly_assigned.push((event_id, position));
                                next_position = position.saturating_add(1);
                            }
                            if matches!(receipt.disposition, Disposition::NeedsRecheck { .. }) {
                                ingested += 1;
                            }
                        }
                    }
                    Err(AdapterError::PositionCollision(_)) => {
                        next_position = next_position.saturating_add(1);
                    }
                    Err(AdapterError::InvalidEvent(_)) => {}
                    Err(err) => return Err(RuntimeError::Adapter(err)),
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
                "goldbach-adapter ingest list_deliveries pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_deliveries",
                max_pages,
            });
        }

        // A grant belongs to the original event. Never silently re-sign it
        // under a new epoch, even when the list no longer includes this row.
        for sub in self.adapter.submissions.values_mut() {
            if matches!(
                sub.status,
                SubmissionStatus::AwaitingRecheck
                    | SubmissionStatus::Pending
                    | SubmissionStatus::RetryScheduled
            ) && (!project_authorized || sub.authorization_version != auth_version)
            {
                sub.status = SubmissionStatus::Paused;
                sub.updated_at_ms = ts;
                self.adapter.updated_at_ms = ts;
                sub.last_error = Some("project_authorization_changed".into());
            } else if sub.status == SubmissionStatus::Paused
                && project_authorized
                && sub.authorization_version == auth_version
                && self
                    .adapter
                    .projects
                    .get(&sub.project_id)
                    .is_some_and(|track| {
                        track.authorized && track.authorization_version == auth_version
                    })
            {
                // Revocation skips accepted list rows, so the track grant may
                // never have changed. Recheck even if the row has paged out.
                sub.status = SubmissionStatus::AwaitingRecheck;
                sub.updated_at_ms = ts;
                self.adapter.updated_at_ms = ts;
                sub.last_error = None;
            }
        }

        let awaiting: Vec<String> = self
            .adapter
            .submissions
            .values()
            .filter(|s| s.status == SubmissionStatus::AwaitingRecheck)
            .map(|s| s.key.clone())
            .collect();

        for key in awaiting {
            let Some(candidate) = self.build_dispatch_target(&key, TargetUse::Submit).await? else {
                continue;
            };
            let target = candidate.target;
            let effect = self.adapter.record_fact_with_production_jitter(
                &self.writer,
                GatewayFact::RecheckConfirmed {
                    key,
                    delivery_id: target.delivery_id,
                    merge_version: target.merge_version,
                    source_sha256: target.source_sha256,
                },
                ts,
            )?;
            if matches!(effect, Effect::GatewaySendReady { .. }) {
                rechecked += 1;
            }
        }

        // Persist Adapter checkpoint/receipts and `ingested_events` atomically in
        // a single SQLite `BEGIN IMMEDIATE` transaction so crashes can never wedge
        // event positions with `EventIdConflict`.
        self.adapter
            .persist_with(&self.writer, &self.config.db_path, |tx| {
                CutoverStore::record_event_positions_in_tx(tx, &newly_assigned)?;
                Ok(())
            })?;
        Ok(json!({
            "ingested": ingested,
            "rechecked": rechecked,
            "tracked_submissions": self.adapter.submissions.len()
        }))
    }
}
