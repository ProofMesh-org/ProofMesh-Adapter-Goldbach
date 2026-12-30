use super::{AdapterRuntime, RuntimeError};
use crate::reflux_congestion::{self, CongestionSnapshot, TaskCongestionInput};
use crate::runtime::work_track_id;
use serde_json::Value;
use std::collections::BTreeMap;

impl AdapterRuntime {
    /// Evaluate reflux congestion against ProofMesh `/api/v4/projects/{project}/work`
    /// and local `Adapter` submissions, persisting the snapshot to SQLite.
    pub async fn congestion_tick(&self, now: f64) -> Result<CongestionSnapshot, RuntimeError> {
        let (_lock, adapter) = self.lock_tick()?;
        let mut inputs = BTreeMap::new();
        let mut after: Option<String> = None;
        let max_pages = self.config.max_list_pages.max(1);
        let mut receipts = adapter.work_receipt_reader()?;
        let mut active = None;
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
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mut page_inputs = Vec::with_capacity(items.len());
            for item in items {
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                let status = item["status"].as_str().unwrap_or("OPEN");
                let completed = reflux_congestion::is_completed(status);
                let leaves_total = item["leaves_total"].as_i64().unwrap_or(1);
                let verified = completed
                    || (status == "SUBMITTED" && item["verification_status"] == "verified");
                let mut input = TaskCongestionInput {
                    task_status: status.to_string(),
                    leaves_total,
                    leaves_verified: item["leaves_verified"].as_i64().unwrap_or(if verified {
                        leaves_total
                    } else {
                        0
                    }),
                    is_goldbach_gap: crate::is_goldbach_gap_id(work_id),
                    pushback_started: false,
                    received: false,
                };
                let delivery_id = item["delivery_id"].as_str();
                let mut pending_track = None;
                if input.is_goldbach_gap && completed {
                    let (started, received) = active.get_or_insert_with(|| adapter.pushback_ids());
                    let track = work_track_id(&self.config.project_id, work_id);
                    input.received = received.matches(&track, delivery_id, work_id);
                    input.pushback_started =
                        input.received || started.matches(&track, delivery_id, work_id);
                    if !input.received {
                        pending_track = Some(track);
                    }
                }
                page_inputs.push((work_id, delivery_id, pending_track, input));
            }
            let mut pending = crate::adapter::WorkIds::default();
            for (work, delivery, track, _) in &page_inputs {
                if let Some(track) = track {
                    pending.tracks.insert(track.as_str());
                    pending.deliveries.insert(*work);
                    pending.deliveries.extend(*delivery);
                }
            }
            let received = receipts.page(&pending)?;
            for (work, delivery, track, mut input) in page_inputs {
                if track.is_some_and(|t| received.matches(&t, delivery, work)) {
                    input.received = true;
                    input.pushback_started = true;
                }
                inputs.insert(work.to_string(), input);
            }
            let next_after = page["next_after"].as_str().filter(|c| !c.is_empty());
            if items.is_empty() || next_after.is_none() || next_after == after.as_deref() {
                truncated = false;
                break;
            }
            after = next_after.map(str::to_string);
        }
        if truncated {
            eprintln!(
                "goldbach-adapter congestion list_work pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_work",
                max_pages,
            });
        }
        let previous = self.store.load_congestion_snapshot()?;
        let next = reflux_congestion::scan_snapshot(
            &previous,
            now,
            &inputs,
            self.config.congestion_threshold_secs,
        );
        self.store.save_congestion_snapshot(&next, now)?;
        Ok(next)
    }
}
