use super::{AdapterRuntime, RuntimeError};
use crate::adapter::SubmissionStatus;
use crate::runtime::{work_track_id, DispatchLock};
use crate::task_breaker::{self, BreakerPassOutcome, TaskFailureFacts};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

impl AdapterRuntime {
    /// Derive `TaskFailureFacts` from real ProofMesh `/api/v4/projects/{project}/{work,deliveries}`
    /// and local adapter submissions, then evaluate and persist the breaker snapshot.
    pub async fn breaker_tick_from_host(
        &self,
        now: f64,
    ) -> Result<BreakerPassOutcome, RuntimeError> {
        let (lock, adapter) = self.lock_tick()?;
        let mut active_leases_by_work: BTreeMap<String, i64> = BTreeMap::new();
        let mut false_counts_by_work: BTreeMap<String, i64> = BTreeMap::new();
        let mut all_works: BTreeSet<String> = BTreeSet::new();
        let max_pages = self.config.max_list_pages.max(1);

        let mut after: Option<String> = None;
        let mut work_truncated = true;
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
                work_truncated = false;
                break;
            }
            let mut last_id = None;
            for item in &items {
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                last_id = Some(work_id.to_string());
                if !crate::is_goldbach_gap_id(work_id) {
                    continue;
                }
                all_works.insert(work_id.to_string());
                if item["status"].as_str() == Some("LEASED") {
                    let lease_churn = item["lease_epoch"].as_i64().unwrap_or(1).max(1);
                    let entry = active_leases_by_work
                        .entry(work_id.to_string())
                        .or_default();
                    *entry = entry.saturating_add(lease_churn);
                }
            }
            let has_next_cursor = page["next_after"].as_str().is_some_and(|c| !c.is_empty());
            let next_after = page["next_after"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .or(last_id);
            if !has_next_cursor || next_after == after {
                work_truncated = false;
                break;
            }
            after = next_after;
        }
        if work_truncated {
            eprintln!(
                "goldbach-adapter breaker list_work pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_work",
                max_pages,
            });
        }

        let mut del_after: Option<String> = None;
        let mut deliveries_truncated = true;
        for _ in 0..max_pages {
            let page = self
                .host
                .list_deliveries(&self.config.project_id, del_after.as_deref(), 50)
                .await?;
            let items = page
                .get("items")
                .or_else(|| page.get("deliveries"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if items.is_empty() {
                deliveries_truncated = false;
                break;
            }
            let mut last_id = None;
            for item in &items {
                let Some(delivery_id) = item["delivery_id"].as_str() else {
                    continue;
                };
                last_id = Some(delivery_id.to_string());
                let Some(work_id) = item["work_id"].as_str() else {
                    continue;
                };
                if !crate::is_goldbach_gap_id(work_id) {
                    continue;
                }
                all_works.insert(work_id.to_string());
                // Historical revisions count. Older Hosts omit the class, so
                // their revisions have no confirmed reason on this list.
                if item["project_id"].as_str() == Some(self.config.project_id.as_str())
                    && item["review_status"] == "needs_revision"
                    && item["review_failure_class"] == task_breaker::FALSE_CLASS
                {
                    *false_counts_by_work.entry(work_id.to_string()).or_default() += 1;
                }
            }
            let has_next_cursor = page["next_after"].as_str().is_some_and(|c| !c.is_empty());
            let next_after = page["next_after"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .or(last_id);
            if !has_next_cursor || next_after == del_after {
                deliveries_truncated = false;
                break;
            }
            del_after = next_after;
        }
        if deliveries_truncated {
            eprintln!(
                "goldbach-adapter breaker list_deliveries pagination truncated after {max_pages} pages (project={})",
                self.config.project_id
            );
            return Err(RuntimeError::PaginationTruncated {
                endpoint: "list_deliveries",
                max_pages,
            });
        }

        let stuck_by_work = self.store.stuck_pass_counts(&all_works)?;
        let mut facts = Vec::new();
        for work_id in all_works {
            let track = work_track_id(&self.config.project_id, &work_id);
            let sub_stuck = adapter
                .submissions
                .values()
                .filter(|s| {
                    s.project_id == track
                        && matches!(
                            s.status,
                            SubmissionStatus::FailedTerminal
                                | SubmissionStatus::UncertainAwaitingQuery
                                | SubmissionStatus::RetryScheduled
                        )
                })
                .count() as i64;
            let pass_stuck = stuck_by_work.get(&work_id).copied().unwrap_or(0);
            let false_count = false_counts_by_work.get(&work_id).copied().unwrap_or(0);
            let stuck_count = sub_stuck.saturating_add(pass_stuck);
            let active_leases = active_leases_by_work.get(&work_id).copied().unwrap_or(0);
            if false_count > 0 || stuck_count > 0 || active_leases > 0 {
                facts.push(TaskFailureFacts {
                    task_id: work_id,
                    false_count,
                    stuck_count,
                    active_leases,
                    reset_through: 0,
                });
            }
        }
        self.breaker_tick_locked(&lock, &facts, now)
    }

    /// Evaluate task breaker against `TaskFailureFacts` and persist snapshot to SQLite.
    pub fn breaker_tick(
        &self,
        facts: &[TaskFailureFacts],
        now: f64,
    ) -> Result<BreakerPassOutcome, RuntimeError> {
        let (lock, _) = self.lock_tick()?;
        self.breaker_tick_locked(&lock, facts, now)
    }

    fn breaker_tick_locked(
        &self,
        _lock: &DispatchLock,
        facts: &[TaskFailureFacts],
        now: f64,
    ) -> Result<BreakerPassOutcome, RuntimeError> {
        let previous = self.store.load_breaker_snapshot()?;
        let outcome = task_breaker::run_pass(
            &previous,
            facts,
            now,
            self.config.breaker_false_threshold,
            self.config.breaker_lease_threshold,
            self.config.breaker_auto_pause,
        );
        self.store.save_breaker_snapshot(&outcome.snapshot, now)?;
        Ok(outcome)
    }
}
