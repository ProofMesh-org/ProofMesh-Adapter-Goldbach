//! Planner-only, read-only task gateway. Source never enters the SQLite ledger.
//! Re-read the Host projection before each send; recovery queries need only the
//! pinned desk, task, and content identity, even after a task was closed.
use super::*;
use crate::goldbach_sync::{Detail, ExternalState};

fn enabled(detail: &Value) -> bool {
    matches!(
        detail["mode"].as_str(),
        Some("before_submit" | "on_progress")
    ) && detail["submit_format"] == "source"
        && detail["account"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
}

impl AdapterRuntime {
    pub(super) async fn task_page(&self) -> Result<Value, RuntimeError> {
        let plan = self.host.task_gateway(None).await?;
        if !enabled(&plan) {
            return Ok(json!({"items":[]}));
        }
        let candidates = plan["preflight_candidates"].as_array().ok_or_else(|| {
            RuntimeError::Catalogue("Host does not expose preflight_candidates".into())
        })?;
        let mut items = Vec::new();
        let cache = self.store.load_catalogue_cache()?;
        for id in candidates.iter().filter_map(Value::as_str) {
            let Some(gap) = cache.get(id) else { continue };
            if !gap.listed || !self.config.problems().contains(&gap.problem.as_str()) {
                continue;
            }
            let delivery = format!("merged:{}:{id}", gap.problem);
            if self
                .adapter
                .submissions
                .values()
                .any(|s| s.delivery_id == delivery && s.status == SubmissionStatus::Reconciled)
            {
                continue;
            }
            let detail = self.task_detail(&delivery).await?;
            if detail["review_status"] == "accepted" {
                items.push(detail);
            }
        }
        Ok(json!({"items":items}))
    }

    pub(super) async fn task_detail(&self, delivery: &str) -> Result<Value, RuntimeError> {
        let Some((desk, id)) = delivery
            .strip_prefix("merged:")
            .and_then(|d| d.split_once(':'))
        else {
            return Ok(Value::Null);
        };
        if !self.config.problems().contains(&desk) || !crate::is_goldbach_gap_id(id) {
            return Ok(Value::Null);
        }
        let task = self.host.task_gateway(Some(id)).await?;
        if !enabled(&task)
            || task["task_id"] != id
            || task["backend"] != "lean"
            || task["status"] != "PREFLIGHT_PASSED"
            || task["catalogue_paused"] != false
            || task["dispatch_enabled"] != true
            || task["merge_version"].as_u64().unwrap_or(0) == 0
        {
            return Ok(Value::Null);
        }
        let Some(source) = task["source"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && s.len() <= 2 * 1024 * 1024)
        else {
            return Ok(Value::Null);
        };
        // Same evidence gate as the operator's source-format gateway. Never
        // promote a node verification, a mere merge, or a KProof-only task.
        let sha = format!("{:x}", Sha256::digest(source.as_bytes()));
        Ok(json!({"delivery_id":delivery,"work_id":id,"root":true,
            "review_status":"accepted","evidence_level":"preflight_passed",
            "version":task["merge_version"],"content":source,"content_sha256":sha,
            "account":task["account"],"model":"unknown","harness":"other","module":task["module_name"],"statement":task["frozen_statement"],
            "imports":task["imports"]}))
    }

    pub(super) async fn check_task_for_send(
        &self,
        desk: &str,
        id: &str,
        task: &Value,
    ) -> Result<bool, RuntimeError> {
        let cache = self.store.load_catalogue_cache()?;
        if !cache.get(id).is_some_and(|g| g.listed && g.problem == desk) {
            return Ok(false);
        }
        let raw = self.site.fetch_desk_task(desk, id).await?;
        let Some(detail) = Detail::parse(id, &raw) else {
            return Ok(false);
        };
        let imports = |v: &Value| {
            serde_json::from_value::<std::collections::BTreeSet<String>>(v.clone()).ok()
        };
        let (Some(mut host), Some(mut upstream)) =
            (imports(&task["imports"]), imports(&raw["imports"]))
        else {
            return Ok(false);
        };
        // Official templates include Mathlib, older imports sometimes omit it.
        host.insert("Mathlib".into());
        upstream.insert("Mathlib".into());
        Ok(detail.state == ExternalState::Open
            && task["statement"] == detail.statement
            && task["module"] == detail.module
            && host == upstream)
    }
}
