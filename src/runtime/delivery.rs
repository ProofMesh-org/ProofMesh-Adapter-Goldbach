//! Eligibility for a fresh gateway send, and identity checks for recovery.

use super::{work_track_id, AdapterRuntime, RuntimeError};
use crate::http_client::{DispatchTarget, TransportError};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(PartialEq, Eq)]
pub(super) struct CheckedTarget {
    pub target: DispatchTarget,
    pub(super) generation: Option<(u64, String)>,
}

pub(super) enum TargetUse {
    Submit,
    Reconcile,
}

// v4 does not supply a root flag. Its imported gap identity is checked against
// the current work spec before sending. Never override an explicit rejection.
pub(super) fn allows_root(item: &Value) -> bool {
    item.get("root")
        .is_none_or(|root| root.as_bool() == Some(true))
}

// A client-provided evidence level does not stand in for an automatic
// verification result. Manual-only kinds keep their existing review policy.
fn meets_verification_policy(work: &Value, detail: &Value) -> bool {
    let Some(kind) = detail["kind"].as_str() else {
        return false;
    };
    let Some(policy) = work["manifest"]["delivery_kinds"][kind].as_object() else {
        return false;
    };
    !policy.contains_key("auto_verify_capability")
        || (detail["verification_status"] == "verified"
            && work["verification_status"] == "verified")
}

impl AdapterRuntime {
    // GET delivery is historical. GET work identifies the current delivery
    // and binds it to the root gap created by sync_tick.
    pub(super) async fn current_gap_work(
        &self,
        task_id: &str,
        delivery_id: &str,
        version: u64,
    ) -> Result<Option<Value>, RuntimeError> {
        let work = match self.host.get_work(&self.config.project_id, task_id).await {
            Ok(value) => value,
            Err(TransportError::HttpStatus { status: 404, .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let current = work["project_id"].as_str() == Some(self.config.project_id.as_str())
            && work["work_id"].as_str() == Some(task_id)
            && work["work_version"].as_u64() == Some(version)
            && work["delivery_id"].as_str() == Some(delivery_id)
            && work["status"] == "ACCEPTED"
            && work["enabled"] == true
            && work["spec"]["task_id"].as_str() == Some(task_id)
            && work["bench_id"].as_str() == Some(self.config.bench_id.as_str())
            && work["kind"].as_str() == Some(self.config.work_kind.as_str());
        Ok(current.then_some(work))
    }

    pub(super) async fn build_dispatch_target(
        &self,
        key: &str,
        usage: TargetUse,
    ) -> Result<Option<CheckedTarget>, RuntimeError> {
        let Some(sub) = self.adapter.submissions.get(key) else {
            return Ok(None);
        };
        // A track grant is cached at ingest. A standalone dispatch or retry
        // may run after the parent project grant was revoked or rotated.
        if matches!(usage, TargetUse::Submit)
            && !self
                .adapter
                .projects
                .get(&self.config.project_id)
                .is_some_and(|grant| {
                    grant.authorized && grant.authorization_version == sub.authorization_version
                })
        {
            return Ok(None);
        }
        let previous_receipt_ids = self
            .adapter
            .prior_receipt_ids_for_track(&sub.project_id, &sub.key)?;
        if self.config.task_gateway {
            let Some((desk, id)) = sub
                .delivery_id
                .strip_prefix("merged:")
                .and_then(|v| v.split_once(':'))
            else {
                return Ok(None);
            };
            let (binding, content, model, harness) = if matches!(usage, TargetUse::Reconcile) {
                let account = match sub
                    .dispatch_account
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    Some(acc) => acc.to_owned(),
                    None => {
                        let from_detail = self
                            .task_detail(&sub.delivery_id)
                            .await
                            .ok()
                            .and_then(|t| {
                                t["account"]
                                    .as_str()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_owned)
                            });
                        let Some(acc) = from_detail.or_else(|| {
                            self.config
                                .goldbach_account
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                        }) else {
                            return Ok(None);
                        };
                        acc
                    }
                };
                (
                    Some((desk.to_string(), account)),
                    String::new(),
                    "unknown".to_string(),
                    "other".to_string(),
                )
            } else {
                let task = self.task_detail(&sub.delivery_id).await?;
                if task["version"] != sub.merge_version
                    || task["content_sha256"] != sub.source_sha256
                    || !self.check_task_for_send(desk, id, &task).await?
                {
                    return Ok(None);
                }
                let Some(account) = task["account"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                else {
                    return Ok(None);
                };
                (
                    Some((desk.to_string(), account)),
                    task["content"].as_str().unwrap_or("").to_string(),
                    task["model"].as_str().unwrap_or("unknown").to_string(),
                    task["harness"].as_str().unwrap_or("other").to_string(),
                )
            };
            return Ok(Some(CheckedTarget {
                generation: None,
                target: DispatchTarget {
                    binding,
                    allow_claim: true,
                    previous_receipt_ids,
                    submission_key: sub.key.clone(),
                    task_id: id.to_string(),
                    delivery_id: sub.delivery_id.clone(),
                    merge_version: sub.merge_version,
                    source_sha256: sub.source_sha256.clone(),
                    content,
                    model,
                    harness,
                },
            }));
        }
        let detail = match self
            .host
            .get_delivery(&self.config.project_id, &sub.delivery_id)
            .await
        {
            Ok(value) => value,
            Err(TransportError::HttpStatus { status: 404, .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let Some(task_id) = detail["work_id"].as_str().filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        let content = detail["content"].as_str().unwrap_or_default();
        let Some(content_sha) = detail["content_sha256"].as_str() else {
            return Ok(None);
        };
        // A past send still needs reconciliation even if the work was revised
        // or withdrawn. Pin its immutable identity before invoking either path.
        let track_id = work_track_id(&self.config.project_id, task_id);
        let stable_match = detail["project_id"].as_str() == Some(self.config.project_id.as_str())
            && detail["delivery_id"].as_str() == Some(sub.delivery_id.as_str())
            && track_id == sub.project_id
            && content_sha == sub.source_sha256
            && detail["version"].as_u64() == Some(sub.merge_version);
        if !stable_match {
            return Ok(None);
        }

        let mut generation = None;
        if matches!(usage, TargetUse::Submit) {
            if !allows_root(&detail)
                || detail
                    .get("is_current")
                    .is_some_and(|flag| flag.as_bool() != Some(true))
                || detail["review_status"].as_str() != Some("accepted")
                || detail["evidence_level"].as_str() != Some("l2_merged")
                || content.trim().is_empty()
                || format!("{:x}", Sha256::digest(content.as_bytes())) != sub.source_sha256
            {
                return Ok(None);
            }
            let Some(work) = self
                .current_gap_work(task_id, &sub.delivery_id, sub.merge_version)
                .await?
            else {
                return Ok(None);
            };
            let (Some(epoch), Some(manifest)) = (
                work["lease_epoch"].as_u64(),
                work["manifest_version"].as_str(),
            ) else {
                return Ok(None);
            };
            if manifest.is_empty()
                || content_sha != sub.source_sha256
                || detail["lease_epoch"] != epoch
                || detail["manifest_version"] != manifest
                || !meets_verification_policy(&work, &detail)
            {
                return Ok(None);
            }
            generation = Some((epoch, manifest.to_owned()));
        }

        let task_id = task_id.to_string();
        let content = content.to_string();
        let model = detail["model"]
            .as_str()
            .unwrap_or("proofmesh-adapter")
            .to_string();
        let harness = detail["harness"]
            .as_str()
            .unwrap_or("proofmesh-v4")
            .to_string();
        let mut binding = None;
        if self.config.problems() != ["goldbach"] {
            let cache = self.store.load_catalogue_cache()?;
            let Some(entry) = cache.get(&task_id) else {
                return Ok(None);
            };
            if matches!(usage, TargetUse::Submit)
                && (!entry.listed || !self.config.problems().contains(&entry.problem.as_str()))
            {
                return Ok(None);
            }
            let account = match usage {
                TargetUse::Submit => self.config.goldbach_account.clone(),
                TargetUse::Reconcile => sub
                    .dispatch_account
                    .clone()
                    .or_else(|| self.config.goldbach_account.clone()),
            };
            let Some(account) = account
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
            else {
                return Ok(None);
            };
            binding = Some((entry.problem.clone(), account));
        }
        Ok(Some(CheckedTarget {
            generation,
            target: DispatchTarget {
                binding,
                allow_claim: false,
                previous_receipt_ids,
                submission_key: sub.key.clone(),
                task_id,
                delivery_id: sub.delivery_id.clone(),
                merge_version: sub.merge_version,
                source_sha256: sub.source_sha256.clone(),
                content,
                model,
                harness,
            },
        }))
    }
}
