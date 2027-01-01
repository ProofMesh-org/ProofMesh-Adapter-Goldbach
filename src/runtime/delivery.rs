//! Eligibility for a fresh gateway send, and identity checks for recovery.

use super::{work_track_id, AdapterRuntime, RuntimeError};
use crate::adapter::{DispatchBinding, DispatchGuardPhase, Submission};
use crate::http_client::{DispatchTarget, TransportError};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(PartialEq, Eq)]
pub(super) struct SubmitCandidate {
    pub target: DispatchTarget,
    pub lease_epoch: u64,
    pub manifest_version: String,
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

impl DispatchTarget {
    pub(super) fn desk_or<'a>(&'a self, default: &'a str) -> &'a str {
        self.binding.as_ref().map_or(default, |(desk, _)| desk)
    }
}

impl AdapterRuntime {
    /// Only for failures known to precede the gateway submit. Preserve the
    /// Acquiring checkpoint until the Host confirms release, so a crash or
    /// lost response replays only release and restores the original budget.
    pub(super) async fn rollback_unsent_dispatch(
        &mut self,
        mut before: Submission,
        local_reason: Option<&'static str>,
        ts: u64,
    ) -> Result<(), RuntimeError> {
        if let Some(reason) = local_reason {
            before.last_error = Some(reason.into());
            before.updated_at_ms = ts;
            let current = self.adapter.submissions.get_mut(&before.key).unwrap();
            // Lock preparation failed during Acquiring or the bridge
            // confirmed that no submit started after recording Sending.
            current.dispatch_guard_phase = Some(DispatchGuardPhase::Acquiring);
            current.last_error = before.last_error.clone();
            self.adapter.persist(&self.writer, &self.config.db_path)?;
        }
        let current = &self.adapter.submissions[&before.key];
        let id = current
            .dispatch_guard_id
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        let work = current
            .dispatch_guard_work_id
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        if current.dispatch_guard_phase != Some(DispatchGuardPhase::Acquiring)
            || current.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
            || current.dispatch_guard_host_digest.as_deref()
                != Some(&self.guard_environment_digest())
        {
            return Err(RuntimeError::DispatchLock);
        }
        if self
            .host
            .release_dispatch_guard(&self.config.project_id, work, id)
            .await
            .is_err()
        {
            return Ok(());
        }
        self.adapter.submissions.insert(before.key.clone(), before);
        self.adapter.persist(&self.writer, &self.config.db_path)?;
        Ok(())
    }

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

    // Never reconstruct an in-flight lease from today's catalogue or account.
    // A legacy committed receipt can supply its desk for metadata-only queries.
    fn recovery_binding(sub: &Submission) -> Option<DispatchBinding> {
        if let Some(original) = &sub.dispatch_binding {
            return Some(original.clone());
        }
        let receipt = sub.official_receipt.as_ref()?;
        if receipt.desk.is_empty() {
            return None;
        }
        Some(if sub.dispatch_account.is_some() {
            DispatchBinding::Lease(receipt.desk.clone())
        } else {
            DispatchBinding::Single(receipt.desk.clone())
        })
    }

    async fn matching_delivery(
        &self,
        sub: &Submission,
    ) -> Result<Option<(String, Value)>, RuntimeError> {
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

        Ok(Some((task_id.to_owned(), detail)))
    }

    // Fresh sends always carry the v4 generation required to acquire a guard.
    pub(super) async fn submit_candidate(
        &self,
        key: &str,
    ) -> Result<Option<SubmitCandidate>, RuntimeError> {
        let Some(sub) = self.adapter.submissions.get(key) else {
            return Ok(None);
        };
        // A track grant is cached at ingest. A standalone dispatch or retry
        // may run after the parent project grant was revoked or rotated.
        if !self
            .adapter
            .projects
            .get(&self.config.project_id)
            .is_some_and(|grant| {
                grant.authorized && grant.authorization_version == sub.authorization_version
            })
        {
            return Ok(None);
        }
        let Some((task_id, detail)) = self.matching_delivery(sub).await? else {
            return Ok(None);
        };
        let content = detail["content"].as_str().unwrap_or_default();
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
            .current_gap_work(&task_id, &sub.delivery_id, sub.merge_version)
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
            || detail["lease_epoch"] != epoch
            || detail["manifest_version"] != manifest
            || !meets_verification_policy(&work, &detail)
        {
            return Ok(None);
        }

        let problems = self.config.problems();
        let cached = self.store.dispatch_problem(&task_id)?;
        // Legacy single-desk work may be uncached, but an explicit delisting
        // blocks fresh sends on every desk.
        if cached
            .as_ref()
            .is_some_and(|(problem, listed)| !*listed || !problems.contains(&problem.as_str()))
        {
            return Ok(None);
        }
        let binding = if problems == ["goldbach"] {
            None
        } else {
            let Some((problem, true)) = cached else {
                return Ok(None);
            };
            let Some(account) = self
                .config
                .goldbach_account
                .as_deref()
                .map(str::trim)
                .filter(|a| !a.is_empty())
            else {
                return Ok(None);
            };
            Some((problem, account.to_owned()))
        };
        // Sync writes the CLI problem slug, which can differ from the
        // settlement desk alias in a single-desk deployment.
        let problem = binding
            .as_ref()
            .map_or("goldbach", |(desk, _)| desk.as_str());
        // A retry cannot move to another problem, even when the Host
        // omits it or the catalogue and checkout have since changed.
        let same_problem = match &sub.dispatch_binding {
            Some(DispatchBinding::Lease(saved)) => saved == problem,
            Some(DispatchBinding::Single(saved)) => {
                problem == "goldbach" && saved == &self.config.desk
            }
            None => sub.dispatch_account.is_none(),
        };
        if !same_problem || work["spec"].get("problem").is_some_and(|p| p != problem) {
            return Ok(None);
        }
        Ok(Some(SubmitCandidate {
            target: self.dispatch_target(sub, task_id, &detail, binding)?,
            lease_epoch: epoch,
            manifest_version: manifest.to_owned(),
        }))
    }

    // Historical queries never need a current work generation or a fresh guard.
    pub(super) async fn reconciliation_target(
        &self,
        key: &str,
    ) -> Result<Option<DispatchTarget>, RuntimeError> {
        let Some(sub) = self.adapter.submissions.get(key) else {
            return Ok(None);
        };
        let Some((task_id, detail)) = self.matching_delivery(sub).await? else {
            return Ok(None);
        };
        let binding = match Self::recovery_binding(sub) {
            Some(DispatchBinding::Single(desk))
                if desk == self.config.desk && sub.dispatch_account.is_none() =>
            {
                None
            }
            Some(DispatchBinding::Lease(desk)) if !desk.is_empty() => {
                let Some(account) = sub
                    .dispatch_account
                    .as_deref()
                    .map(str::trim)
                    .filter(|a| !a.is_empty())
                else {
                    return Ok(None);
                };
                Some((desk, account.to_owned()))
            }
            _ => return Ok(None),
        };
        self.dispatch_target(sub, task_id, &detail, binding)
            .map(Some)
    }

    fn dispatch_target(
        &self,
        sub: &Submission,
        task_id: String,
        detail: &Value,
        binding: Option<(String, String)>,
    ) -> Result<DispatchTarget, RuntimeError> {
        let content = detail["content"].as_str().unwrap_or_default().to_owned();
        let model = detail["model"]
            .as_str()
            .unwrap_or("proofmesh-adapter")
            .to_string();
        let harness = detail["harness"]
            .as_str()
            .unwrap_or("proofmesh-v4")
            .to_string();
        let desk = binding.as_ref().map_or(&self.config.desk, |(desk, _)| desk);
        let previous_receipt_ids =
            self.adapter
                .prior_receipts_on_desk(&sub.project_id, &sub.key, desk)?;
        Ok(DispatchTarget {
            binding,
            previous_receipt_ids,
            submission_key: sub.key.clone(),
            task_id,
            delivery_id: sub.delivery_id.clone(),
            merge_version: sub.merge_version,
            source_sha256: sub.source_sha256.clone(),
            content,
            model,
            harness,
        })
    }
}
