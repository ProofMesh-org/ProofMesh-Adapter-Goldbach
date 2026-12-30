use super::{AdapterRuntime, RuntimeError};
use crate::cutover_store::StoreError;
use crate::goldbach_report::Roster;
use crate::http_client::MAX_REPORT_REQUEST_BYTES;
use crate::problem_pass::{equal_shares, uid_members_for_body};
use std::collections::BTreeSet;

impl AdapterRuntime {
    /// Fetch the project's linked-GitHub member roster from ProofMesh Host
    /// `GET /api/v4/projects/{project}/roster` and persist it into local SQLite
    /// `cluster_roster` when non-empty. Never wipes an existing local roster on
    /// transport error or empty response; falls back to the cached SQLite roster.
    pub(in crate::runtime) async fn sync_roster_from_host(&self) -> Result<Roster, RuntimeError> {
        let roster = self.capture_roster().await?;
        if roster.is_empty() {
            return Ok(self.store.load_roster()?);
        }
        Ok(roster)
    }

    /// For new awards an authoritative empty roster requires approval. Only
    /// a failed read permits the last known roster as a fallback.
    pub(in crate::runtime) async fn capture_roster(&self) -> Result<Roster, RuntimeError> {
        match self.host.configured_roster(&self.config).await {
            Ok(live) => {
                if !live.is_empty() {
                    self.store.save_roster(&live)?;
                }
                return Ok(live);
            }
            Err(err) => {
                eprintln!(
                    "goldbach-adapter roster sync failed for {}: {err}",
                    self.config.project_id
                );
            }
        }
        Ok(self.store.load_roster()?)
    }

    /// Approve one historical equal split. Only explicitly named bindings count.
    /// Never use later balances or cached bindings, and never POST from this command.
    pub async fn approve_roster(
        &self,
        desk: &str,
        receipt: &str,
        members: &[(String, u64)],
        now: f64,
    ) -> Result<(), RuntimeError> {
        let (_lock, _) = self.lock_tick()?;
        if members.is_empty() {
            return Err(StoreError::Query("historical roster is empty".into()).into());
        }
        let pass = self
            .store
            .load_staged_pass(desk, receipt)?
            .ok_or_else(|| StoreError::NotFound("staged pass".into()))?;
        if !pass.needs_roster_approval() {
            return Err(StoreError::Conflict("pass is not awaiting roster approval".into()).into());
        }

        let mut live = self.host.configured_roster(&self.config).await?;
        let mut approved = Roster::new();
        let mut uids = BTreeSet::new();
        for (member, uid) in members {
            let binding = live
                .remove(member)
                .filter(|(actual, _)| actual == uid && uids.insert(*uid))
                .ok_or_else(|| {
                    StoreError::Conflict("duplicate or unmatched roster binding".into())
                })?;
            approved.insert(member.clone(), binding);
        }
        if live.values().any(|(uid, _)| uids.contains(uid)) {
            return Err(StoreError::Conflict("ambiguous roster UID".into()).into());
        }

        self.store
            .update_staged_pass(desk, receipt, pass.row_version, now, |item| {
                if item.desk.as_deref() != Some(desk)
                    || item.receipt_key != receipt
                    || !item.needs_roster_approval()
                {
                    return Err(StoreError::Conflict("pass changed before approval".into()));
                }
                item.ratio_vector = equal_shares(&approved);
                let payload = item
                    .distribution_payload(&approved)
                    .filter(|p| {
                        item.reportable()
                            && p.run_id > 0
                            && p.version > 0
                            && p.members.len() == approved.len()
                    })
                    .ok_or_else(|| {
                        StoreError::Query("incomplete or invalid distribution".into())
                    })?;
                let body = serde_json::to_string(&payload)?;
                if body.len() > MAX_REPORT_REQUEST_BYTES {
                    return Err(StoreError::Query("distribution too large".into()));
                }
                let mapping = uid_members_for_body(&body, &approved)
                    .ok_or_else(|| StoreError::Conflict("missing approved UID".into()))?;
                item.frozen_request_body = Some(body);
                item.frozen_uid_members = Some(mapping);
                Ok(())
            })?
            .ok_or_else(|| StoreError::NotFound("staged pass".into()))?;
        Ok(())
    }
}
