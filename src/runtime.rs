//! End-to-end cutover runtime wiring `Adapter` (SQLite submission state machine),
//! `CutoverStore` (SQLite sync/catalogue/settlement/ledger/snapshots),
//! `ProofMeshHostClient` (`/api/v4/projects`), `GoldbachSiteClient` (`/api/task`,
//! signed `/api/internal/proofmesh/distributions`), and `GatewayBridge`.

mod delivery;
mod settle;
mod sync;

use self::delivery::{allows_root, TargetUse};
use crate::adapter::{
    Adapter, AdapterError, Disposition, Effect, EventEnvelope, GatewayEvent, GatewayFact,
    ProjectGrant, SubmissionStatus, Writer,
};
use crate::config::{ConfigError, RuntimeConfig};
use crate::cutover_store::{CutoverStore, StoreError, SyncCheckpoint};
use crate::goldbach_sync::{Progress, Source};
use crate::http_client::{
    DispatchGuardRequest, DispatchTarget, GatewayBridge, GoldbachSiteClient, ProofMeshHostClient,
    QueryStatusOutcome, SubmitOutcome, TransportError,
};
use crate::problem_pass::{ratio_vector, StagedProblemPass};
use rusqlite::Connection;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::time::MissedTickBehavior;

pub const MAX_REPORT_ATTEMPTS: u32 = 10;

/// Stable `Adapter` stream-track identifier for one work item within a ProofMesh
/// project so independent gaps at `version = 1` never collide in `Adapter::final_versions`.
pub(crate) fn work_track_id(project_id: &str, work_id: &str) -> String {
    let candidate = format!("{project_id}:{work_id}");
    let valid = (1..=128).contains(&candidate.len())
        && candidate
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':' | b'.'));
    if valid {
        candidate
    } else {
        let digest = format!("{:x}", Sha256::digest(candidate.as_bytes()));
        format!("track:{}", &digest[..32])
    }
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("config error: {0}")]
    Config(#[from] ConfigError),
    #[error("adapter error: {0}")]
    Adapter(#[from] AdapterError),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    #[error("catalogue error: {0}")]
    Catalogue(String),
    #[error("dispatch lock failed")]
    DispatchLock,
    #[error("pagination truncated on {endpoint} after {max_pages} pages")]
    PaginationTruncated {
        endpoint: &'static str,
        max_pages: usize,
    },
}

/// Process-wide advisory lock for one adapter database. It remains held over
/// async network work so a second process cannot recover/release an in-flight
/// Host guard while the first process is still calling the gateway.
pub(crate) struct DispatchLock(Connection);

impl DispatchLock {
    pub(crate) fn acquire(db_path: &std::path::Path) -> io::Result<Self> {
        if let Some(parent) = db_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        // Resolve aliases (including a symlink at the database path) before
        // deriving the lock sidecar, so every spelling shares one lock.
        let path_meta = std::fs::symlink_metadata(db_path).ok();
        if path_meta
            .as_ref()
            .is_some_and(|meta| meta.file_type().is_symlink() && !db_path.exists())
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "database path is a dangling symlink",
            ));
        }
        let canonical_db_path = if db_path.exists() {
            std::fs::canonicalize(db_path)?
        } else {
            let parent = db_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            std::fs::canonicalize(parent)?.join(db_path.file_name().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "database path has no filename")
            })?)
        };
        let mut lock_os = canonical_db_path.into_os_string();
        lock_os.push(".dispatch-lock");
        let lock_path = std::path::PathBuf::from(lock_os);
        let lock_db =
            Connection::open(lock_path).map_err(|err| io::Error::other(err.to_string()))?;
        lock_db
            .busy_timeout(Duration::ZERO)
            .map_err(|err| io::Error::other(err.to_string()))?;
        // A sidecar SQLite write transaction is an OS-released, process-safe
        // mutex. Zero busy timeout makes concurrent runtimes fail closed without
        // blocking a Tokio worker thread.
        lock_db
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(|err| io::Error::other(err.to_string()))?;
        Ok(Self(lock_db))
    }
}

impl Drop for DispatchLock {
    fn drop(&mut self) {
        let _ = self.0.execute_batch("ROLLBACK");
    }
}

pub fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default()
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

pub struct AdapterRuntime {
    pub config: RuntimeConfig,
    pub writer: Writer,
    pub adapter: Adapter,
    pub store: CutoverStore,
    pub host: ProofMeshHostClient,
    pub site: GoldbachSiteClient,
}

impl AdapterRuntime {
    fn guard_environment_digest(&self) -> String {
        let identity = format!(
            "{}|{}|{}",
            self.host.identity_digest(),
            self.config.goldbach_site,
            self.config.desk
        );
        format!("{:x}", Sha256::digest(identity.as_bytes()))
    }
    pub fn open(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        config.validate()?;
        let _open_lock =
            DispatchLock::acquire(&config.db_path).map_err(|_| RuntimeError::DispatchLock)?;
        let writer = Writer::new(config.writer_id.clone(), config.writer_epoch)?;
        let store = CutoverStore::open(&config.db_path)?;
        let adapter = match Adapter::load(&config.db_path) {
            Ok(mut loaded) => {
                if loaded.writer != writer {
                    if writer.epoch > loaded.writer.epoch {
                        let current = loaded.writer.clone();
                        let ts = now_ms().max(loaded.updated_at_ms);
                        loaded.takeover(&current, writer.clone(), ts)?;
                        loaded.persist(&writer, &config.db_path)?;
                    } else {
                        return Err(RuntimeError::Adapter(AdapterError::Fenced));
                    }
                }
                loaded
            }
            Err(_) => {
                let mut fresh = Adapter::new(writer.id.clone(), writer.epoch)?;
                let ts = now_ms().max(1);
                fresh.authorize_project(
                    &writer,
                    ProjectGrant {
                        project_id: config.project_id.clone(),
                        authorization_version: 1,
                        authorized: true,
                    },
                    ts,
                )?;
                fresh.persist(&writer, &config.db_path)?;
                fresh
            }
        };
        let host = ProofMeshHostClient::new(
            config.proofmesh_base_url.clone(),
            config.proofmesh_token.clone(),
        )?;
        let site =
            GoldbachSiteClient::new(config.goldbach_site.clone(), config.goldbach_token.clone())?;
        Ok(Self {
            config,
            writer,
            adapter,
            store,
            host,
            site,
        })
    }

    /// Poll `/api/v4/projects/{project}/deliveries`, ingest accepted root
    /// deliveries into `Adapter` using per-work tracks and stable SQLite-assigned
    /// event positions (idempotent & atomic across ticks), and perform
    /// recheck both the historical delivery and the work's current revision.
    pub async fn ingest_deliveries_tick(&mut self, now: u64) -> Result<Value, RuntimeError> {
        let _lock =
            DispatchLock::acquire(&self.config.db_path).map_err(|_| RuntimeError::DispatchLock)?;
        let fresh = Adapter::load(&self.config.db_path)?;
        if fresh.writer != self.writer {
            return Err(RuntimeError::Adapter(AdapterError::Fenced));
        }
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
                CutoverStore::record_event_positions_in_tx(tx, &newly_assigned)
            })?;
        Ok(json!({
            "ingested": ingested,
            "rechecked": rechecked,
            "tracked_submissions": self.adapter.submissions.len()
        }))
    }

    /// Reconcile in-flight / uncertain submissions FIRST (crash recovery),
    /// then dispatch due `Pending` / `RetryScheduled` submissions with
    /// persist-before-send SQLite fencing.
    pub async fn reconcile_and_dispatch_tick(
        &mut self,
        bridge: &dyn GatewayBridge,
        now: u64,
    ) -> Result<Value, RuntimeError> {
        let _dispatch_lock =
            DispatchLock::acquire(&self.config.db_path).map_err(|_| RuntimeError::DispatchLock)?;
        // A second process may have waited here with a stale in-memory Adapter.
        // Reload after acquiring the lock before any recovery or new send.
        let mut fresh = Adapter::load(&self.config.db_path)?;
        // Public adapter operations may have staged a newer local authorization
        // or recovery change since the last explicit persist. Preserve those
        // caller-owned changes while still discarding a waiting process's stale
        // snapshot after another runtime has committed.
        if self.adapter.checkpoint_revision() == fresh.checkpoint_revision() {
            self.adapter.persist(&self.writer, &self.config.db_path)?;
            fresh = Adapter::load(&self.config.db_path)?;
        }
        if fresh.writer != self.writer {
            return Err(RuntimeError::Adapter(AdapterError::Fenced));
        }
        self.adapter = fresh;
        let ts = now.max(self.adapter.updated_at_ms);
        let mut reconciled = 0usize;
        let mut sent = 0usize;
        let mut deferred = 0usize;
        let mut uncertain = 0usize;
        let mut first_release_err: Option<RuntimeError> = None;
        let mut release_errors = 0usize;
        let mut recovered_acquiring = BTreeSet::new();

        let crashed_dispatching: Vec<(String, u32)> = self
            .adapter
            .submissions
            .values()
            .filter(|s| s.status == SubmissionStatus::Dispatching)
            .filter(|s| {
                s.dispatch_guard_phase != Some(crate::adapter::DispatchGuardPhase::Acquiring)
            })
            .map(|s| (s.key.clone(), s.attempts))
            .collect();
        for (key, attempt) in crashed_dispatching {
            self.adapter.record_fact_with_production_jitter(
                &self.writer,
                GatewayFact::OutcomeUnknown { key, attempt },
                ts,
            )?;
        }
        let acquiring: Vec<String> = self
            .adapter
            .submissions
            .values()
            .filter(|s| {
                s.dispatch_guard_phase == Some(crate::adapter::DispatchGuardPhase::Acquiring)
            })
            .map(|s| s.key.clone())
            .collect();
        for key in acquiring {
            let sub = self.adapter.submissions[&key].clone();
            if sub.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
                || sub.dispatch_guard_host_digest.as_deref()
                    != Some(&self.guard_environment_digest())
            {
                continue;
            }
            if let (Some(work), Some(id)) = (&sub.dispatch_guard_work_id, &sub.dispatch_guard_id) {
                if let Err(err) = self
                    .host
                    .release_dispatch_guard(&self.config.project_id, work, id)
                    .await
                {
                    eprintln!(
                        "goldbach-adapter failed to release acquiring guard {id} for {key}: {err}"
                    );
                    release_errors += 1;
                    first_release_err.get_or_insert(err.into());
                    continue;
                }
            }
            if let Some(current) = self.adapter.submissions.get_mut(&key) {
                current.status = sub
                    .dispatch_prior_status
                    .unwrap_or(SubmissionStatus::Pending);
                current.attempts = sub
                    .dispatch_prior_attempts
                    .unwrap_or(current.attempts.saturating_sub(1));
                current.next_retry_at_ms = sub.dispatch_prior_next_retry_at_ms;
                current.dispatch_guard_id = None;
                current.dispatch_guard_work_id = None;
                current.dispatch_guard_project_id = None;
                current.dispatch_guard_host_digest = None;
                current.dispatch_guard_phase = None;
                current.dispatch_prior_status = None;
                current.dispatch_prior_attempts = None;
                current.dispatch_prior_next_retry_at_ms = None;
                current.updated_at_ms = ts;
            }
            self.adapter.updated_at_ms = ts;
            self.adapter.persist(&self.writer, &self.config.db_path)?;
            recovered_acquiring.insert(key);
        }
        if !self.adapter.submissions.is_empty() {
            self.adapter.persist(&self.writer, &self.config.db_path)?;
        }

        // A terminal/settled outcome may have been durably recorded while the
        // release response was lost. Retry only release; never repeat submit.
        let stale_guards: Vec<(String, String)> = self
            .adapter
            .submissions
            .values()
            .filter(|s| {
                s.dispatch_guard_id.is_some()
                    && !matches!(
                        s.status,
                        SubmissionStatus::Dispatching | SubmissionStatus::UncertainAwaitingQuery
                    )
            })
            .filter_map(|s| Some((s.key.clone(), s.dispatch_guard_work_id.clone()?)))
            .collect();
        for (key, work_id) in stale_guards {
            let guard = self.adapter.submissions.get(&key).unwrap().clone();
            if guard.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
                || guard.dispatch_guard_host_digest.as_deref()
                    != Some(&self.guard_environment_digest())
            {
                continue;
            }
            if let Err(err) = self.release_submission_guard(&key, &work_id, ts).await {
                eprintln!("goldbach-adapter failed to release stale guard for {key}: {err}");
                release_errors += 1;
                first_release_err.get_or_insert(err);
                continue;
            }
        }

        if self.store.load_roster()?.is_empty() {
            let _ = self.sync_roster_from_host().await?;
        }

        let queries = self.adapter.pending_queries();
        for effect in queries {
            let Effect::QueryGateway { key, attempt, .. } = effect else {
                continue;
            };
            if let Some(sub) = self.adapter.submissions.get(&key) {
                if sub.dispatch_guard_id.is_some()
                    && (sub.dispatch_guard_project_id.as_deref() != Some(&self.config.project_id)
                        || sub.dispatch_guard_host_digest.as_deref()
                            != Some(&self.guard_environment_digest()))
                {
                    continue;
                }
            }
            let Some(candidate) = self
                .build_dispatch_target(&key, TargetUse::Reconcile)
                .await?
            else {
                deferred += 1;
                continue;
            };
            let target = candidate.target;
            match bridge.query_status(&target).await {
                QueryStatusOutcome::Found {
                    receipt_id,
                    source_sha256,
                    run_id,
                    version,
                    total_points,
                } => {
                    let expected = self.adapter.submissions.get(&key).unwrap();
                    if source_sha256 != expected.source_sha256
                        || version != Some(expected.merge_version)
                    {
                        uncertain += 1;
                        continue;
                    }
                    let prior = self.adapter.clone();
                    let committed = (|| -> Result<(), RuntimeError> {
                        self.adapter.record_fact_with_production_jitter(
                            &self.writer,
                            GatewayFact::Receipt {
                                key: key.clone(),
                                receipt_id: receipt_id.clone(),
                                source_sha256,
                            },
                            ts,
                        )?;
                        self.persist_reconciled_with_staged_pass(
                            &target,
                            &receipt_id,
                            run_id,
                            version,
                            total_points,
                            ts as f64 / 1000.0,
                        )
                    })();
                    if let Err(error) = committed {
                        self.adapter = prior;
                        return Err(error);
                    }
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after query Found for {key}: {err}"
                        );
                        release_errors += 1;
                        first_release_err.get_or_insert(err);
                    }
                    reconciled += 1;
                }
                QueryStatusOutcome::NotFound => {
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::StatusNotFound {
                            key: key.clone(),
                            attempt,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after query NotFound for {key}: {err}"
                        );
                        release_errors += 1;
                        first_release_err.get_or_insert(err);
                    }
                }
                QueryStatusOutcome::Rejected { reason } => {
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::StatusRejected {
                            key: key.clone(),
                            attempt,
                            reason,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after query Rejected for {key}: {err}"
                        );
                        release_errors += 1;
                        first_release_err.get_or_insert(err);
                    }
                }
                QueryStatusOutcome::Unavailable => {
                    uncertain += 1;
                }
            }
        }

        let breaker_snapshot = self.store.load_breaker_snapshot()?;
        let candidates: Vec<String> = self
            .adapter
            .submissions
            .values()
            .filter(|s| {
                matches!(
                    s.status,
                    SubmissionStatus::Pending | SubmissionStatus::RetryScheduled
                ) && s.dispatch_guard_id.is_none()
                    && !recovered_acquiring.contains(&s.key)
            })
            .map(|s| s.key.clone())
            .collect();

        for key in candidates {
            let Some(candidate) = self.build_dispatch_target(&key, TargetUse::Submit).await? else {
                deferred += 1;
                continue;
            };
            let target = candidate.target.clone();
            if breaker_snapshot
                .trip_state
                .get(&target.task_id)
                .is_some_and(|state| state.paused_by_breaker)
            {
                deferred += 1;
                continue;
            }
            if !bridge.checkout_ready(&target.task_id) {
                deferred += 1;
                continue;
            }
            let before = self.adapter.submissions[&key].clone();
            let guard_id = candidate
                .generation
                .as_ref()
                .map(|_| uuid::Uuid::new_v4().to_string());
            let environment_digest = self.guard_environment_digest();
            let effect = self.adapter.record_fact_with_production_jitter(
                &self.writer,
                GatewayFact::DispatchStarted { key: key.clone() },
                ts,
            )?;
            let attempt = match effect {
                Effect::DispatchRecorded { attempt, .. } => attempt,
                Effect::Deferred { .. } | Effect::BlockedByAuthorization { .. } => {
                    deferred += 1;
                    continue;
                }
                _ => {
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    continue;
                }
            };
            if let Some((_, ref account)) = target.binding {
                if !account.trim().is_empty() {
                    self.adapter
                        .submissions
                        .get_mut(&key)
                        .unwrap()
                        .dispatch_account = Some(account.trim().to_string());
                }
            }
            if let Some(ref gid) = guard_id {
                let durable = self.adapter.submissions.get_mut(&key).unwrap();
                durable.dispatch_guard_id = Some(gid.clone());
                durable.dispatch_guard_work_id = Some(target.task_id.clone());
                durable.dispatch_guard_project_id = Some(self.config.project_id.clone());
                durable.dispatch_guard_host_digest = Some(environment_digest);
                durable.dispatch_guard_phase = Some(crate::adapter::DispatchGuardPhase::Acquiring);
                durable.dispatch_prior_status = Some(before.status);
                durable.dispatch_prior_attempts = Some(before.attempts);
                durable.dispatch_prior_next_retry_at_ms = before.next_retry_at_ms;
            }
            // First durable Dispatching checkpoint also records acquiring guard and rollback budget.
            self.adapter.persist(&self.writer, &self.config.db_path)?;

            // Bind the durable attempt to the same Host generation / task state.
            // No gateway call has begun, so a failed check is safe to roll back.
            let checked = self.build_dispatch_target(&key, TargetUse::Submit).await;
            if !matches!(&checked, Ok(Some(current)) if current == &candidate) {
                self.adapter.submissions.insert(key, before);
                self.adapter.persist(&self.writer, &self.config.db_path)?;
                checked?;
                deferred += 1;
                continue;
            }
            if let (Some((lease_epoch, manifest_version)), Some(gid)) =
                (candidate.generation.clone(), guard_id)
            {
                let guard_request = DispatchGuardRequest {
                    guard_id: gid.clone(),
                    delivery_id: target.delivery_id.clone(),
                    work_version: target.merge_version,
                    lease_epoch,
                    manifest_version,
                    bench_id: self.config.bench_id.clone(),
                    kind: self.config.work_kind.clone(),
                    content_sha256: target.source_sha256.clone(),
                    evidence_level: Some("l2_merged".into()),
                };
                if self
                    .host
                    .acquire_dispatch_guard(
                        &self.config.project_id,
                        &target.task_id,
                        &guard_request,
                    )
                    .await
                    .is_err()
                {
                    // A failed response can still mean the Host created the guard.
                    // Keep its durable ID unless idempotent release confirms cleanup.
                    if self
                        .host
                        .release_dispatch_guard(&self.config.project_id, &target.task_id, &gid)
                        .await
                        .is_ok()
                    {
                        self.adapter.submissions.insert(key.clone(), before);
                        self.adapter.persist(&self.writer, &self.config.db_path)?;
                    }
                    deferred += 1;
                    continue;
                }
            }
            // Re-read the authoritative Host state after acquiring the guard.
            // This closes the final revocation/version window between the
            // guard request and the irreversible gateway submission.
            let final_checked = self.build_dispatch_target(&key, TargetUse::Submit).await;
            let final_matches =
                matches!(&final_checked, Ok(Some(current)) if current == &candidate);
            if !final_matches {
                let release_result = if let Some(gid) = self
                    .adapter
                    .submissions
                    .get(&key)
                    .and_then(|sub| sub.dispatch_guard_id.clone())
                {
                    self.host
                        .release_dispatch_guard(&self.config.project_id, &target.task_id, &gid)
                        .await
                } else {
                    Ok(())
                };
                if release_result.is_ok() {
                    self.adapter.submissions.insert(key.clone(), before);
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                }
                final_checked?;
                deferred += 1;
                continue;
            }
            // Only mark the attempt as Sending after every final Host check has
            // passed, immediately before the irreversible gateway call. Until
            // this checkpoint, recovery must treat the attempt as Acquiring so
            // it can idempotently release the guard and restore the prior state.
            if candidate.generation.is_some() {
                self.adapter
                    .submissions
                    .get_mut(&key)
                    .unwrap()
                    .dispatch_guard_phase = Some(crate::adapter::DispatchGuardPhase::Sending);
                self.adapter.persist(&self.writer, &self.config.db_path)?;
            }
            match bridge.submit(&target).await {
                SubmitOutcome::Accepted {
                    receipt_id,
                    source_sha256,
                    run_id,
                    version,
                    total_points,
                } => {
                    let prior = self.adapter.clone();
                    let committed = (|| -> Result<(), RuntimeError> {
                        self.adapter.record_fact_with_production_jitter(
                            &self.writer,
                            GatewayFact::Receipt {
                                key: key.clone(),
                                receipt_id: receipt_id.clone(),
                                source_sha256,
                            },
                            ts,
                        )?;
                        self.persist_reconciled_with_staged_pass(
                            &target,
                            &receipt_id,
                            run_id,
                            version.or_else(|| {
                                (target.merge_version > 0).then_some(target.merge_version)
                            }),
                            total_points,
                            ts as f64 / 1000.0,
                        )
                    })();
                    if let Err(error) = committed {
                        self.adapter = prior;
                        return Err(error);
                    }
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after submit Accepted for {key}: {err}"
                        );
                        release_errors += 1;
                        first_release_err.get_or_insert(err);
                    }
                    sent += 1;
                }
                SubmitOutcome::ConfirmedAbsent {
                    http_status,
                    retry_after_ms,
                } => {
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::ConfirmedAbsent {
                            key: key.clone(),
                            attempt,
                            http_status,
                            retry_after_ms,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    if let Err(err) = self
                        .release_submission_guard(&key, &target.task_id, ts)
                        .await
                    {
                        eprintln!(
                            "goldbach-adapter failed to release guard after submit ConfirmedAbsent for {key}: {err}"
                        );
                        release_errors += 1;
                        first_release_err.get_or_insert(err);
                    }
                    deferred += 1;
                }
                SubmitOutcome::OutcomeUnknown => {
                    let sub = self.adapter.submissions.get_mut(&key).unwrap();
                    if sub.dispatch_guard_id.is_some() {
                        sub.dispatch_guard_phase =
                            Some(crate::adapter::DispatchGuardPhase::Unknown);
                    }
                    self.adapter.record_fact_with_production_jitter(
                        &self.writer,
                        GatewayFact::OutcomeUnknown {
                            key: key.clone(),
                            attempt,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    uncertain += 1;
                }
            }
        }

        // A synchronous receipt may have been safely committed without all
        // settlement metadata. Re-query that exact receipt only; never submit it again.
        for pass in self.store.list_staged_passes()? {
            if pass.confirmed
                || pass.reported
                || pass.report_stuck
                || pass.frozen_request_body.is_some()
                || (pass.run_id.is_some()
                    && pass.version.is_some_and(|version| version > 0)
                    && pass
                        .total_points
                        .is_some_and(|points| points.is_finite() && points > 0.0))
            {
                continue;
            }
            let expected_desk = pass.desk.as_deref().unwrap_or(&self.config.desk);
            let Some(sub) = self.adapter.submissions.values().find(|s| {
                s.status == SubmissionStatus::Reconciled
                    && s.official_receipt
                        .as_ref()
                        .is_some_and(|r| r.receipt_id == pass.receipt_key)
                    && (self.config.desk == expected_desk
                        || self.config.problems().contains(&expected_desk))
                    && s.project_id == work_track_id(&self.config.project_id, &pass.task_id)
            }) else {
                continue;
            };
            let Some(target) = self
                .build_dispatch_target(&sub.key, TargetUse::Reconcile)
                .await?
            else {
                continue;
            };
            if let QueryStatusOutcome::Found {
                receipt_id,
                source_sha256,
                run_id,
                version,
                total_points,
            } = bridge.query_status(&target.target).await
            {
                if receipt_id == pass.receipt_key
                    && source_sha256 == sub.source_sha256
                    && version == Some(sub.merge_version)
                {
                    self.store.fill_staged_pass_metadata(
                        expected_desk,
                        &pass.receipt_key,
                        &pass.task_id,
                        run_id,
                        version,
                        total_points,
                        ts as f64 / 1000.0,
                    )?;
                }
            }
        }

        if let Some(err) = first_release_err {
            eprintln!(
                "goldbach-adapter dispatch tick completed with {release_errors} guard release error(s)"
            );
            return Err(err);
        }

        Ok(json!({
            "reconciled": reconciled,
            "sent": sent,
            "deferred": deferred,
            "uncertain": uncertain
        }))
    }

    async fn release_submission_guard(
        &mut self,
        key: &str,
        work_id: &str,
        ts: u64,
    ) -> Result<(), RuntimeError> {
        let Some(guard_id) = self
            .adapter
            .submissions
            .get(key)
            .and_then(|s| s.dispatch_guard_id.clone())
        else {
            return Ok(());
        };
        let sub = self.adapter.submissions.get(key).unwrap();
        let project = sub
            .dispatch_guard_project_id
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        let host_digest = sub
            .dispatch_guard_host_digest
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        if project != self.config.project_id || host_digest != self.guard_environment_digest() {
            return Err(RuntimeError::DispatchLock);
        }
        self.host
            .release_dispatch_guard(project, work_id, &guard_id)
            .await?;
        if let Some(sub) = self.adapter.submissions.get_mut(key) {
            if sub.dispatch_guard_id.as_deref() == Some(&guard_id) {
                sub.dispatch_guard_id = None;
                sub.dispatch_guard_work_id = None;
                sub.dispatch_guard_project_id = None;
                sub.dispatch_guard_host_digest = None;
                sub.dispatch_guard_phase = None;
                sub.dispatch_prior_status = None;
                sub.dispatch_prior_attempts = None;
                sub.dispatch_prior_next_retry_at_ms = None;
                sub.updated_at_ms = ts;
            }
        }
        self.adapter.persist(&self.writer, &self.config.db_path)?;
        Ok(())
    }

    /// Atomically commit `Adapter` (`SubmissionStatus::Reconciled`) together with
    /// inserting the newly captured `StagedProblemPass` into `staged_passes` in
    /// one SQLite `BEGIN IMMEDIATE` transaction.
    fn persist_reconciled_with_staged_pass(
        &mut self,
        target: &DispatchTarget,
        receipt_key: &str,
        run_id: Option<u64>,
        version: Option<u64>,
        total_points: Option<f64>,
        now: f64,
    ) -> Result<(), RuntimeError> {
        let balances = self.store.member_balances()?;
        let roster = self.store.load_roster()?;
        let mut ratios = ratio_vector(&balances);
        if ratios.is_empty() && !roster.is_empty() {
            let equal = 1.0 / roster.len() as f64;
            for member_id in roster.keys() {
                ratios.insert(member_id.clone(), equal);
            }
        }
        let pass = StagedProblemPass {
            receipt_key: receipt_key.to_string(),
            task_id: target.task_id.clone(),
            desk: Some(
                target
                    .binding
                    .as_ref()
                    .map(|(d, _)| d.clone())
                    .unwrap_or_else(|| self.config.desk.clone()),
            ),
            ratio_vector: ratios,
            captured_at: now,
            confirmed: false,
            confirmed_points: 0.,
            confirmed_verdict: None,
            confirmed_awards: None,
            gap: Some(target.task_id.clone()),
            run_id,
            version,
            total_points,
            reported: false,
            report_attempts: 0,
            report_stuck: false,
            frozen_request_body: None,
            frozen_uid_members: None,
            row_version: 1,
        };
        let (desk, data_json) = CutoverStore::prepare_staged_pass_row(&pass)?;
        let desk = desk.to_string();
        self.adapter
            .persist_with(&self.writer, &self.config.db_path, |tx| {
                CutoverStore::insert_staged_pass_row(
                    tx,
                    &desk,
                    &pass.receipt_key,
                    &pass.task_id,
                    &data_json,
                    now,
                )
                .map(|_| ())
            })?;
        Ok(())
    }

    /// Lock-free, read-only status summary against rollback-journal SQLite.
    /// Never acquires `DispatchLock` or creates/mutates database files.
    pub fn status_readonly(config: &RuntimeConfig) -> Result<Value, RuntimeError> {
        config.validate()?;
        let writer = Writer::new(config.writer_id.clone(), config.writer_epoch)?;
        if !config.db_path.exists() {
            let sync = SyncCheckpoint {
                source: Source::Host.key().to_string(),
                version: 0,
                progress: Progress::read(&Value::Null)
                    .ok_or_else(|| StoreError::Decode("default progress failed".into()))?,
            };
            return Ok(json!({
                "db_initialized": false,
                "project_id": config.project_id,
                "desk": config.desk,
                "problems": config.problems(),
                "writer": writer,
                "contiguous_position": 0,
                "submissions": 0,
                "archived_submissions": 0,
                "pending_queries": 0,
                "sync_checkpoint": sync,
                "roster_members": 0,
                "staged_passes": 0,
                "unreportable_passes": 0,
                "ledger_events": 0,
                "unpushed_ledger_events": 0,
                "congestion_records": 0,
                "breaker_records": 0,
            }));
        }
        let adapter = Adapter::load(&config.db_path)?;
        let store = CutoverStore::open_readonly(&config.db_path)?;
        Self::build_status_summary(config, &adapter.writer, &adapter, &store)
    }

    fn build_status_summary(
        config: &RuntimeConfig,
        writer: &Writer,
        adapter: &Adapter,
        store: &CutoverStore,
    ) -> Result<Value, RuntimeError> {
        let sync = store.load_sync_checkpoint(Source::Host)?;
        let roster = store.load_roster()?;
        let passes = store.list_staged_passes()?;
        let unreportable_passes = passes
            .iter()
            .filter(|p| !p.confirmed && !p.reported && !p.report_stuck && !p.reportable())
            .count();
        let events = store.list_ledger_events()?;
        let unpushed = store.unpushed_ledger_events()?.len();
        let congestion = store.load_congestion_snapshot()?;
        let breaker = store.load_breaker_snapshot()?;
        let archived = adapter.archived_submission_count()?;
        Ok(json!({
            "db_initialized": true,
            "project_id": config.project_id,
            "desk": config.desk,
            "problems": config.problems(),
            "writer": writer,
            "contiguous_position": adapter.contiguous_position,
            "submissions": adapter.submissions.len(),
            "archived_submissions": archived,
            "pending_queries": adapter.pending_queries().len(),
            "sync_checkpoint": sync,
            "roster_members": roster.len(),
            "staged_passes": passes.len(),
            "unreportable_passes": unreportable_passes,
            "ledger_events": events.len(),
            "unpushed_ledger_events": unpushed,
            "congestion_records": congestion.records.len(),
            "breaker_records": breaker.records.len(),
        }))
    }

    /// JSON status summary (never includes any tokens or secrets).
    pub fn status_summary(&self) -> Result<Value, RuntimeError> {
        Self::build_status_summary(&self.config, &self.writer, &self.adapter, &self.store)
    }

    /// Resilient daemon loop with graceful `SIGINT` / `SIGTERM` shutdown.
    pub async fn run_daemon(&mut self, bridge: &dyn GatewayBridge) -> Result<(), RuntimeError> {
        let mut ticker =
            tokio::time::interval(Duration::from_secs(self.config.daemon_interval_secs));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    eprintln!("goldbach-adapter daemon shutting down cleanly");
                    break;
                }
                _ = ticker.tick() => {
                    let s = now_secs();
                    let ms = now_ms();
                    if let Err(err) = self.sync_tick(bridge, s).await {
                        eprintln!("sync tick failed (will retry): {err}");
                    }
                    if let Err(err) = self.ingest_deliveries_tick(ms).await {
                        eprintln!("ingest tick failed (will retry): {err}");
                    }
                    if let Err(err) = self.reconcile_and_dispatch_tick(bridge, ms).await {
                        eprintln!("dispatch tick failed (will retry): {err}");
                    }
                    if let Err(err) = self.settle_tick(&[], s).await {
                        eprintln!("settle tick failed (will retry): {err}");
                    }
                    if let Err(err) = self.congestion_tick(s).await {
                        eprintln!("congestion tick failed (will retry): {err}");
                    }
                    if let Err(err) = self.breaker_tick_from_host(s).await {
                        eprintln!("breaker tick failed (will retry): {err}");
                    }
                }
            }
        }
        Ok(())
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let ctrl_c = tokio::signal::ctrl_c();
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = ctrl_c => {},
                    _ = term.recv() => {},
                }
            }
            Err(_) => {
                let _ = ctrl_c.await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod dispatch_lock_tests {
    use super::DispatchLock;

    #[test]
    fn lock_creates_missing_parent_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp
            .path()
            .join("missing")
            .join("nested")
            .join("adapter.sqlite3");
        let lock = DispatchLock::acquire(&db).unwrap();
        assert!(db.parent().unwrap().is_dir());
        drop(lock);
    }

    #[cfg(unix)]
    #[test]
    fn symlink_database_alias_uses_canonical_sidecar_lock() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let real_db = tmp.path().join("real.sqlite3");
        let alias_db = tmp.path().join("alias.sqlite3");
        rusqlite::Connection::open(&real_db).unwrap();
        symlink(&real_db, &alias_db).unwrap();

        let first = DispatchLock::acquire(&real_db).unwrap();
        assert!(DispatchLock::acquire(&alias_db).is_err());
        drop(first);
        assert!(DispatchLock::acquire(&alias_db).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn dangling_database_symlink_is_rejected() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        let alias_db = tmp.path().join("dangling.sqlite3");
        symlink(tmp.path().join("later.sqlite3"), &alias_db).unwrap();
        assert!(DispatchLock::acquire(&alias_db).is_err());
    }

    #[test]
    fn extensionless_db_does_not_collide_with_sqlite_extension_lock() {
        let tmp = tempfile::tempdir().unwrap();
        let plain = tmp.path().join("adapter");
        let with_ext = tmp.path().join("adapter.sqlite");
        let lock_plain = DispatchLock::acquire(&plain).unwrap();
        let lock_ext = DispatchLock::acquire(&with_ext).unwrap();
        drop(lock_ext);
        drop(lock_plain);
    }

    #[test]
    fn open_validates_config_before_creating_lock_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let nested_dir = tmp.path().join("should_not_exist");
        let cfg = crate::config::RuntimeConfig {
            db_path: nested_dir.join("adapter.sqlite3"),
            proofmesh_base_url: reqwest::Url::parse("https://pm.example").unwrap(),
            proofmesh_token: None,
            settlement_sink_url: None,
            goldbach_site: reqwest::Url::parse("https://www.goldbach.tech").unwrap(),
            goldbach_token: None,
            goldbach_cli: None,
            gateway_state_dir: None,
            report_secret: None,
            report_signer_uid: None,
            project_id: "".into(), // invalid!
            bench_id: "lean4".into(),
            manifest_version: "0.1.0".into(),
            work_kind: "theorem".into(),
            desk: "D1".into(),
            desks: vec![],
            goldbach_account: None,
            max_list_pages: crate::config::DEFAULT_MAX_LIST_PAGES,
            writer_id: "w1".into(),
            writer_epoch: 1,
            full_sync_interval_secs: 300.,
            priority_sync_interval_secs: 15.,
            import_max: 25,
            import_min_points: 0,
            daemon_interval_secs: 15,
            congestion_threshold_secs: 60.,
            breaker_false_threshold: 10,
            breaker_lease_threshold: 5,
            breaker_auto_pause: false,
        };
        assert!(super::AdapterRuntime::open(cfg).is_err());
        assert!(!nested_dir.exists());
    }
}
