//! End-to-end cutover runtime wiring `Adapter` (SQLite submission state machine),
//! `CutoverStore` (SQLite sync/catalogue/settlement/ledger/snapshots),
//! `ProofMeshHostClient` (`/api/v4/projects`), `GoldbachSiteClient` (`/api/task`,
//! signed `/api/internal/proofmesh/distributions`), and `GatewayBridge`.

mod settle;
mod sync;
mod tasks;

use crate::adapter::{
    Adapter, AdapterError, Disposition, Effect, EventEnvelope, GatewayEvent, GatewayFact,
    ProjectGrant, SubmissionStatus, Writer,
};
use crate::config::{ConfigError, RuntimeConfig};
use crate::cutover_store::{CutoverStore, StoreError};
use crate::goldbach_sync::Source;
use crate::http_client::{
    DispatchTarget, GatewayBridge, GoldbachSiteClient, ProofMeshHostClient, QueryStatusOutcome,
    SubmitOutcome, TransportError,
};
use crate::problem_pass::{ratio_vector, StagedProblemPass};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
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
    pub fn open(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        config.validate()?;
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
    /// authoritative recheck via `GET /api/v4/projects/{project}/deliveries/{delivery}`.
    pub async fn ingest_deliveries_tick(&mut self, now: u64) -> Result<Value, RuntimeError> {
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

        for _ in 0..200 {
            let page = if self.config.task_gateway {
                self.task_page().await?
            } else {
                self.host
                    .list_deliveries(&self.config.project_id, after.as_deref(), 50)
                    .await?
            };
            let items = page
                .get("items")
                .or_else(|| page.get("deliveries"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if items.is_empty() {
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
                let work_id = item["work_id"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(delivery_id);
                let track_id = work_track_id(&self.config.project_id, work_id);
                if self.adapter.projects.get(&track_id).is_none_or(|g| {
                    g.authorized != project_authorized || g.authorization_version != auth_version
                }) {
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
                let root = item["root"].as_bool().unwrap_or(true);
                let event_id = format!("ev:{delivery_id}:{merge_version}:{kind}");

                let (position, is_new_pos) = match self.store.event_position(&event_id)? {
                    Some(existing_pos) => (existing_pos, false),
                    None => (next_position, true),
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
                        authorization_version: auth_version,
                    },
                };
                match self.adapter.ingest_from_feed(
                    &self.writer,
                    envelope,
                    ts,
                    self.config.task_gateway,
                ) {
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
            let next_after = page["next_after"].as_str().map(str::to_string).or(last_id);
            if self.config.task_gateway || items.len() < 50 || next_after == after {
                break;
            }
            after = next_after;
        }

        let awaiting: Vec<(String, String, u64, String)> = self
            .adapter
            .submissions
            .values()
            .filter(|s| s.status == SubmissionStatus::AwaitingRecheck)
            .map(|s| {
                (
                    s.key.clone(),
                    s.delivery_id.clone(),
                    s.merge_version,
                    s.source_sha256.clone(),
                )
            })
            .collect();

        for (key, delivery_id, merge_version, expected_sha) in awaiting {
            let detail = if self.config.task_gateway {
                self.task_detail(&delivery_id).await?
            } else {
                self.host
                    .get_delivery(&self.config.project_id, &delivery_id)
                    .await?
            };
            let review_status = detail["review_status"].as_str().unwrap_or("");
            let evidence = detail["evidence_level"].as_str().unwrap_or("");
            let version = detail["version"].as_u64().unwrap_or(0);
            let sha = detail["content_sha256"]
                .as_str()
                .or_else(|| detail["source_sha256"].as_str())
                .unwrap_or("");
            if review_status == "accepted"
                && evidence == crate::adapter::expected_evidence(self.config.task_gateway)
                && version == merge_version
                && sha == expected_sha
            {
                let effect = self.adapter.record_fact(
                    &self.writer,
                    GatewayFact::RecheckConfirmed {
                        key,
                        delivery_id,
                        merge_version,
                        source_sha256: sha.to_string(),
                    },
                    ts,
                )?;
                if matches!(effect, Effect::GatewaySendReady { .. }) {
                    rechecked += 1;
                }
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
        let ts = now.max(self.adapter.updated_at_ms);
        let mut reconciled = 0usize;
        let mut sent = 0usize;
        let mut deferred = 0usize;
        let mut uncertain = 0usize;

        let crashed_dispatching: Vec<(String, u32)> = self
            .adapter
            .submissions
            .values()
            .filter(|s| s.status == SubmissionStatus::Dispatching)
            .map(|s| (s.key.clone(), s.attempts))
            .collect();
        for (key, attempt) in crashed_dispatching {
            self.adapter.record_fact(
                &self.writer,
                GatewayFact::OutcomeUnknown { key, attempt },
                ts,
            )?;
        }
        if !self.adapter.submissions.is_empty() {
            self.adapter.persist(&self.writer, &self.config.db_path)?;
        }

        let queries = self.adapter.pending_queries();
        for effect in queries {
            let Effect::QueryGateway { key, attempt, .. } = effect else {
                continue;
            };
            let Some(target) = self.build_dispatch_target(&key, true).await? else {
                continue;
            };
            match bridge.query_status(&target).await {
                QueryStatusOutcome::Found {
                    receipt_id,
                    source_sha256,
                    run_id,
                    version,
                    total_points,
                } => {
                    self.adapter.record_fact(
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
                        version
                            .or_else(|| (target.merge_version > 0).then_some(target.merge_version)),
                        total_points,
                        ts as f64 / 1000.0,
                    )?;
                    reconciled += 1;
                }
                QueryStatusOutcome::NotFound => {
                    self.adapter.record_fact(
                        &self.writer,
                        GatewayFact::StatusNotFound { key, attempt },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                }
                QueryStatusOutcome::Unavailable => {
                    uncertain += 1;
                }
            }
        }

        let candidates: Vec<String> = self
            .adapter
            .submissions
            .values()
            .filter(|s| {
                matches!(
                    s.status,
                    SubmissionStatus::Pending | SubmissionStatus::RetryScheduled
                )
            })
            .map(|s| s.key.clone())
            .collect();

        for key in candidates {
            let Some(target) = self.build_dispatch_target(&key, false).await? else {
                continue;
            };
            if self.config.task_gateway && !bridge.checkout_ready(&target.task_id) {
                deferred += 1;
                continue;
            }
            let effect = self.adapter.record_fact(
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
            // Persist `Dispatching` to SQLite BEFORE performing any external submit.
            self.adapter.persist(&self.writer, &self.config.db_path)?;

            // Re-verify Host & upstream preconditions immediately before calling
            // the external submit bridge to narrow the TOCTOU window after
            // persisting `Dispatching` (without dead-lettering temporary pauses).
            if self.config.task_gateway || self.config.problems() != ["goldbach"] {
                let recheck = match self.build_dispatch_target(&key, false).await {
                    Ok(Some(fresh)) if fresh == target => Ok(()),
                    Ok(_) => Err((503, None)),
                    Err(RuntimeError::Transport(TransportError::RateLimited {
                        retry_after_secs,
                    })) => Err((429, Some((retry_after_secs * 1000.0).round() as u64))),
                    Err(RuntimeError::Transport(_)) => Err((503, None)),
                    Err(err) => {
                        let _ = self.adapter.record_fact(
                            &self.writer,
                            GatewayFact::ConfirmedAbsent {
                                key: key.clone(),
                                attempt,
                                http_status: 503,
                                retry_after_ms: None,
                            },
                            ts,
                        );
                        let _ = self.adapter.persist(&self.writer, &self.config.db_path);
                        return Err(err);
                    }
                };
                if let Err((http_status, retry_after_ms)) = recheck {
                    self.adapter.record_fact(
                        &self.writer,
                        GatewayFact::ConfirmedAbsent {
                            key,
                            attempt,
                            http_status,
                            retry_after_ms,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    deferred += 1;
                    continue;
                }
            }

            match bridge.submit(&target).await {
                SubmitOutcome::Accepted {
                    receipt_id,
                    source_sha256,
                    run_id,
                    version,
                    total_points,
                } => {
                    self.adapter.record_fact(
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
                        version
                            .or_else(|| (target.merge_version > 0).then_some(target.merge_version)),
                        total_points,
                        ts as f64 / 1000.0,
                    )?;
                    sent += 1;
                }
                SubmitOutcome::ConfirmedAbsent {
                    http_status,
                    retry_after_ms,
                } => {
                    self.adapter.record_fact(
                        &self.writer,
                        GatewayFact::ConfirmedAbsent {
                            key,
                            attempt,
                            http_status,
                            retry_after_ms,
                        },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    deferred += 1;
                }
                SubmitOutcome::OutcomeUnknown => {
                    self.adapter.record_fact(
                        &self.writer,
                        GatewayFact::OutcomeUnknown { key, attempt },
                        ts,
                    )?;
                    self.adapter.persist(&self.writer, &self.config.db_path)?;
                    uncertain += 1;
                }
            }
        }

        Ok(json!({
            "reconciled": reconciled,
            "sent": sent,
            "deferred": deferred,
            "uncertain": uncertain
        }))
    }

    async fn build_dispatch_target(
        &self,
        key: &str,
        query_only: bool,
    ) -> Result<Option<DispatchTarget>, RuntimeError> {
        let Some(sub) = self.adapter.submissions.get(key) else {
            return Ok(None);
        };
        let mut binding = None;
        let detail = if self.config.task_gateway {
            let Some((desk, id)) = sub
                .delivery_id
                .strip_prefix("merged:")
                .and_then(|v| v.split_once(':'))
            else {
                return Ok(None);
            };
            if query_only {
                binding = Some((desk.to_string(), String::new()));
                json!({"work_id":id})
            } else {
                let task = self.task_detail(&sub.delivery_id).await?;
                if task["version"] != sub.merge_version
                    || task["content_sha256"] != sub.source_sha256
                    || !self.check_task_for_send(desk, id, &task).await?
                {
                    return Ok(None);
                }
                binding = Some((
                    desk.to_string(),
                    task["account"].as_str().unwrap_or_default().to_owned(),
                ));
                task
            }
        } else {
            self.host
                .get_delivery(&self.config.project_id, &sub.delivery_id)
                .await?
        };
        let task_id = detail["work_id"]
            .as_str()
            .unwrap_or(&sub.delivery_id)
            .to_string();
        let content = detail["content"].as_str().unwrap_or("").to_string();
        let model = detail["model"]
            .as_str()
            .unwrap_or("proofmesh-adapter")
            .to_string();
        let harness = detail["harness"]
            .as_str()
            .unwrap_or("proofmesh-v4")
            .to_string();
        if !self.config.task_gateway && self.config.problems() != ["goldbach"] {
            let cache = self.store.load_catalogue_cache()?;
            let Some(entry) = cache.get(&task_id) else {
                return Ok(None);
            };
            if !query_only
                && (!entry.listed || !self.config.problems().contains(&entry.problem.as_str()))
            {
                return Ok(None);
            }
            binding = Some((entry.problem.clone(), String::new()));
        }
        Ok(Some(DispatchTarget {
            binding,
            submission_key: sub.key.clone(),
            task_id,
            delivery_id: sub.delivery_id.clone(),
            merge_version: sub.merge_version,
            source_sha256: sub.source_sha256.clone(),
            content,
            model,
            harness,
        }))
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

    /// JSON status summary (never includes any tokens or secrets).
    pub fn status_summary(&self) -> Result<Value, RuntimeError> {
        let sync = self.store.load_sync_checkpoint(Source::Host)?;
        let passes = self.store.list_staged_passes()?;
        let events = self.store.list_ledger_events()?;
        let unpushed = self.store.unpushed_ledger_events()?.len();
        let congestion = self.store.load_congestion_snapshot()?;
        let breaker = self.store.load_breaker_snapshot()?;
        Ok(json!({
            "project_id": self.config.project_id,
            "desk": self.config.desk,
            "problems":self.config.problems(),
            "task_gateway":self.config.task_gateway,
            "writer": self.writer,
            "contiguous_position": self.adapter.contiguous_position,
            "submissions": self.adapter.submissions.len(),
            "pending_queries": self.adapter.pending_queries().len(),
            "sync_checkpoint": sync,
            "staged_passes": passes.len(),
            "ledger_events": events.len(),
            "unpushed_ledger_events": unpushed,
            "congestion_records": congestion.records.len(),
            "breaker_records": breaker.records.len(),
        }))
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
