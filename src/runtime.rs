//! End-to-end cutover runtime wiring `Adapter` (SQLite submission state machine),
//! `CutoverStore` (SQLite sync/catalogue/settlement/ledger/snapshots),
//! `ProofMeshHostClient` (`/api/v4/projects`), `GoldbachSiteClient` (`/api/task`,
//! signed `/api/internal/proofmesh/distributions`), and `GatewayBridge`.

mod delivery;
mod dispatch;
mod ingest;
mod settle;
mod status;
mod sync;

use crate::adapter::{Adapter, AdapterError, ProjectGrant, Writer};
use crate::config::{ConfigError, RuntimeConfig};
use crate::cutover_store::{CutoverStore, StoreError};
use crate::http_client::{GatewayBridge, GoldbachSiteClient, ProofMeshHostClient, TransportError};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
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
        store.bind_settlement_target(&config, false)?;
        let adapter = match Adapter::load_checked(&config.db_path) {
            Ok((mut loaded, repaired)) => {
                if loaded.writer != writer {
                    if writer.epoch > loaded.writer.epoch {
                        let current = loaded.writer.clone();
                        let ts = now_ms().max(loaded.updated_at_ms);
                        loaded.takeover(&current, writer.clone(), ts)?;
                        loaded.persist(&writer, &config.db_path)?;
                    } else {
                        return Err(RuntimeError::Adapter(AdapterError::Fenced));
                    }
                } else if repaired {
                    loaded.persist(&writer, &config.db_path)?;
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
        let host_url = config.proofmesh_base_url.clone();
        let host = ProofMeshHostClient::new(host_url, config.proofmesh_token.clone())?;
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

    /// Check ownership under the same lock used for takeover in `open`.
    /// Keep the returned guard across all I/O, including awaits.
    fn lock_tick(&self) -> Result<(DispatchLock, Adapter), RuntimeError> {
        let lock =
            DispatchLock::acquire(&self.config.db_path).map_err(|_| RuntimeError::DispatchLock)?;
        let (mut fresh, repaired) = Adapter::load_checked(&self.config.db_path)?;
        if fresh.writer != self.writer {
            return Err(RuntimeError::Adapter(AdapterError::Fenced));
        }
        self.store.verify_settlement_target(&self.config)?;
        if repaired {
            fresh.persist(&self.writer, &self.config.db_path)?;
        }
        Ok((lock, fresh))
    }

    /// Retry transient failures, but stop immediately on loss of ownership.
    pub async fn run_daemon(&mut self, bridge: &dyn GatewayBridge) -> Result<(), RuntimeError> {
        fn check<T>(stage: &str, result: Result<T, RuntimeError>) -> Result<(), RuntimeError> {
            match result {
                Err(err @ RuntimeError::Adapter(AdapterError::Fenced)) => return Err(err),
                Err(err) => eprintln!("{stage} tick failed (will retry): {err}"),
                Ok(_) => {}
            }
            Ok(())
        }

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
                    check("sync", self.sync_tick(bridge, s).await)?;
                    check("ingest", self.ingest_deliveries_tick(ms).await)?;
                    check("dispatch", self.reconcile_and_dispatch_tick(bridge, ms).await)?;
                    check("settle", self.settle_tick(&[], now_secs()).await)?;
                    check("congestion", self.congestion_tick(s).await)?;
                    check("breaker", self.breaker_tick_from_host(s).await)?;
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
mod dispatch_lock_tests;
