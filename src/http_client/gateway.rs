use super::TransportError;
use serde_json::Value;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type CatalogueBundle = (Value, Value, Vec<Value>);

/// Verified outcome returned by a gateway submission attempt.
#[derive(Clone, Debug, PartialEq)]
pub enum SubmitOutcome {
    /// Gateway returned a verified official receipt bound to `source_sha256`.
    Accepted {
        receipt_id: String,
        source_sha256: String,
        run_id: Option<u64>,
        version: Option<u64>,
        total_points: Option<f64>,
    },
    /// Gateway explicitly confirmed the submission was NOT registered.
    ConfirmedAbsent {
        http_status: u16,
        retry_after_ms: Option<u64>,
    },
    /// The submit command provably never started. Only local, fixed reason codes
    /// belong here. Once started, any ambiguity requires a status query.
    LocalPreconditionFailed { reason: &'static str },
    /// Network timeout, non-zero CLI exit, or malformed response: MUST reconcile
    /// via `query_status` before any retry is permitted.
    OutcomeUnknown,
}

/// Verified outcome returned by an authoritative gateway status query.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryStatusOutcome {
    Found {
        receipt_id: String,
        source_sha256: String,
        run_id: Option<u64>,
        version: Option<u64>,
        total_points: Option<f64>,
    },
    NotFound,
    Rejected {
        reason: String,
    },
    Unavailable,
}

/// Request metadata passed to `GatewayBridge::submit` and `query_status`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DispatchTarget {
    /// Expected official lease desk and required gateway account handle.
    pub binding: Option<(String, String)>,
    /// Prior reconciled receipt IDs for this track that must never satisfy recovery.
    pub previous_receipt_ids: BTreeSet<String>,
    pub submission_key: String,
    pub task_id: String,
    pub delivery_id: String,
    pub merge_version: u64,
    pub source_sha256: String,
    pub content: String,
    pub model: String,
    pub harness: String,
}

/// Abstraction over the external Goldbach CLI / controlled gateway boundary
/// (`catalogue-status`, `status --json`, `submit`).
///
/// Async methods keep blocking CLI subprocesses off the Tokio worker pool
/// (via `tokio::task::spawn_blocking` in `GoldbachCliBridge`).
pub trait GatewayBridge: Send + Sync {
    /// Read the Goldbach catalogue publication (`manifest`, `registry`, `active` rows).
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>>;
    /// Defer before recording an attempt if the operator has not mounted the checkout.
    fn checkout_ready(&self, _task_id: &str) -> bool {
        true
    }
    /// Read-only preflight before consuming an attempt or acquiring a Host guard.
    fn check_checkout(&self, target: &DispatchTarget) -> Result<(), &'static str> {
        self.checkout_ready(&target.task_id)
            .then_some(())
            .ok_or("checkout_unmounted")
    }
    /// Submit a verified delivery once. Ambiguous failures MUST return `OutcomeUnknown`.
    fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome>;
    /// Process bridges must move the lock into any detached worker and
    /// inherit it across exec. In-process sends hold it until completion.
    fn submit_with_lock<'a>(
        &'a self,
        target: &'a DispatchTarget,
        lock: Option<std::fs::File>,
    ) -> BoxFuture<'a, SubmitOutcome> {
        Box::pin(async move {
            let _lock = lock;
            self.submit(target).await
        })
    }
    /// Authoritatively query whether an in-flight / uncertain submission exists remotely.
    fn query_status<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome>;
}
