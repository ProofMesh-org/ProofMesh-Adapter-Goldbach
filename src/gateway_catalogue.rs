//! Pure counterpart of the legacy gateway's `catalogue_items` merge.
//! Discovery precedes selection, public detail checks and any Host updates.

mod pagination;
mod snapshot;

pub use pagination::active_tasks;
pub(crate) use snapshot::manifest_matches_desk;
pub use snapshot::merge;

use serde_json::{Map, Value};
use std::collections::BTreeMap;
use thiserror::Error;

/// One desk's catalogue-status manifest, registry at that revision and confirmed
/// active rows. Supply the entire listing, never an individual pagination page.
pub struct DeskSnapshot<'a> {
    pub problem: &'a str,
    /// Object with `catalogue_revision` and `gaps`.
    pub manifest: &'a Value,
    /// This desk's registry object with its own `gaps` array.
    pub registry: &'a Value,
    pub active: &'a [Value],
    /// Upstream's total when supplied. Without it the caller must confirm completion.
    pub available: Option<usize>,
}

#[derive(Debug, PartialEq)]
pub struct CatalogueItem {
    pub problem: String,
    pub revision: String,
    pub registered: Option<Value>,
    /// False for an existing task absent from the confirmed active listing.
    /// Its ranking fields come from the previous cache.
    pub listed: bool,
    pub metadata: Value,
    pub first_seen_at: Option<f64>,
    pub points: Option<i64>,
    pub readiness: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct MergedCatalogue {
    pub items: BTreeMap<String, CatalogueItem>,
    /// Includes discoveries that have never been imported.
    pub first_seen: Map<String, Value>,
    /// Starting cache for reconciliation. Keep inactive, conflicted and unvisited
    /// Host entries intact until their frozen contracts have been checked.
    pub retained: Map<String, Value>,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum MergeError {
    #[error("incomplete or invalid gateway desk snapshot")]
    InvalidSnapshot,
    #[error("duplicate desk or catalogue ID")]
    Duplicate,
    #[error("invalid gateway catalogue history")]
    InvalidHistory,
    #[error("invalid catalogue observation time")]
    InvalidTime,
}

#[derive(Debug, PartialEq)]
pub enum ReadError {
    Unavailable,
    RateLimited(f64),
    InvalidPage,
    Duplicate,
    Changed,
    Limit,
}

#[cfg(test)]
mod active_tasks_tests;
