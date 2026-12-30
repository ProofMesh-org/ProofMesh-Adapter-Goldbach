use super::super::record_block;
use super::RuntimeError;
use crate::cutover_store::CachedGap;
use crate::gateway_catalogue::{self, DeskSnapshot, MergedCatalogue, ReadError};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) async fn confirm_rows(active_rows: &[Value]) -> Result<Vec<Value>, RuntimeError> {
    let total_rows = active_rows.len();
    let confirmed_map = gateway_catalogue::active_tasks(
        |offset, limit| {
            let slice: Vec<Value> = active_rows
                .iter()
                .skip(offset)
                .take(limit)
                .cloned()
                .collect();
            std::future::ready(Ok(json!({
                "tasks": slice,
                "available": total_rows
            })))
        },
        total_rows.max(1),
    )
    .await
    .map_err(|e: ReadError| RuntimeError::Catalogue(format!("{e:?}")))?;
    Ok(confirmed_map.into_values().collect())
}

pub(super) fn withdrawals(
    cached: &BTreeMap<String, CachedGap>,
    merged: &MergedCatalogue,
    desks: &[DeskSnapshot<'_>],
    now: f64,
) -> Vec<CachedGap> {
    // A discarded prefix may leave only the cache identifying an import's
    // desk. Stage all confirmed withdrawals before fetching any detail so
    // a 429 cannot leave later IDs dispatchable. For IDs in published
    // history the normal scan also writes the refreshed row when reached.
    let mut cached_batch = Vec::new();
    for (id, entry) in cached {
        if entry.needs_priority_check()
            && !merged.items.get(id).is_some_and(|item| item.listed)
            && desks.iter().any(|desk| desk.problem == entry.problem)
        {
            let mut withdrawn = entry.clone();
            withdrawn.listed = false;
            record_block(&mut withdrawn.metadata, entry.detail_block(), false);
            withdrawn.updated_at = now;
            cached_batch.push(withdrawn);
        }
    }
    cached_batch
}
