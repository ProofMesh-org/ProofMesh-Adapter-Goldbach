use super::{CatalogueItem, DeskSnapshot, MergeError, MergedCatalogue};
use crate::{goldbach_sync::ExternalState, is_goldbach_gap_id};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

fn index(rows: &[Value]) -> Result<BTreeMap<&str, &Value>, MergeError> {
    let mut entries = BTreeMap::new();
    for row in rows {
        let id = row["id"]
            .as_str()
            .filter(|id| id.len() <= 200 && is_goldbach_gap_id(id))
            .ok_or(MergeError::InvalidSnapshot)?;
        if ExternalState::parse(row).is_none() {
            return Err(MergeError::InvalidSnapshot);
        }
        if entries.insert(id, row).is_some() {
            return Err(MergeError::Duplicate);
        }
    }
    Ok(entries)
}

fn gaps(source: &Value) -> Result<BTreeMap<&str, &Value>, MergeError> {
    index(
        source["gaps"]
            .as_array()
            .ok_or(MergeError::InvalidSnapshot)?,
    )
}

/// Validate the manifest's desk declaration against the queried `problem`.
///
/// Supports both explicit string tags (`"desk": "erdos"`), the live
/// `goldbach-proofs-cli` `catalogue-status` object shape
/// (`"desk": {"assignments": {...}}`), and legacy single-desk `goldbach`
/// snapshots that omit `desk`.
pub(crate) fn manifest_matches_desk(manifest: &Value, problem: &str, strict_desk: bool) -> bool {
    if let Some(p) = manifest.get("problem").filter(|v| !v.is_null()) {
        if p.as_str() != Some(problem) {
            return false;
        }
    }
    match manifest.get("desk") {
        Some(Value::String(desk)) => desk == problem,
        Some(Value::Object(obj)) => {
            if !obj.get("assignments").is_some_and(Value::is_object) {
                return false;
            }
            for key in ["desk", "slug", "problem"] {
                if let Some(v) = obj.get(key).filter(|v| !v.is_null()) {
                    if v.as_str() != Some(problem) {
                        return false;
                    }
                }
            }
            true
        }
        None | Some(Value::Null) => !strict_desk && problem == "goldbach",
        _ => false,
    }
}

impl DeskSnapshot<'_> {
    /// Include empty desks. Active rows are already sorted by task ID by
    /// active_tasks, and can change independently of the published revision.
    pub(crate) fn scan_key(desks: &[Self]) -> String {
        let snapshots: BTreeMap<_, _> = desks
            .iter()
            .map(|desk| {
                (
                    desk.problem,
                    (&desk.manifest["catalogue_revision"], desk.active),
                )
            })
            .collect();
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &snapshots).expect("JSON snapshots serialize to SHA-256");
        format!("{:x}", hash.finalize())
    }

    fn validate(&self, multi_desk: bool) -> Result<&str, MergeError> {
        if self.problem.is_empty()
            || !self
                .problem
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || self.available.is_some_and(|n| n != self.active.len())
        {
            return Err(MergeError::InvalidSnapshot);
        }
        if !manifest_matches_desk(self.manifest, self.problem, multi_desk) {
            return Err(MergeError::InvalidSnapshot);
        }
        self.manifest["catalogue_revision"]
            .as_str()
            .filter(|s| {
                s.len() == 40
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or(MergeError::InvalidSnapshot)
    }
}

/// A compact registry can omit the statement. Only synthesize a contract
/// from the combined publication when both statement and file are present.
fn registered_gap(known: Option<&Value>, metadata: &Value) -> Option<Value> {
    let has_statement = |gap: &Value| gap["statement"].as_str().is_some_and(|s| !s.is_empty());
    let normalize_module = |mut gap: Value| -> Value {
        if !gap["module"].as_str().is_some_and(|s| !s.is_empty()) {
            if let Some(file) = gap["file"].as_str().filter(|s| !s.is_empty()) {
                let file = file.strip_prefix("lean/").unwrap_or(file);
                let module = file.strip_suffix(".lean").unwrap_or(file).replace('/', ".");
                gap["module"] = module.into();
            }
        }
        gap
    };
    if known.is_some_and(has_statement) {
        return known.cloned().map(normalize_module);
    }
    if !has_statement(metadata) {
        return known.cloned();
    }
    if metadata["file"].as_str().is_none_or(str::is_empty) {
        return known.cloned();
    }
    Some(normalize_module(metadata.clone()))
}

fn merge_publication(
    id: &str,
    row: &Value,
    summary: &Value,
    known: Option<&Value>,
) -> (Value, Option<Value>) {
    let mut fields = row.as_object().cloned().unwrap_or_default();
    if let Some(summary) = summary.as_object() {
        fields.extend(summary.clone());
    }
    let mut metadata = Value::Object(fields);
    metadata["id"] = id.into();
    let registered = registered_gap(known, &metadata);
    // A stale summary's false flag cannot reopen a task closed on the desk.
    for flag in [
        "proved",
        "resolved",
        "refutation",
        "answer_review",
        "claims_closed",
        "grace_period",
    ] {
        if row[flag] == true {
            metadata[flag] = true.into();
        }
    }
    let generated = id.contains("-cut-")
        || row["generated"] == true
        || summary["generated"] == true
        || registered
            .as_ref()
            .is_some_and(|gap| gap["generated"] == true);
    metadata["generated"] = generated.into();
    (metadata, registered)
}

fn first_seen_at(
    id: &str,
    prior: &Value,
    seen: &mut Map<String, Value>,
    listed: bool,
    now: f64,
) -> Result<Option<f64>, MergeError> {
    // Preserve the original JSON number, including integer zero, on replay.
    let stamp = if !prior["first_seen_at"].is_null() {
        prior["first_seen_at"].clone()
    } else if let Some(value) = seen.get(id).filter(|v| !v.is_null()) {
        value.clone()
    } else if listed {
        now.into()
    } else {
        return Ok(None);
    };
    let time = stamp
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0)
        .ok_or(MergeError::InvalidHistory)?;
    if listed {
        seen.insert(id.into(), stamp);
    }
    Ok(Some(time))
}

/// Merge a scoped set of desks with the Host catalogue and the previous
/// `goldbach_gateway_catalogue` document (null on first run). All inputs remain
/// untouched on error. The document's public details are independent of this merge.
pub fn merge(
    desks: &[DeskSnapshot<'_>],
    existing: &BTreeSet<String>,
    previous: &Value,
    now: f64,
) -> Result<MergedCatalogue, MergeError> {
    if !now.is_finite() || now < 0.0 {
        return Err(MergeError::InvalidTime);
    }
    let old = &previous["catalogue"];
    let seen = &previous["first_seen"];
    if [previous, old, seen]
        .iter()
        .any(|v| !v.is_null() && !v.is_object())
    {
        return Err(MergeError::InvalidHistory);
    }
    let mut first_seen = seen.as_object().cloned().unwrap_or_default();
    let mut items = BTreeMap::new();
    let mut problems = BTreeSet::new();
    let mut claimed_ids = BTreeSet::new();
    let multi_desk = desks.len() > 1;
    for desk in desks {
        let problem = desk.problem;
        let revision = desk.validate(multi_desk)?;
        if !problems.insert(problem) {
            return Err(MergeError::Duplicate);
        }
        let known = gaps(desk.registry)?;
        let published = gaps(desk.manifest)?;
        let active = index(desk.active)?;

        // Only listed IDs can introduce new tasks. Also revisit Host tasks
        // belonging to the desk, even those removed from both publications.
        let mut ids: BTreeSet<_> = active.keys().copied().collect();
        ids.extend(existing.iter().map(String::as_str).filter(|id| {
            known.contains_key(id) || published.contains_key(id) || old[id]["problem"] == problem
        }));
        for id in ids {
            // Reserve even a quarantined ID before skipping it, so desk
            // order cannot turn an old conflict into a new discovery.
            if !claimed_ids.insert(id) {
                return Err(MergeError::Duplicate);
            }
            let prior = &old[id];
            let row = active.get(id).copied().unwrap_or(&Value::Null);
            let summary = published.get(id).copied().unwrap_or(&Value::Null);
            let listed = !row.is_null();
            let registry_gap = known.get(id).copied();
            let (metadata, registered) = if !listed && summary.is_null() && registry_gap.is_none() {
                // Only the last confirmed contract remains. Its historical
                // claims flag is not evidence for a claims-only pause.
                if prior["refresh_failed"] == true {
                    continue;
                }
                if prior["gap"]["id"] != id || id.len() > 200 || !is_goldbach_gap_id(id) {
                    return Err(MergeError::InvalidHistory);
                }
                let generated = id.contains("-cut-") || prior["generated"] != false;
                let metadata =
                    serde_json::json!({"id":id,"generated":generated,"claims_closed":false});
                (metadata, Some(prior["gap"].clone()))
            } else {
                merge_publication(id, row, summary, registry_gap)
            };

            let ranking = if listed { row } else { prior };
            items.insert(
                id.into(),
                CatalogueItem {
                    problem: problem.into(),
                    revision: revision.into(),
                    registered,
                    listed,
                    metadata,
                    first_seen_at: first_seen_at(id, prior, &mut first_seen, listed, now)?,
                    points: ranking["points"].as_i64(),
                    readiness: ranking["readiness"].as_str().map(str::to_owned),
                },
            );
        }
    }
    let retained = existing
        .iter()
        .filter_map(|id| old.get(id).map(|entry| (id.clone(), entry.clone())))
        .collect();
    Ok(MergedCatalogue {
        items,
        first_seen,
        retained,
    })
}
