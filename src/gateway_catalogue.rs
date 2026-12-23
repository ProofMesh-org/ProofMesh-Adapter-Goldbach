//! Pure counterpart of the legacy gateway's `catalogue_items` merge.
//! Discovery precedes selection, public detail checks and any Host updates.

use crate::{goldbach_sync::ExternalState, is_goldbach_gap_id};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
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

// --- Two-pass active_tasks scan ported from pm-service::goldbach::catalogue ---
const PAGE: usize = 100;
#[derive(Debug, PartialEq)]
pub enum ReadError {
    Unavailable,
    RateLimited(f64),
    InvalidPage,
    Duplicate,
    Changed,
    Limit,
}

/// The transport supplies a desk-specific page reader. A failed or cancelled
/// read discards the entire scan. Offset zero is the only safe restart point.
pub async fn active_tasks<F, Fut>(
    mut fetch: F,
    max_tasks: usize,
) -> Result<BTreeMap<String, Value>, ReadError>
where
    F: FnMut(usize, usize) -> Fut,
    Fut: Future<Output = Result<Value, ReadError>>,
{
    let (first, multi) = scan(&mut fetch, max_tasks).await?;
    if !multi {
        return Ok(first);
    }
    let (confirmed, _) = scan(&mut fetch, max_tasks).await?;
    if !first.keys().eq(confirmed.keys()) {
        return Err(ReadError::Changed);
    }
    Ok(confirmed)
}
async fn scan<F, Fut>(
    fetch: &mut F,
    max_tasks: usize,
) -> Result<(BTreeMap<String, Value>, bool), ReadError>
where
    F: FnMut(usize, usize) -> Fut,
    Fut: Future<Output = Result<Value, ReadError>>,
{
    let mut expected = None;
    let mut tasks = BTreeMap::new();
    loop {
        let offset = tasks.len();
        let mut page = fetch(offset, PAGE).await?;
        let total = match page.get("available") {
            None | Some(Value::Null) => None,
            Some(n) => Some(
                n.as_u64()
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(ReadError::InvalidPage)?,
            ),
        };
        if expected.is_some() && expected != total {
            return Err(ReadError::Changed);
        }
        expected = total;
        let rows = page
            .get_mut("tasks")
            .and_then(Value::as_array_mut)
            .ok_or(ReadError::InvalidPage)?;
        let len = rows.len();
        if len > PAGE
            || offset.saturating_add(len) > max_tasks
            || total.is_some_and(|n| n > max_tasks)
        {
            return Err(ReadError::Limit);
        }
        for row in rows.drain(..) {
            let id = row["id"]
                .as_str()
                .filter(|s| s.len() <= 200 && is_goldbach_gap_id(s))
                .ok_or(ReadError::InvalidPage)?
                .to_owned();
            if tasks.insert(id, row).is_some() {
                return Err(ReadError::Duplicate);
            }
        }
        if let Some(n) = total {
            if tasks.len() > n || (len == 0 && tasks.len() != n) {
                return Err(ReadError::InvalidPage);
            }
            if tasks.len() == n {
                return Ok((tasks, offset > 0));
            }
        } else if len < PAGE {
            return Ok((tasks, offset > 0));
        }
    }
}

#[cfg(test)]
mod active_tasks_tests {
    use super::*;
    use serde_json::json;
    use std::future::ready;
    #[tokio::test]
    async fn confirm_ids_and_use_second_pass_metadata() {
        let mut pages = [
            json!({"tasks":[{"id":"L-a"}],"available":2}),
            json!({"tasks":[{"id":"L-b"}],"available":2}),
            json!({"tasks":[{"id":"L-b"},{"id":"L-a","claims_closed":true}],"available":2}),
        ]
        .into_iter();
        let mut offsets = Vec::new();
        let rows = active_tasks(
            |offset, limit| {
                assert_eq!(limit, 100);
                offsets.push(offset);
                ready(Ok(pages.next().unwrap()))
            },
            2,
        )
        .await
        .unwrap();
        assert_eq!(offsets, [0, 1, 0]);
        assert_eq!(rows["L-a"]["claims_closed"], true);
    }
    #[tokio::test]
    async fn reject_partial_repeated_or_shifted_pages() {
        for (reply, error) in [
            (
                Err(ReadError::RateLimited(1200.)),
                ReadError::RateLimited(1200.),
            ),
            (Err(ReadError::Unavailable), ReadError::Unavailable),
            (
                Ok(json!({"tasks":[],"available":2})),
                ReadError::InvalidPage,
            ),
            (
                Ok(json!({"tasks":[{"id":"L-a"}],"available":2})),
                ReadError::Duplicate,
            ),
            (Ok(json!({"tasks":[],"available":3})), ReadError::Changed),
            (
                Ok(json!({"tasks":[{"id":"L-b"}],"available":2})),
                ReadError::Changed,
            ),
        ] {
            let mut pages = [
                Ok(json!({"tasks":[{"id":"L-a"}],"available":2})),
                reply,
                Ok(json!({"tasks":[{"id":"L-a"},{"id":"L-c"}],"available":2})),
            ]
            .into_iter();
            assert_eq!(
                active_tasks(|_, _| ready(pages.next().unwrap()), 20).await,
                Err(error)
            );
        }
        for _ in 0..2 {
            assert!(active_tasks(
                |offset, _| {
                    assert_eq!(offset, 0);
                    ready(Ok(json!({"tasks":[]})))
                },
                10
            )
            .await
            .unwrap()
            .is_empty());
        }
        assert_eq!(
            active_tasks(|_, _| ready(Ok(json!({"tasks":[],"available":1000}))), 100).await,
            Err(ReadError::Limit)
        );
    }

    #[tokio::test]
    async fn exact_page_without_total_requires_confirmation_and_bounds_both_passes() {
        let rows: Vec<_> = (0..PAGE)
            .map(|i| json!({"id":format!("L-item{i}")}))
            .collect();
        let full = json!({"tasks":rows});
        let empty = json!({"tasks":[]});
        let extra = json!({"tasks":[{"id":"L-extra"}]});
        for (last, result) in [
            (empty.clone(), Ok(PAGE)),
            (extra.clone(), Err(ReadError::Limit)),
        ] {
            let mut pages = [full.clone(), empty.clone(), full.clone(), last].into_iter();
            let mut offsets = Vec::new();
            let read = active_tasks(
                |offset, limit| {
                    assert_eq!(limit, PAGE);
                    offsets.push(offset);
                    ready(Ok(pages.next().unwrap()))
                },
                PAGE,
            )
            .await;
            assert_eq!(offsets, [0, PAGE, 0, PAGE]);
            assert_eq!(read.map(|rows| rows.len()), result);
        }
        let mut pages = [full, extra].into_iter();
        assert_eq!(
            active_tasks(|_, _| ready(Ok(pages.next().unwrap())), PAGE).await,
            Err(ReadError::Limit)
        );
    }

    #[tokio::test]
    async fn interrupted_confirmation_discards_both_passes() {
        let first = json!({"tasks":[{"id":"L-a"}],"available":2});
        let second = json!({"tasks":[{"id":"L-b"}],"available":2});
        let mut pages = [
            Ok(first.clone()),
            Ok(second),
            Ok(first),
            Err(ReadError::RateLimited(1200.)),
        ]
        .into_iter();
        let mut offsets = Vec::new();
        assert_eq!(
            active_tasks(
                |offset, _| {
                    offsets.push(offset);
                    ready(pages.next().unwrap())
                },
                2
            )
            .await,
            Err(ReadError::RateLimited(1200.))
        );
        assert_eq!(offsets, [0, 1, 0, 1]);
        let restarted = active_tasks(
            |offset, _| {
                assert_eq!(offset, 0);
                ready(Ok(json!({"tasks":[{"id":"L-fresh"}]})))
            },
            2,
        )
        .await
        .unwrap();
        assert_eq!(restarted.into_keys().collect::<Vec<_>>(), ["L-fresh"]);
    }

    #[test]
    fn merge_enforces_strict_desk_tag_in_multi_desk_and_non_goldbach_snapshots() {
        let rev = "0123456789abcdef0123456789abcdef01234567";
        let g_row = json!({"id": "L-g1", "status": "open"});
        let e_row = json!({"id": "L-e1", "status": "open"});
        let g_no_desk = json!({"catalogue_revision": rev, "gaps": [g_row.clone()]});
        let g_with_desk =
            json!({"desk": "goldbach", "catalogue_revision": rev, "gaps": [g_row.clone()]});
        let e_with_desk =
            json!({"desk": "erdos", "catalogue_revision": rev, "gaps": [e_row.clone()]});
        let e_wrong_desk =
            json!({"desk": "goldbach", "catalogue_revision": rev, "gaps": [e_row.clone()]});
        let empty_reg = json!({"catalogue_revision": rev, "gaps": []});
        let existing = BTreeSet::new();

        // Single-desk legacy goldbach without `desk` remains valid.
        assert!(merge(
            &[DeskSnapshot {
                problem: "goldbach",
                manifest: &g_no_desk,
                registry: &empty_reg,
                active: std::slice::from_ref(&g_row),
                available: Some(1),
            }],
            &existing,
            &Value::Null,
            100.0,
        )
        .is_ok());

        // Multi-desk rejects missing `desk` on goldbach OR mismatched `desk` on erdos.
        assert_eq!(
            merge(
                &[
                    DeskSnapshot {
                        problem: "goldbach",
                        manifest: &g_no_desk,
                        registry: &empty_reg,
                        active: std::slice::from_ref(&g_row),
                        available: Some(1),
                    },
                    DeskSnapshot {
                        problem: "erdos",
                        manifest: &e_with_desk,
                        registry: &empty_reg,
                        active: std::slice::from_ref(&e_row),
                        available: Some(1),
                    },
                ],
                &existing,
                &Value::Null,
                100.0,
            ),
            Err(MergeError::InvalidSnapshot)
        );
        assert_eq!(
            merge(
                &[
                    DeskSnapshot {
                        problem: "goldbach",
                        manifest: &g_with_desk,
                        registry: &empty_reg,
                        active: std::slice::from_ref(&g_row),
                        available: Some(1),
                    },
                    DeskSnapshot {
                        problem: "erdos",
                        manifest: &e_wrong_desk,
                        registry: &empty_reg,
                        active: std::slice::from_ref(&e_row),
                        available: Some(1),
                    },
                ],
                &existing,
                &Value::Null,
                100.0,
            ),
            Err(MergeError::InvalidSnapshot)
        );

        // Multi-desk with matching `desk` tags succeeds.
        let merged = merge(
            &[
                DeskSnapshot {
                    problem: "goldbach",
                    manifest: &g_with_desk,
                    registry: &empty_reg,
                    active: std::slice::from_ref(&g_row),
                    available: Some(1),
                },
                DeskSnapshot {
                    problem: "erdos",
                    manifest: &e_with_desk,
                    registry: &empty_reg,
                    active: std::slice::from_ref(&e_row),
                    available: Some(1),
                },
            ],
            &existing,
            &Value::Null,
            100.0,
        )
        .unwrap();
        assert_eq!(merged.items["L-g1"].problem, "goldbach");
        assert_eq!(merged.items["L-e1"].problem, "erdos");

        // Live goldbach-proofs-cli emits `"desk": {"assignments": {...}}`.
        let g_live = json!({
            "desk": {"assignments": {"L-g1": "working"}},
            "catalogue_revision": rev,
            "gaps": [g_row.clone()]
        });
        let e_live = json!({
            "desk": {"assignments": {}},
            "catalogue_revision": rev,
            "gaps": [e_row.clone()]
        });
        let merged_live = merge(
            &[
                DeskSnapshot {
                    problem: "goldbach",
                    manifest: &g_live,
                    registry: &empty_reg,
                    active: std::slice::from_ref(&g_row),
                    available: Some(1),
                },
                DeskSnapshot {
                    problem: "erdos",
                    manifest: &e_live,
                    registry: &empty_reg,
                    active: std::slice::from_ref(&e_row),
                    available: Some(1),
                },
            ],
            &existing,
            &Value::Null,
            100.0,
        )
        .unwrap();
        assert_eq!(merged_live.items["L-g1"].problem, "goldbach");
        assert_eq!(merged_live.items["L-e1"].problem, "erdos");

        // Malformed object or mismatched embedded desk slug is still rejected.
        for bad in [
            json!({"desk": {}, "catalogue_revision": rev, "gaps": [e_row.clone()]}),
            json!({"desk": {"assignments": {}, "problem": "goldbach"}, "catalogue_revision": rev, "gaps": [e_row.clone()]}),
        ] {
            assert_eq!(
                merge(
                    &[DeskSnapshot {
                        problem: "erdos",
                        manifest: &bad,
                        registry: &empty_reg,
                        active: std::slice::from_ref(&e_row),
                        available: Some(1),
                    }],
                    &existing,
                    &Value::Null,
                    100.0,
                ),
                Err(MergeError::InvalidSnapshot)
            );
        }
    }
}
