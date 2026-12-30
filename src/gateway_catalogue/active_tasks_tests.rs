use super::pagination::PAGE;
use super::*;
use serde_json::json;
use std::collections::BTreeSet;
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
    let e_with_desk = json!({"desk": "erdos", "catalogue_revision": rev, "gaps": [e_row.clone()]});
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
