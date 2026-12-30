use super::*;

#[test]
fn settlement_rejects_invalid_desk_missing_uid_nocredit_conflicts_and_mutating_ledger() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("settlement.sqlite3"),
    )
    .unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "a".into())),
        ("bob".into(), (102, "b".into())),
    ]);

    // 1. Colon in desk is forbidden.
    assert!(matches!(
        apply_report_result(
            &store,
            "D:1",
            "R-1",
            &ReportOutcome::NoCredit,
            &roster,
            10.0
        ),
        Err(StoreError::Query(_))
    ));

    // Stage valid batch with frozen body naming both 101 and 102.
    let pass = StagedProblemPass {
        receipt_key: "R-1".into(),
        task_id: "L-a".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 1.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101},{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into()), (102, "bob".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();

    // 2. Omitting a requested UID is rejected.
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-1",
            &ReportOutcome::Posted {
                awards: vec![(101, 5)]
            },
            &roster,
            10.0
        ),
        Err(StoreError::Query(_))
    ));
    // 3. Naming an unrequested UID is rejected.
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-1",
            &ReportOutcome::Posted {
                awards: vec![(101, 3), (102, 2), (999, 1)]
            },
            &roster,
            10.0
        ),
        Err(StoreError::Query(_))
    ));
    // 4. Valid Posted succeeds, then NoCredit replay is rejected.
    apply_report_result(
        &store,
        "D1",
        "R-1",
        &ReportOutcome::Posted {
            awards: vec![(101, 3), (102, 2)],
        },
        &roster,
        10.0,
    )
    .unwrap();
    assert!(matches!(
        apply_report_result(&store, "D1", "R-1", &ReportOutcome::NoCredit, &roster, 11.0),
        Err(StoreError::Conflict(_))
    ));

    // 5. NoCredit batch rejects subsequent Posted or Reversed replay.
    let pass_nc = StagedProblemPass {
        receipt_key: "R-nc".into(),
        task_id: "L-b".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 2.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass_nc, 2.0).unwrap();
    apply_report_result(
        &store,
        "D1",
        "R-nc",
        &ReportOutcome::NoCredit,
        &roster,
        12.0,
    )
    .unwrap();
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-nc",
            &ReportOutcome::Posted {
                awards: vec![(101, 1)]
            },
            &roster,
            13.0
        ),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        apply_report_result(
            &store,
            "D1",
            "R-nc",
            &ReportOutcome::Reversed,
            &roster,
            14.0
        ),
        Err(StoreError::Conflict(_))
    ));

    // 6. SQLite trigger enforces append-only score_ledger_events.
    let conn = rusqlite::Connection::open(store.path()).unwrap();
    assert!(conn.execute("DELETE FROM score_ledger_events", []).is_err());
    assert!(conn
        .execute("UPDATE score_ledger_events SET points = 999.0", [])
        .is_err());
}

#[tokio::test]
async fn settle_tick_isolates_poisoned_batch_and_still_settles_and_pushes_healthy_batches() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 5)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("poison_settle.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    // Batch 1 (`R-bad`) expects UIDs {101, 102}, so response awarding only {101} fails with StoreError::Query.
    let bad_pass = StagedProblemPass {
        receipt_key: "R-bad".into(),
        task_id: "L-bad".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 10.0,
        gap: Some("L-bad".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&bad_pass, 10.0).unwrap();

    // Batch 2 (`R-good`) expects only UID {101} and MUST still settle and push to Host!
    let good_pass = StagedProblemPass {
        receipt_key: "R-good".into(),
        task_id: "L-good".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 20.0,
        gap: Some("L-good".into()),
        run_id: Some(2),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&good_pass, 20.0).unwrap();

    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["errors"], 1);
    assert_eq!(out["applied"], 1);
    assert_eq!(out["host_events_pushed"], 1);

    let bad_after = rt.store.load_staged_pass("D1", "R-bad").unwrap().unwrap();
    assert_eq!(bad_after.report_attempts, 1);
    assert!(!bad_after.confirmed);
    let good_after = rt.store.load_staged_pass("D1", "R-good").unwrap().unwrap();
    assert!(good_after.confirmed);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 1);
}

#[test]
fn settlement_defensively_reverses_unreversed_ledger_before_resettle() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("defensive_rev.sqlite3");
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(&db_path).unwrap();
    let roster: Roster = BTreeMap::from([("alice".into(), (101, "a".into()))]);

    let pass = StagedProblemPass {
        receipt_key: "R-def".into(),
        task_id: "L-def".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 1.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();

    // First settle 10 points.
    apply_report_result(
        &store,
        "D1",
        "R-def",
        &ReportOutcome::Posted {
            awards: vec![(101, 10)],
        },
        &roster,
        10.0,
    )
    .unwrap();

    // Simulate a legacy/corrupted staging flag marked `reversed` WITHOUT ledger reversal rows.
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let mut legacy = store.load_staged_pass("D1", "R-def").unwrap().unwrap();
    legacy.confirmed_verdict = Some("reversed".into());
    conn.execute(
        "UPDATE staged_passes SET data_json=?1 WHERE desk='D1' AND receipt_key='R-def'",
        [serde_json::to_string(&legacy).unwrap()],
    )
    .unwrap();
    drop(conn);

    // Re-settling as 4 points MUST defensively reverse the 10-point row first, then book :g2 = 4.
    apply_report_result(
        &store,
        "D1",
        "R-def",
        &ReportOutcome::Posted {
            awards: vec![(101, 4)],
        },
        &roster,
        20.0,
    )
    .unwrap();
    let balances = store.member_balances().unwrap();
    assert!((balances["alice"] - 4.0).abs() < 1e-9);
    let events = store.list_ledger_events().unwrap();
    assert_eq!(events.iter().filter(|e| e.source == "reversal").count(), 1);
    assert!(events
        .iter()
        .any(|e| e.idempotency_key == "D1:R-def:settle:alice:g2" && (e.points - 4.0).abs() < 1e-9));
}

#[test]
fn apply_report_result_commits_reported_atomically_and_cas_rejects_stale_version() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("cas-settle.sqlite3"),
    )
    .unwrap();
    let roster: Roster = BTreeMap::from([("alice".into(), (101, "alice-gh".into()))]);
    let pass = StagedProblemPass {
        receipt_key: "R-cas".into(),
        task_id: "L-cas".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 1.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();
    let loaded1 = store.load_staged_pass("D1", "R-cas").unwrap().unwrap();
    assert_eq!(loaded1.row_version, 1);

    apply_report_result(
        &store,
        "D1",
        "R-cas",
        &ReportOutcome::Posted {
            awards: vec![(101, 5)],
        },
        &roster,
        10.0,
    )
    .unwrap();
    let loaded2 = store.load_staged_pass("D1", "R-cas").unwrap().unwrap();
    assert!(loaded2.confirmed);
    assert!(loaded2.reported);
    assert!(!loaded2.report_stuck);
    assert_eq!(loaded2.row_version, 2);

    // Stale expected_version fails with StoreError::Conflict; current version succeeds.
    assert!(matches!(
        store.update_pass_transport("D1", "R-cas", 1, true, 1, false, None, None, 11.0),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .update_pass_transport("D1", "R-cas", 2, true, 1, false, None, None, 11.0)
            .unwrap(),
        Some(3)
    );
}
