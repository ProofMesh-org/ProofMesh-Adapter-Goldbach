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
