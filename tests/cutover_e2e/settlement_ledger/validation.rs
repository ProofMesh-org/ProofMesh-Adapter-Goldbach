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
