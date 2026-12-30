#[tokio::test]
async fn settlement_sink_409_skips_dependent_reversal_without_hol_blocking_unrelated_events() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("hol-409.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    // Batch 1 (alice): posted then reversed -> creates parent event E1 + dependent reversal R1.
    let pass1 = StagedProblemPass {
        receipt_key: "R-conflict".into(),
        task_id: "L-conflict".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 10.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&pass1, 10.0).unwrap();
    apply_report_result(
        &rt.store,
        "D1",
        "R-conflict",
        &ReportOutcome::Posted {
            awards: vec![(101, 5)],
        },
        &roster,
        10.0,
    )
    .unwrap();
    apply_report_result(
        &rt.store,
        "D1",
        "R-conflict",
        &ReportOutcome::Reversed,
        &roster,
        20.0,
    )
    .unwrap();

    // Batch 2 (bob): unrelated event E2 created after E1 and R1.
    let pass2 = StagedProblemPass {
        receipt_key: "R-unrelated".into(),
        task_id: "L-unrelated".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("bob".into(), 1.0)]),
        captured_at: 30.0,
        frozen_request_body: Some(r#"{"members":[{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(102, "bob".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&pass2, 30.0).unwrap();
    apply_report_result(
        &rt.store,
        "D1",
        "R-unrelated",
        &ReportOutcome::Posted {
            awards: vec![(102, 7)],
        },
        &roster,
        30.0,
    )
    .unwrap();

    // Reject E1 with HTTP 409 Conflict; R1 must be skipped (dependent), E2 must succeed!
    host_state.lock().unwrap().settlement_reject_keys.insert(
        "D1:R-conflict:settle:alice".into(),
        (StatusCode::CONFLICT, Value::Null),
    );

    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["host_events_pushed"], 1);
    assert_eq!(out["host_push_errors"], 1);

    {
        let host = host_state.lock().unwrap();
        assert_eq!(host.settlement_events.len(), 1);
        assert_eq!(
            host.settlement_events[0]["idempotency_key"],
            "D1:R-unrelated:settle:bob"
        );
    }

    let remaining = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(remaining.len(), 2);
    assert!(remaining
        .iter()
        .any(|e| e.idempotency_key == "D1:R-conflict:settle:alice"));
    assert!(remaining.iter().any(|e| e.source == "reversal"));
}

#[tokio::test]
async fn settle_tick_counts_non_429_transport_errors_and_marks_stuck_after_max_attempts() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        force_500: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("nb-j4-03.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    rt.store
        .save_roster(&BTreeMap::from([(
            "alice".into(),
            (101, "alice-gh".into()),
        )]))
        .unwrap();
    let pass = StagedProblemPass {
        receipt_key: "R-500".into(),
        task_id: "L-err-500".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 10.0,
        gap: Some("L-err-500".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&pass, 10.0).unwrap();

    for attempt in 1..=MAX_REPORT_ATTEMPTS {
        let out = rt.settle_tick(&[], 100.0 + attempt as f64).await.unwrap();
        assert_eq!(out["errors"], 1, "attempt {attempt}");
        assert_eq!(out["rate_limited"], false);
        assert_eq!(out["host_push_errors"], 0);
        let stored = rt.store.load_staged_pass("D1", "R-500").unwrap().unwrap();
        assert_eq!(stored.report_attempts, attempt);
        assert_eq!(stored.report_stuck, attempt >= MAX_REPORT_ATTEMPTS);
    }

    // Once report_stuck == true, subsequent normal ticks skip it with 0 new errors.
    let after = rt.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(after["errors"], 0);
    let stuck = rt.store.load_staged_pass("D1", "R-500").unwrap().unwrap();
    assert_eq!(stuck.report_attempts, MAX_REPORT_ATTEMPTS);
    assert!(stuck.report_stuck);
}
