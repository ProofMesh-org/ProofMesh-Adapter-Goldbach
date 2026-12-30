use super::*;

fn seed_bound_events(
    db: &std::path::Path,
    url: &str,
) -> pm_goldbach_adapter::cutover_store::CutoverStore {
    let cfg = test_config(db.to_owned(), url, "http://127.0.0.1:1");
    AdapterRuntime::open(cfg).unwrap();
    seed_pending_events(db)
}

#[tokio::test]
async fn settlement_requires_exact_host_ack_before_marking_pushed_even_across_restart() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("ack.sqlite3");
    let store = seed_bound_events(&db, &url);
    let first = &store.unpushed_ledger_events().unwrap()[0];
    let mut cfg = test_config(db, &url, "http://127.0.0.1:1");
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    // Simulate Host commit followed by a lost, incomplete, stale, or provisional reply.
    let valid = json!({"event_id":first.event_id, "idempotency_key":first.idempotency_key,"deduplicated":true});
    let mut wrong_id = valid.clone();
    wrong_id["event_id"] = json!("stale");
    let mut wrong_key = valid.clone();
    wrong_key["idempotency_key"] = json!("another:member");
    let mut bad_flag = valid.clone();
    bad_flag["deduplicated"] = json!("true");
    let cases = [
        (StatusCode::OK, json!({"ok":true})),
        (StatusCode::OK, wrong_id),
        (StatusCode::OK, wrong_key),
        (StatusCode::OK, bad_flag),
        (StatusCode::ACCEPTED, valid),
    ];
    for reply in cases {
        host.lock().unwrap().settlement_reply = Some(reply);
        let out = rt.settle_tick(&[], 100.0).await.unwrap();
        assert_eq!(out["host_push_errors"], 1);
        assert_eq!(out["host_events_pushed"], 0);
        assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
        assert_eq!(host.lock().unwrap().settlement_events.len(), 1);
    }
    drop(rt);
    let mut restarted = AdapterRuntime::open(cfg).unwrap();
    let recovered = restarted.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(recovered["host_events_pushed"], 2);
    assert_eq!(recovered["host_push_errors"], 0);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
    assert_eq!(
        restarted.settle_tick(&[], 300.0).await.unwrap()["host_events_pushed"],
        0
    );
    assert_eq!(host.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn separate_credential_only_for_roster_and_settlements_never_falls_back_on_rejection() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("auth.sqlite3");
    let store = seed_bound_events(&db, &url);
    let mut cfg = test_config(db, &url, "http://127.0.0.1:1");
    cfg.settlement_token = Some("settle-only".into());
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    // The mock initially accepts only the owner token. A fallback would hide the error.
    let rejected = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(rejected["host_push_errors"], 1);
    assert_eq!(rejected["host_events_pushed"], 0);
    assert_eq!(host.lock().unwrap().settlement_attempts, 1);
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    {
        let mut h = host.lock().unwrap();
        h.settlement_token = Some("settle-only");
        h.saw_bad_auth = false;
    }
    let recovered = rt.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(recovered["host_events_pushed"], 2);
    assert_eq!(recovered["host_push_errors"], 0);
    rt.host.get_project("goldbach").await.unwrap();
    assert!(!host.lock().unwrap().saw_bad_auth);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
}

#[tokio::test]
async fn settle_cli_reads_dedicated_token_and_rejects_blank_without_contacting_host() {
    let state = Arc::new(Mutex::new(MockHostState {
        settlement_token: Some("settle-only"),
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("cli.sqlite3");
    let store = seed_bound_events(&db, &url);
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    cmd.env_clear()
        .env("PROOFMESH_BASE_URL", &url)
        .env("PROOFMESH_WRITER_ID", "adapter-1")
        .env("PROOFMESH_PROJECT_ID", "goldbach")
        .env("PROOFMESH_TOKEN", HOST_TOKEN)
        .env(
            "PROOFMESH_SETTLEMENT_SINK_URL",
            format!("{url}/api/v4/projects/goldbach/settlements"),
        )
        .env("PROOFMESH_ADAPTER_DB_PATH", &db)
        .env("PROOFMESH_SETTLEMENT_TOKEN", "")
        .arg("settle");
    let (mut cmd, invalid) = tokio::task::spawn_blocking(move || {
        let out = cmd.output().unwrap();
        (cmd, out)
    })
    .await
    .unwrap();
    assert!(!invalid.status.success());
    assert_eq!(state.lock().unwrap().requests, 0);
    let output = tokio::task::spawn_blocking(move || {
        cmd.env("PROOFMESH_SETTLEMENT_TOKEN", "settle-only")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("settle-only"));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("settle-only"));
    let ack: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(ack["host_events_pushed"], 2);
    assert_eq!(ack["host_push_errors"], 0);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
    assert!(!state.lock().unwrap().saw_bad_auth);
}

#[tokio::test]
async fn parked_settle_tick_drains_unpushed_ledger_to_host_settlements() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("parked-drain.sqlite3");

    let store = seed_bound_events(&db_path, &host_url);

    // Open runtime in parked mode (`report_secret: None, report_signer_uid: None`)
    // with `settlement_sink_url` pointing to Host `POST /api/v4/projects/goldbach/settlements`.
    let mut cfg = test_config(db_path, &host_url, &site_url);
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    let mut old = AdapterRuntime::open(cfg.clone()).unwrap();
    cfg.writer_id = "adapter-2".into();
    cfg.writer_epoch += 1;
    let mut rt = AdapterRuntime::open(cfg).unwrap();

    assert_fenced(old.settle_tick(&[], 100.0).await);
    assert_eq!(host_state.lock().unwrap().requests, 0);
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["state"], "parked");
    assert_eq!(out["host_events_pushed"], 2);
    assert_eq!(out["host_push_errors"], 0);
    assert!(rt.store.unpushed_ledger_events().unwrap().is_empty());
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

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
