use super::*;

#[tokio::test]
async fn distribution_post_success_then_ledger_crash_reuses_frozen_body_once() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        expected_distribution: Some(ExpectedDistribution {
            desk: "D1".into(),
            gap: "L-ledger-crash".into(),
            submission_id: "R-ledger-crash".into(),
            run_id: 7,
            version: 1,
            total: 5_000_000,
        }),
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("ledger-crash.db"), &host_url, &site_url);
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime.store.save_roster(&roster).unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-ledger-crash".into(),
                task_id: "L-ledger-crash".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
                captured_at: 1.0,
                gap: Some("L-ledger-crash".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();

    // Fault injection at the local commit boundary: the distributions POST
    // succeeds, but the append-only ledger insert aborts.
    let conn = rusqlite::Connection::open(&config.db_path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_ledger_insert BEFORE INSERT ON score_ledger_events \
         BEGIN SELECT RAISE(ABORT, 'injected ledger commit failure'); END;",
    )
    .unwrap();
    drop(conn);

    let first = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(first["applied"], 0);
    assert_eq!(first["reversed"], 0);
    assert_eq!(first["errors"], 1);
    assert_eq!(first["host_events_pushed"], 0);
    assert!(runtime.store.list_ledger_events().unwrap().is_empty());
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_calls, 1);
        assert_eq!(gb.distribution_bodies.len(), 1);
        assert!(
            gb.distribution_validation_errors.is_empty(),
            "{:?}",
            gb.distribution_validation_errors
        );
        let body = &gb.distribution_bodies[0];
        assert_eq!(body["contract_version"], 1);
        assert_eq!(body["desk"], "D1");
        assert_eq!(body["gap"], "L-ledger-crash");
        assert_eq!(body["submission_id"], "R-ledger-crash");
        assert_eq!(body["run_id"], 7);
        assert_eq!(body["version"], 1);
        assert_eq!(body["total"], 5_000_000);
        assert_eq!(body["members"].as_array().unwrap().len(), 2);
    }
    let pass_after_crash = runtime
        .store
        .load_staged_pass("D1", "R-ledger-crash")
        .unwrap()
        .unwrap();
    assert!(!pass_after_crash.confirmed);
    assert!(!pass_after_crash.reported);
    assert_eq!(pass_after_crash.report_attempts, 1);
    let frozen_body = pass_after_crash
        .frozen_request_body
        .clone()
        .expect("frozen request body must be persisted before the first POST");
    let frozen_value: Value = serde_json::from_str(&frozen_body).unwrap();
    assert_eq!(
        frozen_value,
        gb_state.lock().unwrap().distribution_bodies[0]
    );
    drop(runtime);

    // Restart after removing the injected ledger fault.
    let conn = rusqlite::Connection::open(&config.db_path).unwrap();
    conn.execute("DROP TRIGGER reject_ledger_insert", [])
        .unwrap();
    drop(conn);
    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    let second = recovered.settle_tick(&[], 3.0).await.unwrap();
    assert_eq!(second["applied"], 1);
    assert_eq!(second["reversed"], 0);
    assert_eq!(second["errors"], 0);
    assert_eq!(second["host_events_pushed"], 2);
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_calls, 2);
        assert_eq!(gb.distribution_bodies.len(), 2);
        // The retry after restart reuses the exact frozen body, bit-for-bit at
        // the JSON value level (desk/submission_id/run_id/version/total/members).
        assert_eq!(gb.distribution_bodies[0], gb.distribution_bodies[1]);
        assert_eq!(gb.distribution_bodies[1], frozen_value);
        assert!(
            gb.distribution_validation_errors.is_empty(),
            "{:?}",
            gb.distribution_validation_errors
        );
    }
    let ledger = recovered.store.list_ledger_events().unwrap();
    assert_eq!(ledger.len(), 2);
    assert!(ledger.iter().all(|event| event.source == "problem_pass"));
    assert!(ledger.iter().all(|event| event.reversal_of.is_none()));
    assert!(ledger.iter().any(
        |event| event.idempotency_key == "D1:R-ledger-crash:settle:alice"
            && (event.points - 3.0).abs() < 1e-9
    ));
    assert!(ledger.iter().any(
        |event| event.idempotency_key == "D1:R-ledger-crash:settle:bob"
            && (event.points - 2.0).abs() < 1e-9
    ));
    assert_eq!(recovered.store.unpushed_ledger_events().unwrap().len(), 0);
    let balances = recovered.store.member_balances().unwrap();
    assert!((balances["alice"] - 3.0).abs() < 1e-9);
    assert!((balances["bob"] - 2.0).abs() < 1e-9);
    {
        let host = host_state.lock().unwrap();
        assert_eq!(host.settlement_events.len(), 2);
        let keys: BTreeSet<&str> = host
            .settlement_events
            .iter()
            .filter_map(|event| event["idempotency_key"].as_str())
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from([
                "D1:R-ledger-crash:settle:alice",
                "D1:R-ledger-crash:settle:bob",
            ])
        );
    }
    let pass_after = recovered
        .store
        .load_staged_pass("D1", "R-ledger-crash")
        .unwrap()
        .unwrap();
    assert!(pass_after.confirmed);
    assert!(pass_after.reported);
    assert_eq!(pass_after.report_attempts, 1);
    assert_eq!(
        pass_after.frozen_request_body.as_deref(),
        Some(frozen_body.as_str())
    );
    drop(recovered);

    // A later restart and settle tick must not POST, reverse, or double-book.
    let mut settled = AdapterRuntime::open(config).unwrap();
    let third = settled.settle_tick(&[], 4.0).await.unwrap();
    assert_eq!(third["applied"], 0);
    assert_eq!(third["reversed"], 0);
    assert_eq!(third["host_events_pushed"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 2);
    assert_eq!(settled.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(settled.store.unpushed_ledger_events().unwrap().len(), 0);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn distribution_request_body_matches_published_contract() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        expected_distribution: Some(ExpectedDistribution {
            desk: "D1".into(),
            gap: "L-contract-body".into(),
            submission_id: "R-contract-body".into(),
            run_id: 7,
            version: 1,
            total: 5_000_000,
        }),
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("contract-body.db"), &host_url, &site_url);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime
        .store
        .save_roster(&BTreeMap::from([
            ("alice".into(), (101, "alice-gh".into())),
            ("bob".into(), (102, "bob-gh".into())),
        ]))
        .unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-contract-body".into(),
                task_id: "L-contract-body".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.4), ("bob".into(), 0.6)]),
                captured_at: 1.0,
                gap: Some("L-contract-body".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();

    let out = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(out["applied"], 1);
    let gb = gb_state.lock().unwrap();
    assert_eq!(gb.distribution_calls, 1);
    assert!(
        gb.distribution_validation_errors.is_empty(),
        "{:?}",
        gb.distribution_validation_errors
    );
    let body = gb
        .last_distribution_body
        .clone()
        .expect("mock must record the distributions request body");
    assert_eq!(
        body,
        json!({
            "contract_version": 1,
            "desk": "D1",
            "gap": "L-contract-body",
            "submission_id": "R-contract-body",
            "run_id": 7,
            "version": 1,
            "total": 5_000_000,
            "members": [
                {"uid": 101, "login": "alice-gh", "weight": 2_000_000},
                {"uid": 102, "login": "bob-gh", "weight": 3_000_000}
            ]
        })
    );
    assert_eq!(
        body["members"][0]["weight"].as_u64().unwrap()
            + body["members"][1]["weight"].as_u64().unwrap(),
        body["total"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn mock_distribution_endpoint_rejects_contract_violations() {
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let site = GoldbachSiteClient::new(Url::parse(&site_url).unwrap(), None).unwrap();
    let base = json!({
        "contract_version": 1,
        "desk": "D1",
        "gap": "L-contract",
        "submission_id": "R-contract",
        "run_id": 1,
        "version": 1,
        "total": 1000,
        "members": [{"uid": 101, "login": "alice-gh", "weight": 1000}]
    });

    let mut cases: Vec<(&str, Value)> = Vec::new();
    let mut bad = base.clone();
    bad["contract_version"] = json!(2);
    cases.push(("contract_version", bad));
    let mut bad = base.clone();
    bad["desk"] = json!("D:1");
    cases.push(("colon desk", bad));
    let mut bad = base.clone();
    bad["desk"] = json!("");
    cases.push(("empty desk", bad));
    let mut bad = base.clone();
    bad["gap"] = json!("");
    cases.push(("empty gap", bad));
    let mut bad = base.clone();
    bad["submission_id"] = json!("");
    cases.push(("empty submission_id", bad));
    let mut bad = base.clone();
    bad["run_id"] = json!(0);
    cases.push(("zero run_id", bad));
    let mut bad = base.clone();
    bad["version"] = json!(0);
    cases.push(("zero version", bad));
    let mut bad = base.clone();
    bad["total"] = json!(0);
    cases.push(("zero total", bad));
    let mut bad = base.clone();
    bad["total"] = json!(999);
    cases.push(("weight sum above total", bad));
    let mut bad = base.clone();
    bad["members"] = json!([]);
    cases.push(("empty members", bad));
    let mut bad = base.clone();
    bad["members"][0]["weight"] = json!(0);
    cases.push(("zero weight", bad));
    let mut bad = base.clone();
    bad["members"][0]["login"] = json!("");
    cases.push(("empty login", bad));
    let mut bad = base.clone();
    bad["members"] = json!([
        {"uid": 101, "login": "alice-gh", "weight": 600},
        {"uid": 101, "login": "alice-gh-2", "weight": 400}
    ]);
    cases.push(("duplicate uid", bad));
    let mut bad = base.clone();
    bad.as_object_mut().unwrap().remove("gap");
    cases.push(("missing field", bad));
    let mut bad = base.clone();
    bad["extra"] = json!(true);
    cases.push(("extra field", bad));

    for (label, bad) in &cases {
        let err = site
            .post_distribution(SIGNER_UID, REPORT_SECRET, 100, &bad.to_string())
            .await
            .unwrap_err();
        assert!(
            matches!(err, TransportError::HttpStatus { status: 400, .. }),
            "{label}: {err:?}"
        );
    }
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_calls, cases.len());
        assert_eq!(gb.distribution_validation_errors.len(), cases.len());
        assert_eq!(gb.distribution_bodies.len(), cases.len());
        assert!(gb.last_distribution_body.is_some());
    }

    // The same endpoint accepts a well-formed contract body.
    let outcome = site
        .post_distribution(SIGNER_UID, REPORT_SECRET, 100, &base.to_string())
        .await
        .unwrap();
    assert_eq!(outcome, ReportOutcome::Pending);
    let gb = gb_state.lock().unwrap();
    assert_eq!(gb.distribution_calls, cases.len() + 1);
    assert_eq!(gb.distribution_validation_errors.len(), cases.len());
    assert_eq!(gb.last_distribution_body, Some(base));
}
