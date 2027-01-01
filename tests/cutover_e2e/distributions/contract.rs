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

fn pool_roster() -> Roster {
    BTreeMap::from([("alice".into(), (101, "alice-gh".into()))])
}

fn pool_pass(desk: &str) -> StagedProblemPass {
    StagedProblemPass {
        desk: Some(desk.into()),
        receipt_key: "R-pool".into(),
        task_id: "L-pool".into(),
        gap: Some("L-pool".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    }
}

#[tokio::test]
async fn pending_pool_survives_the_error_limit_and_restart_then_posts_once() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let site = Arc::new(Mutex::new(MockGoldbachState {
        force_500: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let (site_url, _s) = spawn_router(mock_goldbach_router(site.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("pending.db"), &host_url, &site_url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.store.save_roster(&pool_roster()).unwrap();
    let pass = pool_pass("D1");
    rt.store.stage_pass(&pass, 1.0).unwrap();

    // A real error still counts. Pending must neither spend nor reset that budget.
    assert_eq!(rt.settle_tick(&[], 2.0).await.unwrap()["errors"], 1);
    site.lock().unwrap().force_500 = false;
    let mut now = 3.0;
    for i in 0..=MAX_REPORT_ATTEMPTS {
        let tick = rt.settle_tick(&[], now).await.unwrap();
        assert_eq!(tick["pending"], 1, "pending poll {i}");
        assert_eq!(tick["errors"], 0);
        now += 905.; // Beyond the maximum poll delay.
    }
    let saved = rt.store.load_staged_pass("D1", "R-pool").unwrap().unwrap();
    assert_eq!(saved.report_attempts, 1);
    assert!(!saved.report_stuck && !saved.reported && !saved.confirmed);
    assert!(rt.store.list_ledger_events().unwrap().is_empty());
    drop(rt);

    {
        let mut gb = site.lock().unwrap();
        gb.verdict_status = "posted".into();
        gb.awards = vec![(101, 5)];
    }
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    assert_eq!(rt.settle_tick(&[], now).await.unwrap()["applied"], 1);
    assert_eq!(rt.settle_tick(&[], now + 1.).await.unwrap()["applied"], 0);
    assert_eq!(rt.store.list_ledger_events().unwrap().len(), 1);
    assert_eq!(host.lock().unwrap().settlement_events.len(), 1);
    {
        let mut gb = site.lock().unwrap();
        let frozen: Value =
            serde_json::from_str(saved.frozen_request_body.as_ref().unwrap()).unwrap();
        assert_eq!(gb.distribution_calls, MAX_REPORT_ATTEMPTS as usize + 2);
        assert!(gb.distribution_bodies.iter().all(|body| *body == frozen));
        gb.verdict_status = "pending".into();
    }

    // An inconclusive explicit recheck cannot reopen an already posted pass.
    let recheck = rt.settle_tick(&[("D1", "R-pool")], now + 2.).await.unwrap();
    assert_eq!(recheck["pending"], 1);
    let posted = rt.store.load_staged_pass("D1", "R-pool").unwrap().unwrap();
    assert!(posted.confirmed && posted.reported && !posted.report_stuck);
    assert_eq!(posted.report_attempts, 1);
    assert_eq!(rt.store.list_ledger_events().unwrap().len(), 1);
}

#[tokio::test]
async fn pending_cooldown_survives_restart_and_does_not_block_new_work_or_override_429() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let site = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let (site_url, _s) = spawn_router(mock_goldbach_router(site.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("mixed.db"), &host_url, &site_url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.store.save_roster(&pool_roster()).unwrap();
    rt.store.stage_pass(&pool_pass("D1"), 1.).unwrap();
    assert_eq!(rt.settle_tick(&[], 10.).await.unwrap()["pending"], 1);
    drop(rt);

    // Same receipt, different desk. The new batch can progress immediately.
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.store.stage_pass(&pool_pass("D2"), 11.).unwrap();
    assert_eq!(rt.settle_tick(&[], 25.).await.unwrap()["pending"], 1);
    {
        let gb = site.lock().unwrap();
        assert_eq!(gb.distribution_calls, 2);
        assert_eq!(gb.distribution_bodies[1]["desk"], "D2");
    }
    let key = ("D1", "R-pool");
    let check = rt.settle_tick(&[key, key], 26.).await.unwrap();
    assert_eq!(check["pending"], 1);
    assert_eq!(site.lock().unwrap().distribution_bodies[2]["desk"], "D1");
    // D1 has now waited twice (minimum second delay 45s). D2's first
    // delay is at most 37.5s, so only D2 can poll at t=66.
    assert_eq!(rt.settle_tick(&[], 66.).await.unwrap()["pending"], 1);
    assert_eq!(site.lock().unwrap().distribution_bodies[3]["desk"], "D2");

    // Both batches are due, but a global Retry-After of 30 seconds must
    // stop this tick and block even explicit checks after a restart.
    site.lock().unwrap().force_429 = true;
    assert_eq!(
        rt.settle_tick(&[], 200.).await.unwrap()["rate_limited"],
        true
    );
    assert_eq!(site.lock().unwrap().distribution_attempts, 5);
    drop(rt);
    seed_pending_events(&cfg.db_path);
    {
        let mut gb = site.lock().unwrap();
        gb.force_429 = false;
        gb.verdict_status = "no_credit".into();
    }
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let before = host.lock().unwrap().requests;
    let blocked = rt.settle_tick(&[key], 215.).await.unwrap();
    assert_eq!(blocked["rate_limited"], true);
    assert_eq!(blocked["host_events_pushed"], 2);
    // Only the two Host pushes, no roster refresh or distribution attempt.
    assert_eq!(host.lock().unwrap().requests, before + 2);
    assert_eq!(site.lock().unwrap().distribution_attempts, 5);
    let resumed = rt.settle_tick(&[], 235.).await.unwrap();
    assert_eq!(resumed["rate_limited"], false);
    assert_eq!(resumed["applied"], 2);
    for desk in ["D1", "D2"] {
        let pass = rt.store.load_staged_pass(desk, "R-pool").unwrap().unwrap();
        assert!(pass.confirmed && pass.reported && !pass.report_stuck);
        assert_eq!(pass.report_attempts, 0);
    }
    let gb = site.lock().unwrap();
    assert_eq!(gb.distribution_calls, 6);
    assert_eq!(gb.distribution_bodies[4], gb.distribution_bodies[0]);
    assert_eq!(gb.distribution_bodies[5], gb.distribution_bodies[1]);
}

#[tokio::test]
async fn pending_poll_write_failure_is_local_and_does_not_block_host_drain() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let site = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host)).await;
    let (site_url, _s) = spawn_router(mock_goldbach_router(site.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("poll-failure.db");
    let mut rt = AdapterRuntime::open(test_config(db.clone(), &host_url, &site_url)).unwrap();
    let store = seed_pending_events(&db);
    store.save_roster(&pool_roster()).unwrap();
    let mut first = pool_pass("D1");
    first.report_attempts = 3;
    store.stage_pass(&first, 1.).unwrap();
    store.stage_pass(&pool_pass("D2"), 2.).unwrap();
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_poll BEFORE INSERT ON distribution_polls
        WHEN NEW.desk='D1' BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
    )
    .unwrap();

    let tick = rt.settle_tick(&[], 30.).await.unwrap();
    assert_eq!(tick["errors"], 1);
    assert_eq!(tick["pending"], 1);
    assert_eq!(tick["host_events_pushed"], 2);
    let saved = store.load_staged_pass("D1", "R-pool").unwrap().unwrap();
    assert_eq!(saved.report_attempts, 3);
    assert!(!saved.report_stuck);
    let frozen: Value = serde_json::from_str(saved.frozen_request_body.as_ref().unwrap()).unwrap();

    // D2 is cooling. Only D1 should replay its original frozen request.
    conn.execute_batch("DROP TRIGGER reject_poll").unwrap();
    site.lock().unwrap().verdict_status = "no_credit".into();
    assert_eq!(rt.settle_tick(&[], 31.).await.unwrap()["applied"], 1);
    let gb = site.lock().unwrap();
    assert_eq!(gb.distribution_calls, 3);
    assert_eq!(gb.distribution_bodies[0], frozen);
    assert_eq!(gb.distribution_bodies[1]["desk"], "D2");
    assert_eq!(gb.distribution_bodies[2], frozen);
}
