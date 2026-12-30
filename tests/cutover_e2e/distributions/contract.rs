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
