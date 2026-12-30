#[tokio::test]
async fn accepted_intents_require_current_root_and_stable_delivery_binding() {
    let content = "theorem bound : True := trivial";
    let mut expired = accepted_delivery("goldbach", "L-expired", "del-expired", 1, content);
    expired["is_current"] = json!(false);
    let non_root = accepted_delivery("goldbach", "L-non-root", "del-non-root", 1, content);
    let mut unknown = accepted_delivery("goldbach", "L-missing", "del-missing", 1, content);
    unknown.as_object_mut().unwrap().remove("is_current");
    let mut state = MockHostState {
        deliveries: vec![expired, non_root, unknown],
        ..Default::default()
    };
    let mut work = current_work(&state, "goldbach", "L-non-root");
    work["spec"]["task_id"] = json!("L-other-root");
    state.work_overrides.insert("L-non-root".into(), work);
    let host_state = Arc::new(Mutex::new(state));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("stale-accepted.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let stale = rt.ingest_deliveries_tick(1_000).await.unwrap();
    assert_eq!(stale["ingested"], 0);
    assert!(rt.adapter.submissions.is_empty());

    host_state.lock().unwrap().deliveries = vec![accepted_delivery(
        "goldbach",
        "L-bound",
        "del-bound",
        1,
        content,
    )];
    let ingested = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingested["ingested"], 1);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    host_state.lock().unwrap().work_overrides.insert(
        "L-bound".into(),
        json!({
            "project_id":"goldbach", "work_id":"L-bound", "work_version":2,
            "delivery_id":"del-replaced", "status":"ACCEPTED", "spec":{"task_id":"L-bound"}
        }),
    );
    assert_eq!(ingested["rechecked"], 1);
    drop(rt);
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let blocked = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(blocked["deferred"], 1);
    assert_eq!(blocked["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert!(rt.adapter.submissions.values().all(|s| s.attempts == 0));
}

#[tokio::test]
async fn invalid_delivery_detail_binding_never_consumes_a_submit_attempt() {
    let content = "theorem detail_bound : True := trivial";
    for (case, replacement) in [
        ("content", json!("theorem altered : True := trivial")),
        ("delivery_id", json!("del-other")),
        ("project_id", json!("other-project")),
        ("work_id", json!("L-unrelated")),
        ("version", json!(2)),
        ("review_status", json!("needs_revision")),
    ] {
        let accepted = accepted_delivery("goldbach", "L-detail", "del-detail", 1, content);
        let mut detail = accepted.clone();
        detail[case] = replacement;
        let host_state = Arc::new(Mutex::new(MockHostState {
            deliveries: vec![accepted],
            delivery_overrides: HashMap::from([("del-detail".into(), detail)]),
            ..Default::default()
        }));
        let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
        let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
        let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join(format!("detail-{case}.sqlite3"));
        let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
        let tick = rt.ingest_deliveries_tick(1_000).await.unwrap();
        assert_eq!(tick["ingested"], 1);
        assert_eq!(tick["rechecked"], 0, "invalid detail passed for {case}");
        let bridge = MockGatewayBridge::new(
            SubmitOutcome::OutcomeUnknown,
            QueryStatusOutcome::Unavailable,
        );
        let result = rt
            .reconcile_and_dispatch_tick(&bridge, 2_000)
            .await
            .unwrap();
        assert_eq!(result["sent"], 0, "invalid detail passed for {case}");
        assert_eq!(
            bridge.submit_calls.load(Ordering::SeqCst),
            0,
            "submit called for {case}"
        );
        assert!(
            rt.adapter.submissions.values().all(|s| s.attempts == 0),
            "attempt consumed for {case}"
        );
    }
}
