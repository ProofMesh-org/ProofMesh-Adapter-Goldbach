#[tokio::test]
async fn crash_recovery_reconciles_dispatching_and_never_blind_retries() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![json!({
            "project_id": "goldbach",
            "delivery_id": "del-crash",
            "work_id": "L-crash-gap",
            "version": 1,
            "bench_id": "lean4",
            "manifest_version": "0.1.0",
            "kind": "theorem",
            "author_id": "alice",
            "review_status": "accepted",
            "evidence_level": "l2_merged",
            "content_sha256": content_digest(CRASH_CONTENT),
            "is_current": true,
            "verification_status": "unverified",
            "content": CRASH_CONTENT
        })],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("crash.sqlite3");

    // Run 1: ingest, recheck, and submit returning OutcomeUnknown (ambiguous timeout).
    let mut rt1 = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    rt1.ingest_deliveries_tick(1_000).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let r1 = rt1
        .reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    assert_eq!(r1["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);

    // Run 2 (still unavailable): MUST query status and NEVER re-POST!
    let r2 = rt1
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(r2["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);

    // Simulate SIGKILL mid-dispatch by restarting a brand-new AdapterRuntime from disk
    // while gateway now reports the receipt was actually registered remotely.
    drop(rt1);
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-recovered".into(),
        source_sha256: content_digest(CRASH_CONTENT),
        run_id: Some(9),
        version: Some(1),
        total_points: Some(3.0),
    };
    let mut rt2 = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let r3 = rt2
        .reconcile_and_dispatch_tick(&bridge, 4_000)
        .await
        .unwrap();
    assert_eq!(r3["reconciled"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1); // ZERO double submission!
    assert!(rt2
        .store
        .load_staged_pass("D1", "R-recovered")
        .unwrap()
        .is_some());

    // Also verify a raw `Dispatching` row left on disk after SIGKILL recovers cleanly.
    let sub_key = rt2.adapter.submissions.keys().next().unwrap().clone();
    assert_eq!(
        rt2.adapter.submissions[&sub_key].status,
        SubmissionStatus::Reconciled
    );
}

#[tokio::test]
async fn dispatching_crash_without_outcome_recovers_on_restart() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![json!({
            "project_id": "goldbach",
            "delivery_id": "del-mid",
            "work_id": "L-mid-crash",
            "version": 1,
            "bench_id": "lean4",
            "manifest_version": "0.1.0",
            "kind": "theorem",
            "author_id": "alice",
            "review_status": "accepted",
            "evidence_level": "l2_merged",
            "content_sha256": content_digest(MID_CONTENT),
            "is_current": true,
            "verification_status": "unverified",
            "content": MID_CONTENT
        })],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("midcrash.sqlite3");

    let mut rt1 = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let t0 = rt1.adapter.updated_at_ms + 1_000;
    rt1.ingest_deliveries_tick(t0).await.unwrap();
    let key = rt1.adapter.submissions.keys().next().unwrap().clone();
    rt1.adapter
        .record_fact(
            &rt1.writer,
            GatewayFact::DispatchStarted { key: key.clone() },
            t0 + 1_000,
        )
        .unwrap();
    // Mirror the durable single-desk identity written before guard acquisition.
    rt1.adapter
        .submissions
        .get_mut(&key)
        .unwrap()
        .dispatch_binding = Some(pm_goldbach_adapter::adapter::DispatchBinding::Single(
        rt1.config.desk.clone(),
    ));
    rt1.adapter.persist(&rt1.writer, &db_path).unwrap();
    // Process dies here while status == Dispatching and official_receipt == None!
    drop(rt1);

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Found {
            receipt_id: "R-mid".into(),
            source_sha256: content_digest(MID_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(2.0),
        },
    );
    let mut rt2 = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let res = rt2
        .reconcile_and_dispatch_tick(&bridge, t0 + 2_000)
        .await
        .unwrap();
    assert_eq!(res["reconciled"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        rt2.adapter.submissions[&key].status,
        SubmissionStatus::Reconciled
    );
}

#[tokio::test]
async fn uncertain_submission_queries_after_work_changes_even_after_restart() {
    let content = "theorem uncertain : True := trivial";
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-uncertain",
            "del-uncertain",
            1,
            content,
        )],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("uncertain-work-change.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    rt.ingest_deliveries_tick(1_000).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let first = rt
        .reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    drop(rt);

    host_state.lock().unwrap().work_overrides.insert(
        "L-uncertain".into(),
        json!({
            "project_id":"goldbach", "work_id":"L-uncertain", "work_version":2,
            "delivery_id":"del-new", "status":"ACCEPTED", "spec":{"task_id":"L-uncertain"}
        }),
    );
    let mut restarted = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let query = restarted
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(query["uncertain"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "old-receipt".into(),
        source_sha256: content_digest(content),
        run_id: Some(9),
        version: Some(1),
        total_points: Some(5.0),
    };
    let found = restarted
        .reconcile_and_dispatch_tick(&bridge, 4_000)
        .await
        .unwrap();
    assert_eq!(found["reconciled"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        bridge.submit_calls.load(Ordering::SeqCst),
        1,
        "uncertain submit was repeated"
    );
}
