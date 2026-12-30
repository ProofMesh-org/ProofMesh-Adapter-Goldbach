#[tokio::test]
async fn pending_query_reconcile_bootstraps_empty_roster_before_freezing_pass() {
    reconcile_roster(false).await;
}

#[tokio::test]
async fn pending_query_refreshes_cached_alice_before_freezing_alice_and_bob() {
    reconcile_roster(true).await;
}

async fn reconcile_roster(cached: bool) {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-reconcile-roster",
            "del-rec-1",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 5), (102, 5)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("reconcile-empty-roster.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    assert!(rt.store.load_roster().unwrap().is_empty());

    // Initial submit leaves submission in UncertainAwaitingQuery while roster is still empty.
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
    assert!(rt.store.load_roster().unwrap().is_empty());

    if cached {
        rt.store
            .save_roster(&BTreeMap::from([(
                "alice".into(),
                (101, "alice-gh".into()),
            )]))
            .unwrap();
    }
    // Now Host exposes the project roster and gateway query confirms the receipt.
    // Standalone reconcile_and_dispatch_tick (without prior sync_tick/settle_tick)
    // MUST sync roster before persist_reconciled_with_staged_pass freezes ratio_vector.
    host_state.lock().unwrap().roster = vec![
        json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
        json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
    ];
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-reconcile-roster".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(7),
        version: Some(1),
        total_points: Some(10.0),
    };

    let recovered = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(recovered["reconciled"], 1);
    assert_eq!(rt.store.load_roster().unwrap().len(), 2);

    let pass = rt
        .store
        .load_staged_pass("D1", "R-reconcile-roster")
        .unwrap()
        .unwrap();
    assert_eq!(pass.ratio_vector.len(), 2);
    assert!((pass.ratio_vector["alice"] - 0.5).abs() < 1e-9);
    assert!((pass.ratio_vector["bob"] - 0.5).abs() < 1e-9);

    let settle = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle["applied"], 1);
    let frozen = rt
        .store
        .load_staged_pass("D1", "R-reconcile-roster")
        .unwrap()
        .unwrap();
    let body: Value = serde_json::from_str(frozen.frozen_request_body.as_deref().unwrap()).unwrap();
    assert_eq!(
        body["members"],
        json!([
            {"uid":101,"login":"alice-gh","weight":5_000_000},
            {"uid":102,"login":"bob-gh","weight":5_000_000}
        ])
    );
    assert_eq!(settle["missing_roster_skips"], 0);
    assert_eq!(settle["host_events_pushed"], 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn authoritative_empty_roster_does_not_award_cached_members() {
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-empty",
            "del-empty",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _stop) = spawn_router(mock_host_router(host)).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(test_config(
        tmp.path().join("empty.db"),
        &url,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt.store
        .save_roster(&BTreeMap::from([(
            "alice".into(),
            (101, "alice-gh".into()),
        )]))
        .unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "empty".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(10.),
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert!(rt
        .store
        .load_staged_pass("D1", "empty")
        .unwrap()
        .unwrap()
        .needs_roster_approval());
}
