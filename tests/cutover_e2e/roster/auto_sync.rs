#[tokio::test]
async fn roster_auto_sync_from_host_drives_settlement_and_preserves_cache_on_error() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        roster: vec![
            json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
            json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
        ],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("roster-auto-sync.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    assert!(rt.store.load_roster().unwrap().is_empty());

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-auto-roster".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    // Full sync automatically pulls `/api/v4/projects/goldbach/roster` into SQLite.
    rt.sync_tick(&bridge, 1000.0).await.unwrap();
    let cached = rt.store.load_roster().unwrap();
    assert_eq!(cached.len(), 2);
    assert_eq!(cached["alice"], (101, "alice-gh".to_string()));
    assert_eq!(cached["bob"], (102, "bob-gh".to_string()));

    // Ingest -> dispatch stages pass with equal-split ratio_vector from live roster.
    host_state
        .lock()
        .unwrap()
        .deliveries
        .push(accepted_delivery(
            "goldbach",
            "L-even-prime",
            "del-auto-1",
            1,
            EVEN_CONTENT,
        ));
    rt.ingest_deliveries_tick(2_000).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();

    // Even if Host `/roster` subsequently fails with 500, settle_tick keeps cached roster!
    host_state.lock().unwrap().fail_roster = true;
    let settle = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle["applied"], 1);
    assert_eq!(settle["errors"], 0);
    assert_eq!(settle["host_events_pushed"], 2);
    assert_eq!(settle["host_push_errors"], 0);
    assert_eq!(rt.store.load_roster().unwrap().len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}
