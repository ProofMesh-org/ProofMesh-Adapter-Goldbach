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
