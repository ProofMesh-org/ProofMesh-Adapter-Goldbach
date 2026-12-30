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
