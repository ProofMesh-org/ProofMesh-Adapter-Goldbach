async fn checkpoint_without_owners(cfg: &RuntimeConfig, host: &Mutex<MockHostState>) -> Connection {
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, host, "goldbach", "L-old");
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: None,
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    drop(rt);

    // Before ownership tables existed, only the checkpoint linked the receipt
    // to a submission. The staged pass supplies the historical desk.
    let conn = Connection::open(&cfg.db_path).unwrap();
    remove_checkpoint_desk(&conn);
    conn.execute_batch(
        "DROP TABLE reconciled_receipts;
         DROP TABLE submissions_archive;
         DROP TABLE settlement_target;",
    )
    .unwrap();
    conn
}

#[tokio::test]
async fn pre_ownership_checkpoint_recovers_missing_metadata_after_binding() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("checkpoint-only.db");
    let cfg = parked(&db, &url);
    let conn = checkpoint_without_owners(&cfg, &host).await;
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let owner: String = conn
        .query_row(
            "SELECT submission_key FROM reconciled_receipts WHERE desk='D1' AND receipt_id='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let recovered = shared_receipt();
    rt.reconcile_and_dispatch_tick(&recovered, 3).await.unwrap();
    assert_eq!(recovered.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(recovered.query_calls.load(Ordering::SeqCst), 1);
    let pass = rt.store.load_staged_pass("D1", "local").unwrap().unwrap();
    assert_eq!(pass.total_points, Some(5.));
    assert_eq!(owner, rt.adapter.submissions.values().next().unwrap().key);
}

#[tokio::test]
async fn pre_ownership_staged_receipt_cannot_be_claimed_by_a_new_submission() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("orphan.db");
    let cfg = parked(&db, &url);
    let store = CutoverStore::open(&db).unwrap();
    let old = StagedProblemPass {
        desk: Some("D1".into()),
        receipt_key: "local".into(),
        task_id: "L-old".into(),
        ..Default::default()
    };
    store.stage_pass(&old, 1.).unwrap();
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, &host, "goldbach", "L-new");
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = shared_receipt();
    // Both the synchronous response and authoritative recovery must fail closed.
    for ts in [2, 3] {
        let result = rt.reconcile_and_dispatch_tick(&bridge, ts).await;
        assert!(
            matches!(
                result,
                Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
            ),
            "{result:?}"
        );
        rt = AdapterRuntime::open(cfg.clone()).unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_ne!(sub.status, SubmissionStatus::Reconciled);
        assert!(sub.official_receipt.is_none());
        assert_eq!(store.list_staged_passes().unwrap(), vec![old.clone()]);
        let count: i64 = Connection::open(&db)
            .unwrap()
            .query_row("SELECT count(*) FROM reconciled_receipts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ambiguous_checkpoint_receipt_remains_reserved_without_metadata_queries() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = parked(&tmp.path().join("ambiguous.db"), &url);
    let conn = checkpoint_without_owners(&cfg, &host).await;
    let store = CutoverStore::open(&cfg.db_path).unwrap();
    let mut pass = store.load_staged_pass("D1", "local").unwrap().unwrap();
    pass.desk = Some("D2".into());
    store.stage_pass(&pass, 2.).unwrap();
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let desk: String = conn
        .query_row(
            "SELECT desk FROM reconciled_receipts WHERE receipt_id='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(desk.is_empty());
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = shared_receipt();
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert!(store
        .list_staged_passes()
        .unwrap()
        .iter()
        .all(|p| p.total_points.is_none()));
}
