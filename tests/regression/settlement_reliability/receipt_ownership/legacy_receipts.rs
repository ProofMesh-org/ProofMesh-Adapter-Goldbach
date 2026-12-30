#[tokio::test]
async fn legacy_checkpoint_submit_and_status_recovery_share_id_only_across_desks() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("desks.db");
    let mut cfg = parked(&db, &url);
    cfg.desks = vec!["goldbach".into(), "erdos".into()];
    cfg.goldbach_account = Some("team".into());
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, &host, "goldbach", "L-gold");
    let bridge = shared_receipt();
    rt.ingest_deliveries_tick(1).await.unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap()["sent"],
        1
    );
    drop(rt);

    // Recreate the pre-upgrade global primary key and desk-less checkpoint.
    let conn = Connection::open(&db).unwrap();
    remove_checkpoint_desk(&conn);
    conn.execute_batch("ALTER TABLE reconciled_receipts RENAME TO orig;
        CREATE TABLE reconciled_receipts(receipt_id TEXT PRIMARY KEY, submission_key TEXT NOT NULL,
            project_id TEXT NOT NULL, delivery_id TEXT NOT NULL, merge_version INTEGER NOT NULL, source_sha256 TEXT NOT NULL);
        INSERT INTO reconciled_receipts SELECT receipt_id,submission_key,project_id,delivery_id,merge_version,source_sha256 FROM orig;
        DROP TABLE orig;
        DROP INDEX idx_archive_receipt;
        ALTER TABLE submissions_archive DROP COLUMN desk;
        DROP TABLE settlement_target;").unwrap();
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.official_receipt.as_ref().unwrap().desk, "goldbach");

    add_work(&rt, &host, "erdos", "L-erdos");
    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::OutcomeUnknown;
    rt.ingest_deliveries_tick(3).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 5).await.unwrap()["reconciled"],
        1
    );
    for (desk, run) in [("goldbach", 1), ("erdos", 2)] {
        assert_eq!(
            rt.store
                .load_staged_pass(desk, "local")
                .unwrap()
                .unwrap()
                .run_id,
            Some(run)
        );
    }
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM reconciled_receipts WHERE receipt_id='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
    assert!(conn
        .execute(
            "INSERT INTO reconciled_receipts VALUES('erdos','local','other','p','d',1,'sha')",
            []
        )
        .is_err());
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    add_work(&rt, &host, "erdos", "L-other");
    rt.ingest_deliveries_tick(6).await.unwrap();
    assert!(matches!(
        rt.reconcile_and_dispatch_tick(&shared_receipt(), 7).await,
        Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
    ));
    assert_eq!(rt.store.list_staged_passes().unwrap().len(), 2);
}

#[tokio::test]
async fn legacy_archive_backfills_only_unique_matching_work_and_reserves_unknown_ids() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    for (case, desks, allowed) in [
        ("other", vec!["erdos"], true),
        ("same", vec!["D1"], false),
        ("ambiguous", vec!["erdos", "another"], false),
        ("missing", vec![], false),
        ("wrong-work", vec!["erdos"], false),
    ] {
        host.lock().unwrap().deliveries.clear();
        let db = tmp.path().join(case);
        let cfg = parked(&db, &url);
        let store = CutoverStore::open(&db).unwrap();
        for desk in desks {
            store
                .stage_pass(
                    &StagedProblemPass {
                        receipt_key: "local".into(),
                        desk: Some(desk.into()),
                        task_id: if case == "wrong-work" {
                            "L-other"
                        } else {
                            "L-old"
                        }
                        .into(),
                        confirmed: true,
                        ..Default::default()
                    },
                    1.,
                )
                .unwrap();
        }
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE submissions_archive (
            key TEXT PRIMARY KEY, project_id TEXT, delivery_id TEXT, merge_version INTEGER,
            status TEXT, official_receipt_id TEXT, source_sha256 TEXT, data BLOB, archived_at_ms INTEGER);
            INSERT INTO submissions_archive VALUES('old','goldbach:L-old','old',1,'RECONCILED','local','digest',X'00',1);").unwrap();
        AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
        let mut rt = AdapterRuntime::open(cfg).unwrap();
        add_work(&rt, &host, "goldbach", "L-new");
        rt.ingest_deliveries_tick(2).await.unwrap();
        let result = rt.reconcile_and_dispatch_tick(&shared_receipt(), 3).await;
        if allowed {
            assert_eq!(result.unwrap()["sent"], 1);
        } else {
            assert!(
                matches!(
                    result,
                    Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
                ),
                "{case}: {result:?}"
            );
        }
    }
}
