use super::*;
use pm_goldbach_adapter::cutover_store::CachedGap;
use rusqlite::Connection;

fn add_work(rt: &AdapterRuntime, host: &Mutex<MockHostState>, desk: &str, work: &str) {
    host.lock().unwrap().deliveries.push(accepted_delivery(
        "goldbach",
        work,
        &format!("del-{work}"),
        1,
        EVEN_CONTENT,
    ));
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: desk.into(),
            listed: true,
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status":"open"}),
            updated_at: 1.,
        }])
        .unwrap();
}

fn shared_receipt() -> MockGatewayBridge {
    MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.),
        },
        QueryStatusOutcome::Found {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: Some(5.),
        },
    )
}

fn remove_checkpoint_desk(conn: &Connection) {
    let data: Vec<u8> = conn
        .query_row("SELECT data FROM checkpoint", [], |r| r.get(0))
        .unwrap();
    let mut checkpoint: Value = serde_json::from_slice(&data).unwrap();
    let sub = checkpoint["submissions"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    sub["official_receipt"]
        .as_object_mut()
        .unwrap()
        .remove("desk");
    conn.execute(
        "UPDATE checkpoint SET data=?1",
        [serde_json::to_vec(&checkpoint).unwrap()],
    )
    .unwrap();
}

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

#[tokio::test]
async fn same_task_replay_requires_preexisting_submission_owner_and_preserves_pass() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("replay.db");
    let cfg = parked(&db, &url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, &host, "goldbach", "L-same");
    rt.ingest_deliveries_tick(1).await.unwrap();
    let original = StagedProblemPass {
        task_id: "L-same".into(),
        desk: Some("D1".into()),
        receipt_key: "local".into(),
        captured_at: 7.,
        run_id: Some(2),
        version: Some(1),
        total_points: Some(5.),
        ..Default::default()
    };
    rt.store.stage_pass(&original, 7.).unwrap();
    let bridge = shared_receipt();
    assert!(matches!(
        rt.reconcile_and_dispatch_tick(&bridge, 2).await,
        Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
    ));
    // Restore the historical mapping and retry via authoritative status.
    let sub = rt.adapter.submissions.values().next().unwrap();
    Connection::open(&db)
        .unwrap()
        .execute(
            "INSERT INTO reconciled_receipts
         (desk,receipt_id,submission_key,project_id,delivery_id,merge_version,source_sha256)
         VALUES ('D1','local',?1,?2,?3,?4,?5)",
            rusqlite::params![
                sub.key,
                sub.project_id,
                sub.delivery_id,
                sub.merge_version,
                sub.source_sha256
            ],
        )
        .unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let result = rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(result["reconciled"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rt.store.list_staged_passes().unwrap(), vec![original]);
}

#[tokio::test]
async fn conflict_keeps_its_guard_without_blocking_peer_submit_or_metadata_repair() {
    struct Bridge {
        conflict: MockGatewayBridge,
        peer: MockGatewayBridge,
    }

    impl GatewayBridge for Bridge {
        fn read_catalogue<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
            unreachable!()
        }
        fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            if target.task_id == "L-a" {
                self.conflict.submit(target)
            } else {
                self.peer.submit(target)
            }
        }
        fn query_status<'a>(
            &'a self,
            target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            if target.task_id == "L-a" {
                self.conflict.query_status(target)
            } else {
                self.peer.query_status(target)
            }
        }
    }

    // B is ready either during A’s initial submit or during its recovery.
    for peer_ready_at in [2, 3] {
        let host = Arc::new(Mutex::new(MockHostState::default()));
        let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
        let tmp = tempfile::tempdir().unwrap();
        let cfg = parked(&tmp.path().join("conflict.db"), &url);
        let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
        let orphan = StagedProblemPass {
            desk: Some("D1".into()),
            receipt_key: "local".into(),
            task_id: "L-old".into(),
            ..Default::default()
        };
        rt.store.stage_pass(&orphan, 1.).unwrap();
        let bridge = Bridge {
            conflict: shared_receipt(),
            peer: MockGatewayBridge::new(
                SubmitOutcome::Accepted {
                    receipt_id: "other".into(),
                    source_sha256: content_digest(EVEN_CONTENT),
                    run_id: None,
                    version: Some(1),
                    total_points: None,
                },
                QueryStatusOutcome::Found {
                    receipt_id: "other".into(),
                    source_sha256: content_digest(EVEN_CONTENT),
                    run_id: Some(9),
                    version: Some(1),
                    total_points: Some(5.),
                },
            ),
        };
        add_work(&rt, &host, "goldbach", "L-a");
        for ts in 2..=4 {
            if ts == peer_ready_at {
                add_work(&rt, &host, "goldbach", "L-b");
            }
            rt.ingest_deliveries_tick(ts).await.unwrap();
            if ts == 4 {
                *bridge.conflict.query_mode.lock().unwrap() = QueryStatusOutcome::NotFound;
            }
            assert!(matches!(
                rt.reconcile_and_dispatch_tick(&bridge, ts).await,
                Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
            ));
            rt = AdapterRuntime::open(cfg.clone()).unwrap();
            let a = rt
                .adapter
                .submissions
                .values()
                .find(|s| s.delivery_id == "del-L-a")
                .unwrap();
            assert!(a.dispatch_conflicted && a.official_receipt.is_none());
            assert!(host
                .lock()
                .unwrap()
                .active_guards
                .contains_key(a.dispatch_guard_id.as_ref().unwrap()));
            assert_eq!(a.attempts, 1);
            assert!(a.next_retry_at_ms.is_none());
            assert_eq!(
                rt.store.load_staged_pass("D1", "local").unwrap().as_ref(),
                Some(&orphan)
            );
            if ts >= peer_ready_at {
                let b = rt.store.load_staged_pass("D1", "other").unwrap().unwrap();
                assert_eq!(
                    (b.task_id.as_str(), b.run_id, b.total_points),
                    ("L-b", Some(9), Some(5.))
                );
            }
        }
        assert_eq!(bridge.conflict.submit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(bridge.conflict.query_calls.load(Ordering::SeqCst), 2);
        assert_eq!(bridge.peer.submit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(bridge.peer.query_calls.load(Ordering::SeqCst), 1);
        assert_eq!(host.lock().unwrap().guard_releases, 1);
    }
}
