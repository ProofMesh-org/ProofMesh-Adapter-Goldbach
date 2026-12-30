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
