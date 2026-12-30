use super::*;

#[tokio::test]
async fn settlement_push_failure_after_local_commit_retries_after_restart_without_duplicate_ledger()
{
    let host_state = Arc::new(Mutex::new(MockHostState {
        fail_settlement_pushes: 2,
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("settlement-restart.db"),
        &host_url,
        &site_url,
    );
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime
        .store
        .save_roster(&BTreeMap::from([
            ("alice".into(), (101, "alice-gh".into())),
            ("bob".into(), (102, "bob-gh".into())),
        ]))
        .unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-settlement-restart".into(),
                task_id: "L-settlement-restart".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
                captured_at: 1.0,
                gap: Some("L-settlement-restart".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();

    let first = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(first["applied"], 1);
    assert_eq!(first["host_events_pushed"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    assert_eq!(runtime.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(runtime.store.unpushed_ledger_events().unwrap().len(), 2);
    drop(runtime);

    host_state.lock().unwrap().fail_settlement_pushes = 0;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let second = recovered.settle_tick(&[], 3.0).await.unwrap();
    assert_eq!(second["applied"], 0);
    assert_eq!(second["host_events_pushed"], 2);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    assert_eq!(recovered.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(recovered.store.unpushed_ledger_events().unwrap().len(), 0);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);

    let third = recovered.settle_tick(&[], 4.0).await.unwrap();
    assert_eq!(third["applied"], 0);
    assert_eq!(third["host_events_pushed"], 0);
    assert_eq!(recovered.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn staged_pass_insert_failure_does_not_commit_reconciled_checkpoint() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-stage-atomic",
            "del-stage-atomic",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("stage-atomic.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let db = rusqlite::Connection::open(&config.db_path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_staged_pass BEFORE INSERT ON staged_passes \
         BEGIN SELECT RAISE(ABORT, 'injected staged_pass failure'); END;",
    )
    .unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "stage-atomic-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert!(rt
        .store
        .load_staged_pass("D1", "stage-atomic-receipt")
        .unwrap()
        .is_none());
    let persisted = pm_goldbach_adapter::adapter::Adapter::load(&config.db_path).unwrap();
    let sub = persisted.submissions.values().next().unwrap();
    assert_ne!(sub.status, SubmissionStatus::Reconciled);
    assert!(sub.official_receipt.is_none());
}

#[tokio::test]
async fn missing_settlement_metadata_is_query_filled_without_resubmit() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-metadata-fill",
            "del-metadata-fill",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("metadata-fill.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "metadata-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(44),
            version: Some(1),
            total_points: None,
        },
        QueryStatusOutcome::Found {
            receipt_id: "wrong-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(999),
            version: Some(1),
            total_points: Some(6.0),
        },
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let pass = rt
        .store
        .load_staged_pass("D1", "metadata-receipt")
        .unwrap()
        .unwrap();
    assert_eq!(pass.run_id, Some(44));
    assert_eq!(pass.total_points, None);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    let unchanged = rt
        .store
        .load_staged_pass("D1", "metadata-receipt")
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.run_id, Some(44));
    assert_eq!(unchanged.total_points, None);
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "metadata-receipt".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: None,
        version: Some(1),
        total_points: Some(6.0),
    };
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    let filled = rt
        .store
        .load_staged_pass("D1", "metadata-receipt")
        .unwrap()
        .unwrap();
    assert_eq!(filled.run_id, Some(44));
    assert_eq!(filled.total_points, Some(6.0));
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn metadata_fill_repairs_zero_points_and_missing_version_but_protects_frozen_passes() {
    use pm_goldbach_adapter::problem_pass::StagedProblemPass;
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("metadata-store.db"),
    )
    .unwrap();
    let base = StagedProblemPass {
        receipt_key: "zero-points".into(),
        task_id: "L-meta".into(),
        desk: Some("D1".into()),
        run_id: Some(7),
        version: None,
        total_points: Some(0.0),
        ..Default::default()
    };
    assert!(store.stage_pass(&base, 1.0).unwrap());
    assert!(store
        .fill_staged_pass_metadata(
            "D1",
            "zero-points",
            "L-meta",
            Some(7),
            Some(3),
            Some(4.0),
            2.0
        )
        .unwrap());
    let repaired = store
        .load_staged_pass("D1", "zero-points")
        .unwrap()
        .unwrap();
    assert_eq!(repaired.run_id, Some(7));
    assert_eq!(repaired.version, Some(3));
    assert_eq!(repaired.total_points, Some(4.0));

    for (receipt, reported, frozen, confirmed) in [
        ("reported", true, None, false),
        ("frozen", false, Some("{}".to_string()), false),
        ("confirmed", false, None, true),
    ] {
        let pass = StagedProblemPass {
            receipt_key: receipt.into(),
            task_id: "L-meta".into(),
            desk: Some("D1".into()),
            total_points: Some(0.0),
            reported,
            frozen_request_body: frozen,
            confirmed,
            ..Default::default()
        };
        assert!(store.stage_pass(&pass, 3.0).unwrap());
        assert!(!store
            .fill_staged_pass_metadata("D1", receipt, "L-meta", Some(9), Some(3), Some(5.0), 4.0)
            .unwrap());
        assert_eq!(
            store.load_staged_pass("D1", receipt).unwrap().unwrap(),
            pass
        );
    }
}
