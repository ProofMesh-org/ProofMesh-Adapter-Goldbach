use super::*;

#[tokio::test]
async fn writer_takeover_fences_all_ticks_and_stops_the_old_daemon() {
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-pending",
            "del-1",
            1,
            EVEN_CONTENT,
        )],
        roster: vec![
            json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
            json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
        ],
        ..Default::default()
    }));
    let site = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let (site_url, _s) = spawn_router(mock_goldbach_router(site.clone())).await;
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-takeover".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("takeover.db"), &host_url, &site_url);
    let mut old = AdapterRuntime::open(config.clone()).unwrap();
    assert_eq!(old.ingest_deliveries_tick(1).await.unwrap()["ingested"], 1);

    // Keep the writer ID unchanged to verify that the epoch alone fences the old process.
    config.writer_epoch += 1;
    let mut current = AdapterRuntime::open(config).unwrap();
    let requests = host.lock().unwrap().requests;
    assert_fenced(old.ingest_deliveries_tick(2).await);
    assert_fenced(old.sync_tick(&bridge, 1000.0).await);
    assert_fenced(old.reconcile_and_dispatch_tick(&bridge, 2).await);
    assert_fenced(old.congestion_tick(1000.0).await);
    assert_fenced(old.breaker_tick_from_host(1000.0).await);
    assert_fenced(old.breaker_tick(&[], 1000.0));
    assert_fenced(
        tokio::time::timeout(std::time::Duration::from_secs(5), old.run_daemon(&bridge))
            .await
            .expect("a fenced daemon must exit on its first tick"),
    );
    assert_eq!(host.lock().unwrap().requests, requests);
    assert_eq!(bridge.catalogue_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);

    // Only the successor may import work and dispatch the inherited pending delivery.
    assert_eq!(
        current.sync_tick(&bridge, 1000.0).await.unwrap()["imported"],
        1
    );
    let sent = current
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(sent["sent"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    let requests = host.lock().unwrap().requests;
    assert_fenced(old.settle_tick(&[], 1100.0).await);
    assert_fenced(old.settle_tick(&[("D1", "R-takeover")], 1100.0).await);
    assert_eq!(host.lock().unwrap().requests, requests);
    assert_eq!(site.lock().unwrap().distribution_calls, 0);
    assert!(current.store.list_ledger_events().unwrap().is_empty());

    let settled = current.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settled["applied"], 1);
    assert_eq!(settled["host_events_pushed"], 2);
    assert_eq!(site.lock().unwrap().distribution_calls, 1);
    assert_eq!(host.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn second_runtime_reloads_after_database_dispatch_lock() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-two-runtimes",
            "del-two-runtimes",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("two-runtimes.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut first = AdapterRuntime::open(config.clone()).unwrap();
    first.ingest_deliveries_tick(1).await.unwrap();
    let mut second = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "two-runtime-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    first.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    second
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert!(second
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_none());
}

#[tokio::test]
async fn concurrent_runtime_cannot_release_an_inflight_guard() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-inflight-lock",
            "del-inflight-lock",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("inflight-lock.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut first = AdapterRuntime::open(config.clone()).unwrap();
    first.ingest_deliveries_tick(1).await.unwrap();
    let mut second = AdapterRuntime::open(config).unwrap();
    let bridge = Arc::new(PausedGatewayBridge {
        started: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let started = bridge.started.clone();
    let resume = bridge.resume.clone();
    let task =
        tokio::spawn(async move { first.reconcile_and_dispatch_tick(bridge.as_ref(), 2).await });
    started.notified().await;
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    let competing = second
        .reconcile_and_dispatch_tick(
            &MockGatewayBridge::new(
                SubmitOutcome::OutcomeUnknown,
                QueryStatusOutcome::Unavailable,
            ),
            3,
        )
        .await;
    assert!(matches!(competing, Err(RuntimeError::DispatchLock)));
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    resume.notify_one();
    task.await.unwrap().unwrap();
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn status_readonly_works_under_lock_and_uninitialized_db_while_ticks_serialize() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-status-lock",
            "del-status-lock",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state)).await;
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (site_url, _s) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let missing_dir = tmp.path().join("never-created");
    let uninit_cfg = test_config(missing_dir.join("adapter.sqlite3"), &host_url, &site_url);
    let uninit_status = AdapterRuntime::status_readonly(&uninit_cfg).unwrap();
    assert_eq!(uninit_status["db_initialized"], false);
    assert_eq!(uninit_status["project_id"], "goldbach");
    assert_eq!(uninit_status["desk"], "D1");
    assert!(!missing_dir.exists());

    let db_path = tmp.path().join("live.sqlite3");
    let config = test_config(db_path.clone(), &host_url, &site_url);
    let mut first = AdapterRuntime::open(config.clone()).unwrap();
    first.ingest_deliveries_tick(1).await.unwrap();
    let mut second = AdapterRuntime::open(config.clone()).unwrap();

    let bridge = Arc::new(PausedGatewayBridge {
        started: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let started = bridge.started.clone();
    let resume = bridge.resume.clone();
    let task =
        tokio::spawn(async move { first.reconcile_and_dispatch_tick(bridge.as_ref(), 2).await });
    started.notified().await;

    // Lock-free read-only status succeeds while DispatchLock is held by an in-flight tick!
    let live_status = AdapterRuntime::status_readonly(&config).unwrap();
    assert_eq!(live_status["db_initialized"], true);
    assert_eq!(live_status["submissions"], 1);

    // Every mutating/network tick fails fast with DispatchLock when another process holds it.
    let mut successor = config.clone();
    successor.writer_epoch += 1;
    assert!(matches!(
        AdapterRuntime::open(successor),
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.breaker_tick(&[], 100.0),
        Err(RuntimeError::DispatchLock)
    ));
    let dummy_bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    assert!(matches!(
        second.sync_tick(&dummy_bridge, 100.0).await,
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.settle_tick(&[], 100.0).await,
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.congestion_tick(100.0).await,
        Err(RuntimeError::DispatchLock)
    ));
    assert!(matches!(
        second.breaker_tick_from_host(100.0).await,
        Err(RuntimeError::DispatchLock)
    ));

    resume.notify_one();
    task.await.unwrap().unwrap();

    // After clean stop (rollback-journal, zero -shm file), status_readonly still succeeds.
    assert!(!db_path.with_extension("sqlite3-shm").exists());
    let after_stop = AdapterRuntime::status_readonly(&config).unwrap();
    assert_eq!(after_stop["db_initialized"], true);
    assert_eq!(after_stop["submissions"], 1);
}
