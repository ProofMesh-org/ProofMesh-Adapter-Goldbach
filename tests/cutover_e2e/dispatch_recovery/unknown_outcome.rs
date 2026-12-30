#[tokio::test]
async fn unknown_outcome_not_found_after_restart_retries_only_after_authoritative_absence() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unknown-absent",
            "del-unknown-absent",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(Arc::new(Mutex::new(
        MockGoldbachState::default(),
    ))))
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("unknown-absent.db"), &host_url, &site_url);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    let t0 = runtime.adapter.updated_at_ms + 1;
    runtime.ingest_deliveries_tick(t0).await.unwrap();

    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    let first = runtime
        .reconcile_and_dispatch_tick(&bridge, t0 + 1)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    drop(runtime);

    let mut recovered = AdapterRuntime::open(config).unwrap();
    let absent_at = recovered.adapter.updated_at_ms + 1;
    let absent = recovered
        .reconcile_and_dispatch_tick(&bridge, absent_at)
        .await
        .unwrap();
    let submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(absent["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(submission.status, SubmissionStatus::RetryScheduled);
    let retry_at = submission.next_retry_at_ms.unwrap();
    assert!((absent_at + 1_500..=absent_at + 2_500).contains(&retry_at));
    assert!(submission.dispatch_guard_id.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());

    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::Accepted {
        receipt_id: "unknown-absent-retry".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(2),
        version: Some(1),
        total_points: Some(1.0),
    };
    let before_due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at - 1)
        .await
        .unwrap();
    assert_eq!(before_due["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    let due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at)
        .await
        .unwrap();
    assert_eq!(due["sent"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        recovered
            .adapter
            .submissions
            .values()
            .next()
            .unwrap()
            .status,
        SubmissionStatus::Reconciled
    );
    assert!(recovered
        .store
        .load_staged_pass("D1", "unknown-absent-retry")
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn unknown_outcome_found_then_release_failure_recovers_without_resubmitting() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unknown-release",
            "del-unknown-release",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(Arc::new(Mutex::new(
        MockGoldbachState::default(),
    ))))
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("unknown-release.db"), &host_url, &site_url);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    let t0 = runtime.adapter.updated_at_ms + 1;
    runtime.ingest_deliveries_tick(t0).await.unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    runtime
        .reconcile_and_dispatch_tick(&bridge, t0 + 1)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);

    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "unknown-release-receipt".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(3),
        version: Some(1),
        total_points: Some(1.0),
    };
    assert!(runtime
        .reconcile_and_dispatch_tick(&bridge, t0 + 2)
        .await
        .is_err());
    let submission = runtime.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Reconciled);
    assert!(submission.dispatch_guard_id.is_some());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    assert!(runtime
        .store
        .load_staged_pass("D1", "unknown-release-receipt")
        .unwrap()
        .is_some());
    drop(runtime);

    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    let recovered_submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(recovered_submission.status, SubmissionStatus::Reconciled);
    assert!(recovered_submission.dispatch_guard_id.is_some());
    assert!(recovered
        .store
        .load_staged_pass("D1", "unknown-release-receipt")
        .unwrap()
        .is_some());
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);

    state.lock().unwrap().fail_guard_release = false;
    recovered
        .reconcile_and_dispatch_tick(&bridge, t0 + 3)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert!(recovered
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());

    assert_eq!(recovered.adapter.updated_at_ms, t0 + 3);
    drop(recovered);
    let mut reopened = AdapterRuntime::open(config.clone()).unwrap();
    reopened
        .reconcile_and_dispatch_tick(&bridge, t0 + 4)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    drop(reopened);

    // Reproduce the old on-disk inequality. Read-only loads must not publish
    // changes, and a second writer open must not bump the revision again.
    let db = rusqlite::Connection::open(&config.db_path).unwrap();
    let read = || {
        db.query_row("SELECT revision, data FROM checkpoint", [], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .unwrap()
    };
    let (revision, bytes) = read();
    let mut snapshot: Value = serde_json::from_slice(&bytes).unwrap();
    snapshot["updated_at_ms"] = json!(t0 + 2);
    let write = |value: &Value| {
        db.execute(
            "UPDATE checkpoint SET data=?1",
            [serde_json::to_vec(value).unwrap()],
        )
        .unwrap()
    };
    let mut corrupt = snapshot.clone();
    corrupt["schema_version"] = json!(0);
    write(&corrupt);
    assert!(AdapterRuntime::open(config.clone()).is_err());
    assert_eq!(read(), (revision, serde_json::to_vec(&corrupt).unwrap()));

    write(&snapshot);
    assert_eq!(
        Adapter::load(&config.db_path).unwrap().updated_at_ms,
        t0 + 3
    );
    assert_eq!(read().0, revision);
    for _ in 0..2 {
        let repaired = AdapterRuntime::open(config.clone()).unwrap();
        assert_eq!(repaired.adapter.updated_at_ms, t0 + 3);
        let (rev, bytes) = read();
        assert_eq!(rev, revision + 1);
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["updated_at_ms"],
            t0 + 3
        );
    }
}
