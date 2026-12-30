#[tokio::test]
async fn ambiguous_acquire_failure_rolls_back_when_release_succeeds() {
    // 503 (no guard created), mismatched guard_id response, and active=false
    // all make the acquire response unusable; a successful idempotent release
    // must confirm cleanup and roll the submission back without submitting.
    for mode in 0..3 {
        let mut host = MockHostState {
            deliveries: vec![accepted_delivery(
                "goldbach",
                "L-acquire-fail",
                "del-acquire-fail",
                1,
                EVEN_CONTENT,
            )],
            ..Default::default()
        };
        match mode {
            0 => host.fail_acquire_503 = true,
            1 => host.acquire_wrong_guard_id = true,
            2 => host.acquire_inactive = true,
            _ => unreachable!(),
        }
        let state = Arc::new(Mutex::new(host));
        let (url, _host_stop) = spawn_router(mock_host_router(state.clone())).await;
        let tmp = tempfile::tempdir().unwrap();
        let config = test_config(
            tmp.path().join(format!("acquire-fail-{mode}.db")),
            &url,
            "http://127.0.0.1:1",
        );
        let mut rt = AdapterRuntime::open(config.clone()).unwrap();
        rt.ingest_deliveries_tick(1).await.unwrap();
        let bridge = MockGatewayBridge::new(
            SubmitOutcome::OutcomeUnknown,
            QueryStatusOutcome::Unavailable,
        );
        let summary = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
        assert_eq!(summary["sent"], 0, "mode {mode}");
        assert_eq!(summary["deferred"], 1, "mode {mode}");
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0, "mode {mode}");
        assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0, "mode {mode}");
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::Pending, "mode {mode}");
        assert_eq!(sub.attempts, 0, "mode {mode}");
        assert!(sub.dispatch_guard_id.is_none(), "mode {mode}");
        assert!(sub.dispatch_guard_phase.is_none(), "mode {mode}");
        let persisted = Adapter::load(&config.db_path).unwrap();
        let persisted_sub = persisted.submissions.values().next().unwrap();
        assert_eq!(
            persisted_sub.status,
            SubmissionStatus::Pending,
            "mode {mode}"
        );
        assert_eq!(persisted_sub.attempts, 0, "mode {mode}");
        assert!(persisted_sub.dispatch_guard_id.is_none(), "mode {mode}");
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty(), "mode {mode}");
        assert_eq!(host.guard_releases, 1, "mode {mode}");
        assert_eq!(
            host.guard_acquires,
            if mode == 0 { 0 } else { 1 },
            "mode {mode}"
        );
        assert_eq!(host.invalid_guard_requests, 0, "mode {mode}");
    }
}

#[tokio::test]
async fn ambiguous_acquire_failure_with_release_failure_keeps_guard_until_restart_release_only() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-acquire-kept",
            "del-acquire-kept",
            1,
            EVEN_CONTENT,
        )],
        // The Host created the guard but returned a mismatched guard_id, and
        // every release attempt fails: this is the ambiguous failure window.
        acquire_wrong_guard_id: true,
        fail_guard_release: true,
        ..Default::default()
    }));
    let (url, _host_stop) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("acquire-kept.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let summary = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(summary["sent"], 0);
    assert_eq!(summary["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let persisted = Adapter::load(&config.db_path).unwrap();
    let sub = persisted.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert!(sub.dispatch_guard_id.is_some());
    assert_eq!(sub.attempts, 1);
    {
        let host = state.lock().unwrap();
        assert_eq!(host.guard_acquires, 1);
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }
    drop(rt);

    // Restart while release still fails: the tick errors out before submitting
    // and leaves the durable guard/phase untouched.
    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    assert!(recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let still_persisted = Adapter::load(&config.db_path).unwrap();
    let sub = still_persisted.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert!(sub.dispatch_guard_id.is_some());
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }

    // Host recovers: the next tick only releases the durable guard and restores
    // the prior Pending state; it still does not submit in that tick.
    state.lock().unwrap().fail_guard_release = false;
    let release_only = recovered
        .reconcile_and_dispatch_tick(&bridge, 4)
        .await
        .unwrap();
    assert_eq!(release_only["sent"], 0);
    assert_eq!(release_only["deferred"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let sub = &recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(sub.dispatch_guard_phase.is_none());
    let persisted = Adapter::load(&config.db_path).unwrap();
    let sub = persisted.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert!(sub.dispatch_guard_id.is_none());
    let host = state.lock().unwrap();
    assert!(host.active_guards.is_empty());
    assert_eq!(host.guard_releases, 1);
    assert_eq!(host.guard_release_replays, 0);
}
