#[tokio::test]
async fn local_deferral_recovers_retry_budget_after_release_failure_but_remote_409_is_terminal() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-retry",
            "del-retry",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("retry.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::ConfirmedAbsent {
            http_status: 503,
            retry_after_ms: None,
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let due = rt
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .next_retry_at_ms
        .unwrap();
    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::LocalPreconditionFailed {
        reason: "lease_mismatch",
    };
    state.lock().unwrap().fail_guard_release = true;
    let result = rt.reconcile_and_dispatch_tick(&bridge, due).await.unwrap();
    assert_eq!(result["deferred"], 1);
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert_eq!(
        sub.dispatch_prior_status,
        Some(SubmissionStatus::RetryScheduled)
    );
    assert_eq!(sub.dispatch_prior_attempts, Some(1));
    assert_eq!(sub.dispatch_prior_next_retry_at_ms, Some(due));
    assert_eq!(state.lock().unwrap().active_guards.len(), 1);
    drop(rt);

    state.lock().unwrap().fail_guard_release = false;
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, due + 1)
        .await
        .unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
    assert_eq!(sub.attempts, 1);
    assert_eq!(sub.next_retry_at_ms, Some(due));
    assert_eq!(sub.last_error.as_deref(), Some("lease_mismatch"));
    assert!(sub.dispatch_guard_id.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 2);

    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::ConfirmedAbsent {
        http_status: 409,
        retry_after_ms: None,
    };
    rt.reconcile_and_dispatch_tick(&bridge, due + 2)
        .await
        .unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, due + 3)
        .await
        .unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::FailedTerminal);
    assert_eq!(sub.attempts, 2);
    assert_eq!(sub.last_error.as_deref(), Some("terminal_http_409"));
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 3);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert!(state.lock().unwrap().active_guards.is_empty());
}
