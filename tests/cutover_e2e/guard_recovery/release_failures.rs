#[tokio::test]
async fn guard_release_failure_recovers_without_resubmitting() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-release",
            "del-guard-release",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("guard-release.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "guard-release-receipt".into(),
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
        .adapter
        .submissions
        .values()
        .next()
        .unwrap()
        .dispatch_guard_id
        .is_some());
    let config = rt.config.clone();
    drop(rt);
    let status = AdapterRuntime::status_readonly(&config).unwrap();
    assert_eq!(status["host_delivery_mode"], "v4_delivery");
    assert_eq!(status["pending_queries"], 0);
    assert_eq!(status["pending_dispatch_guards"], 1);
    let mut rt = AdapterRuntime::open(config).unwrap();
    state.lock().unwrap().fail_guard_release = false;
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rt.status_summary().unwrap()["pending_dispatch_guards"], 0);
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert!(
        sub.dispatch_guard_id.is_none(),
        "Acquiring recovery retained guard: status={:?}, phase={:?}, project={:?}, host_digest={:?}, releases={}",
        sub.status,
        sub.dispatch_guard_phase,
        sub.dispatch_guard_project_id,
        sub.dispatch_guard_host_digest,
        state.lock().unwrap().guard_releases,
    );
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn final_get_failure_and_release_failure_recovers_acquiring_on_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-final-get-failure",
            "del-final-get-failure",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        fail_work_after_guard: true,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("final-get-failure.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Dispatching);
    assert_eq!(
        submission.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    drop(rt);

    // Host is healthy again after the restart. Recovery releases the durable
    // guard and restores the pre-dispatch Pending state without dispatching in
    // the same tick.
    state.lock().unwrap().fail_guard_release = false;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    let submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    assert!(submission.dispatch_guard_id.is_none());
    assert!(submission.dispatch_guard_phase.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn final_state_mismatch_and_release_failure_recovers_acquiring_on_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-final-state-mismatch",
            "del-final-state-mismatch",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("final-state-mismatch.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut changed = current_work(&state.lock().unwrap(), "goldbach", "L-final-state-mismatch");
    changed["lease_epoch"] = json!(2);
    state.lock().unwrap().change_after_guard = Some(changed);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Dispatching);
    assert_eq!(
        submission.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    drop(rt);

    // Restore the authoritative Host snapshot before the recovery tick.
    {
        let mut host = state.lock().unwrap();
        host.fail_guard_release = false;
        host.work_overrides.clear();
    }
    let mut recovered = AdapterRuntime::open(config).unwrap();
    recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    let submission = recovered.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    assert!(submission.dispatch_guard_id.is_none());
    assert!(submission.dispatch_guard_phase.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
}
