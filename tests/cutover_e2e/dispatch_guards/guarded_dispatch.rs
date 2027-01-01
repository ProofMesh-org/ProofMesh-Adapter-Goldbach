#[tokio::test]
async fn dispatch_rejects_interleaved_host_changes_without_burning_attempts() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-race",
            "del-race",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("race.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    for (field, value) in [
        ("enabled", json!(false)),
        ("work_version", json!(2)),
        ("lease_epoch", json!(2)),
        ("manifest_version", json!("0.2.0")),
    ] {
        {
            let mut host = state.lock().unwrap();
            host.work_overrides.clear();
            let mut next = current_work(&host, "goldbach", "L-race");
            next[field] = value;
            host.change_after_read = Some(next);
        }
        assert_eq!(
            rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap()["deferred"],
            1
        );
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(state.lock().unwrap().guard_acquires, 0);
        drop(rt);
        rt = AdapterRuntime::open(config.clone()).unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::Pending);
        assert_eq!(sub.attempts, 0);
    }
    state.lock().unwrap().work_overrides.clear();
    state.lock().unwrap().deliveries[0]["manifest_version"] = json!("0.1.0");
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dispatch_guard_closes_change_after_final_read_window() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-race",
            "del-guard-race",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("guard-race.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut next = current_work(&state.lock().unwrap(), "goldbach", "L-guard-race");
    next["lease_epoch"] = json!(2);
    state.lock().unwrap().change_after_work_reads = Some((2, next));
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    let host = state.lock().unwrap();
    assert_eq!(host.guard_acquires, 0);
    assert_eq!(host.guard_releases, 1);
    assert!(host.active_guards.is_empty());
}

#[tokio::test]
async fn dispatch_guard_rechecks_after_acquisition_before_submit() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-after-acquire",
            "del-guard-after-acquire",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("guard-after-acquire.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut next = current_work(&state.lock().unwrap(), "goldbach", "L-guard-after-acquire");
    next["lease_epoch"] = json!(2);
    state.lock().unwrap().change_after_guard = Some(next);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    let submission = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(submission.status, SubmissionStatus::Pending);
    assert_eq!(submission.attempts, 0);
    let host = state.lock().unwrap();
    assert_eq!(host.guard_acquires, 1);
    assert_eq!(host.guard_releases, 1);
    assert!(host.active_guards.is_empty());
}

#[tokio::test]
async fn dispatch_guard_sends_evidence_level_and_releases_on_query_rejected() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-reject-guard",
            "del-reject-guard",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("reject-guard.sqlite3"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        let req = host.active_guards.values().next().unwrap();
        assert_eq!(req["evidence_level"], "l2_merged");
    }

    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Rejected {
        reason: "kernel_rejected".into(),
    };
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::FailedTerminal);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(state.lock().unwrap().active_guards.is_empty());
}

#[tokio::test]
async fn missing_v4_generation_defers_until_guarded_send_after_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-cutover",
            "del-v4",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _stop) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("generation.db"), &url, "http://127.0.0.1:1");
    config.v4_static_mirror = false;
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    assert_eq!(rt.ingest_deliveries_tick(1).await.unwrap()["rechecked"], 1);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let work = current_work(&state.lock().unwrap(), "goldbach", "L-cutover");
    for field in ["lease_epoch", "manifest_version"] {
        let mut incomplete = work.clone();
        incomplete.as_object_mut().unwrap().remove(field);
        state
            .lock()
            .unwrap()
            .work_overrides
            .insert("L-cutover".into(), incomplete);
        let result = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
        assert_eq!(result["deferred"], 1);
        assert_eq!(rt.adapter.submissions.values().next().unwrap().attempts, 0);
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(state.lock().unwrap().guard_acquire_attempts, 0);
    }
    drop(rt);
    state.lock().unwrap().work_overrides.clear();
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().guard_acquires, 1);
    assert_eq!(rt.status_summary().unwrap()["pending_dispatch_guards"], 1);
}
