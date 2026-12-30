#[tokio::test]
async fn acquiring_guard_restart_restores_prior_status_attempt_budget_and_retry_time() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-acquiring-restart",
            "del-acquiring-restart",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("acquiring.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let key = rt.adapter.submissions.keys().next().unwrap().clone();
    let t0 = rt.adapter.updated_at_ms + 1000;
    {
        let sub = rt.adapter.submissions.get_mut(&key).unwrap();
        sub.status = SubmissionStatus::RetryScheduled;
        sub.attempts = 4;
        sub.next_retry_at_ms = Some(t0 + 100_000);
    }
    rt.adapter
        .record_fact(
            &rt.writer,
            GatewayFact::DispatchStarted { key: key.clone() },
            t0 + 1,
        )
        .unwrap();
    {
        let sub = rt.adapter.submissions.get_mut(&key).unwrap();
        sub.dispatch_guard_id = Some("guard-acquiring-crash".into());
        sub.dispatch_guard_work_id = Some("L-acquiring-restart".into());
        sub.dispatch_guard_project_id = Some("goldbach".into());
        let environment = format!(
            "{}|{}|{}",
            rt.host.identity_digest(),
            rt.config.goldbach_site,
            rt.config.desk
        );
        sub.dispatch_guard_host_digest =
            Some(format!("{:x}", Sha256::digest(environment.as_bytes())));
        sub.dispatch_guard_phase =
            Some(pm_goldbach_adapter::adapter::DispatchGuardPhase::Acquiring);
        sub.dispatch_prior_status = Some(SubmissionStatus::RetryScheduled);
        sub.dispatch_prior_attempts = Some(4);
        sub.dispatch_prior_next_retry_at_ms = Some(t0 + 100_000);
    }
    rt.adapter.persist(&rt.writer, &config.db_path).unwrap();
    drop(rt);

    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let summary = recovered
        .reconcile_and_dispatch_tick(&bridge, t0 + 2)
        .await
        .unwrap();
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
    assert_eq!(sub.attempts, 4);
    assert_eq!(sub.next_retry_at_ms, Some(t0 + 100_000));
    assert!(sub.dispatch_guard_id.is_none());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(summary["sent"], 0);
    assert_eq!(state.lock().unwrap().guard_releases, 1);
}

#[tokio::test]
async fn stale_guard_from_other_project_or_host_is_never_released_or_reused() {
    let original = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-foreign-guard",
            "del-foreign-guard",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    let (old_url, _h) = spawn_router(mock_host_router(original.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("foreign-guard.db"),
        &old_url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "foreign-guard-receipt".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(1.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    assert!(rt.reconcile_and_dispatch_tick(&bridge, 2).await.is_err());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(original.lock().unwrap().active_guards.len(), 1);
    drop(rt);

    // A project change on the same Host and a Host change with the same
    // database must leave the stored guard untouched and never submit again.
    let other_host = Arc::new(Mutex::new(MockHostState::default()));
    let (new_url, _h2) = spawn_router(mock_host_router(other_host)).await;
    let mut other_project = test_config(config.db_path.clone(), &old_url, "http://127.0.0.1:1");
    other_project.project_id = "different-project".into();
    let mut other_host_config = test_config(config.db_path.clone(), &new_url, "http://127.0.0.1:1");
    other_host_config.project_id = "different-project".into();
    for mut changed in [other_project, other_host_config] {
        changed.settlement_sink_url = None;
        // A foreign destination is now rejected before any dispatch recovery.
        assert!(matches!(
            AdapterRuntime::open(changed),
            Err(RuntimeError::Store(StoreError::Conflict(_)))
        ));
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(original.lock().unwrap().active_guards.len(), 1);
        assert_eq!(original.lock().unwrap().guard_releases, 0);
        assert!(Adapter::load(&config.db_path)
            .unwrap()
            .submissions
            .values()
            .any(|sub| sub.dispatch_guard_id.is_some()));
    }
}
