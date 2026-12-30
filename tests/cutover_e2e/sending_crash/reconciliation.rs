#[tokio::test]
async fn sending_phase_crash_with_guard_reconciles_found_on_restart_without_resubmit() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, state, paused, key, _host_stop) =
        crash_in_sending_phase(&tmp, "L-sending-found", "del-sending-found").await;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Found {
            receipt_id: "R-sending-found".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(4),
            version: Some(1),
            total_points: Some(5.0),
        },
    );

    let tick = recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(tick["reconciled"], 1);
    assert_eq!(tick["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(sub.dispatch_guard_phase.is_none());
    assert!(recovered
        .store
        .load_staged_pass("D1", "R-sending-found")
        .unwrap()
        .is_some());
    {
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty());
        assert_eq!(host.guard_releases, 1);
        assert_eq!(host.invalid_guard_releases, 0);
    }

    // Reconciled is final: no further query, release, or resubmit.
    let after = recovered
        .reconcile_and_dispatch_tick(&bridge, 4)
        .await
        .unwrap();
    assert_eq!(after["reconciled"], 0);
    assert_eq!(after["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.lock().unwrap().guard_releases, 1);
}

#[tokio::test]
async fn sending_phase_crash_with_guard_stays_uncertain_while_query_unavailable() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, state, paused, key, _host_stop) =
        crash_in_sending_phase(&tmp, "L-sending-uncertain", "del-sending-uncertain").await;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    let first = recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert_eq!(first["reconciled"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::UncertainAwaitingQuery);
    assert!(sub.dispatch_guard_id.is_some());
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }

    // Repeated unavailable queries must not submit or release the guard.
    let second = recovered
        .reconcile_and_dispatch_tick(&bridge, 4)
        .await
        .unwrap();
    assert_eq!(second["uncertain"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::UncertainAwaitingQuery);
    assert!(sub.dispatch_guard_id.is_some());
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }

    // An authoritative Found result reconciles and releases without resubmitting.
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-sending-uncertain".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(5),
        version: Some(1),
        total_points: Some(5.0),
    };
    let third = recovered
        .reconcile_and_dispatch_tick(&bridge, 5)
        .await
        .unwrap();
    assert_eq!(third["reconciled"], 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 3);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        recovered.adapter.submissions[&key].status,
        SubmissionStatus::Reconciled
    );
    assert!(recovered.adapter.submissions[&key]
        .dispatch_guard_id
        .is_none());
    assert!(recovered
        .store
        .load_staged_pass("D1", "R-sending-uncertain")
        .unwrap()
        .is_some());
    {
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty());
        assert_eq!(host.guard_releases, 1);
    }
}

#[tokio::test]
async fn sending_phase_crash_with_guard_not_found_retries_only_after_backoff() {
    let tmp = tempfile::tempdir().unwrap();
    let (config, state, paused, key, _host_stop) =
        crash_in_sending_phase(&tmp, "L-sending-absent", "del-sending-absent").await;
    let mut recovered = AdapterRuntime::open(config).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-sending-retry".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(6),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    let absent = recovered
        .reconcile_and_dispatch_tick(&bridge, 3)
        .await
        .unwrap();
    assert_eq!(absent["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
    assert_eq!(sub.attempts, 1);
    let retry_at = sub.next_retry_at_ms.unwrap();
    // Runtime ticks are clamped to the persisted clock, which starts at the
    // SQLite open time. The first-attempt backoff includes ±25% production
    // jitter, so the deadline must stay within the documented window.
    let backoff_base = recovered.adapter.updated_at_ms;
    assert!((backoff_base + 1_500..=backoff_base + 2_500).contains(&retry_at));
    assert!(sub.dispatch_guard_id.is_none());
    {
        let host = state.lock().unwrap();
        assert!(host.active_guards.is_empty());
        assert_eq!(host.guard_releases, 1);
    }

    // Before the backoff deadline: no submit.
    let before_due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at - 1)
        .await
        .unwrap();
    assert_eq!(before_due["sent"], 0);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);

    // At the deadline: exactly one retry attempt, then reconcile and release.
    let due = recovered
        .reconcile_and_dispatch_tick(&bridge, retry_at)
        .await
        .unwrap();
    assert_eq!(due["sent"], 1);
    assert_eq!(paused.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    let sub = &recovered.adapter.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert_eq!(sub.attempts, 2);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(recovered
        .store
        .load_staged_pass("D1", "R-sending-retry")
        .unwrap()
        .is_some());
    let host = state.lock().unwrap();
    assert!(host.active_guards.is_empty());
    assert_eq!(host.guard_acquires, 2);
    assert_eq!(host.guard_releases, 2);
}
