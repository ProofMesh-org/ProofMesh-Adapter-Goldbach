use super::*;

const RECEIPT: &str = "late-receipt";

fn found(points: Option<f64>) -> QueryStatusOutcome {
    QueryStatusOutcome::Found {
        receipt_id: RECEIPT.into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(7),
        version: Some(1),
        total_points: points,
    }
}

#[tokio::test]
async fn first_acquisition_has_no_earlier_send_to_query() {
    let host = Arc::new(Mutex::new(MockHostState {
        acquire_wrong_guard_id: true,
        fail_guard_release: true,
        ..host_with_delivery()
    }));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("first.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, found(Some(5.)));
    rt.ingest_deliveries_tick(1).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    host.lock().unwrap().deliveries[0]["review_status"] = json!("retracted");
    rt.ingest_deliveries_tick(3).await.unwrap();
    assert!(rt.reconcile_and_dispatch_tick(&bridge, 4).await.is_err());
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.dispatch_prior_attempts, Some(0));
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert!(sub.withdrawn);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert!(sub.official_receipt.is_none());
}

#[tokio::test]
async fn retracted_retry_preserves_late_receipt_after_restart() {
    release_after_late_receipt(false).await;
}

#[tokio::test]
async fn superseded_retry_preserves_late_receipt_after_restart() {
    release_after_late_receipt(true).await;
}

async fn release_after_late_receipt(superseded: bool) {
    let host = Arc::new(Mutex::new(host_with_delivery()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("late.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::ConfirmedAbsent {
            http_status: 503,
            retry_after_ms: None,
        },
        found(None),
    );
    rt.ingest_deliveries_tick(1).await.unwrap();
    let key = rt.adapter.submissions.keys().next().unwrap().clone();
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let due = rt.adapter.submissions[&key].next_retry_at_ms.unwrap();

    // The Host creates a guard but returns a mismatched ID and fails
    // subsequent releases. The gateway saw only attempt one.
    {
        let mut state = host.lock().unwrap();
        state.acquire_wrong_guard_id = true;
        state.fail_guard_release = true;
    }
    rt.reconcile_and_dispatch_tick(&bridge, due).await.unwrap();
    assert_eq!(
        rt.adapter.submissions[&key].dispatch_prior_attempts,
        Some(1)
    );
    if superseded {
        cache_gap(&rt, false);
        let mut state = host.lock().unwrap();
        state.deliveries[0]["is_current"] = json!(false);
        state
            .deliveries
            .push(accepted_delivery("goldbach", WORK, "del-2", 2, MID_CONTENT));
    } else {
        host.lock().unwrap().deliveries[0]["review_status"] = json!("retracted");
    }
    rt.ingest_deliveries_tick(due + 1).await.unwrap();
    assert!(rt
        .reconcile_and_dispatch_tick(&bridge, due + 2)
        .await
        .is_err());
    assert_eq!(host.lock().unwrap().active_guards.len(), 1);
    drop(rt);

    // The receipt and incomplete staged pass committed before release.
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let before = rt.adapter.submissions[&key].clone();
    assert_eq!(before.status, SubmissionStatus::Reconciled);
    assert_eq!(
        before.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert_eq!(
        before.official_receipt.as_ref().unwrap().receipt_id,
        RECEIPT
    );
    assert_eq!(before.withdrawn, !superseded);
    assert_eq!(before.superseded_by_version, superseded.then_some(2));
    let pass = rt.store.load_staged_pass("D1", RECEIPT).unwrap().unwrap();
    assert_eq!(pass.total_points, None);

    host.lock().unwrap().fail_guard_release = false;
    *bridge.query_mode.lock().unwrap() = found(Some(5.));
    rt.reconcile_and_dispatch_tick(&bridge, due + 3)
        .await
        .unwrap();
    let saved = Adapter::load(&cfg.db_path).unwrap();
    let sub = &saved.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert_eq!(sub.official_receipt, before.official_receipt);
    assert_eq!(sub.attempts, before.attempts);
    assert_eq!(sub.dispatch_binding, before.dispatch_binding);
    assert_eq!(sub.dispatch_account, before.dispatch_account);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(sub.dispatch_guard_phase.is_none());
    assert!(sub.dispatch_prior_attempts.is_none());
    assert!(sub.next_retry_at_ms.is_none());
    assert!(sub.last_error.is_none());
    assert!(host.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    let repaired = rt.store.load_staged_pass("D1", RECEIPT).unwrap().unwrap();
    assert_eq!(repaired.total_points, Some(5.));

    let replay = rt
        .adapter
        .record_fact(
            &rt.writer,
            GatewayFact::Receipt {
                key,
                receipt_id: RECEIPT.into(),
                source_sha256: content_digest(EVEN_CONTENT),
            },
            due + 4,
        )
        .unwrap();
    assert!(matches!(replay, Effect::Reconciled { .. }));
}
