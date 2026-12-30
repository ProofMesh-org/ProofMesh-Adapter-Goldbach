mod late_receipt;

use super::*;
use pm_goldbach_adapter::{adapter::Effect, cutover_store::CachedGap};

const WORK: &str = "L-dispatch";

fn host_with_delivery() -> MockHostState {
    MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            WORK,
            "del-1",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }
}

fn cache_gap(rt: &AdapterRuntime, listed: bool) {
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: WORK.into(),
            problem: "goldbach".into(),
            revision: "a".repeat(40),
            listed,
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status": "open"}),
            updated_at: 1.,
        }])
        .unwrap();
}

#[tokio::test]
async fn single_desk_delisting_blocks_recheck_and_pending_send_until_relisted() {
    let host = Arc::new(Mutex::new(host_with_delivery()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("desk.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    cache_gap(&rt, false);
    assert_eq!(rt.ingest_deliveries_tick(1).await.unwrap()["rechecked"], 0);
    cache_gap(&rt, true);
    assert_eq!(rt.ingest_deliveries_tick(2).await.unwrap()["rechecked"], 1);
    cache_gap(&rt, false);
    let result = rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(host.lock().unwrap().guard_acquire_attempts, 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);

    cache_gap(&rt, true);
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn single_desk_uncached_work_can_send_and_reconcile_after_delisting() {
    let host = Arc::new(Mutex::new(host_with_delivery()));
    let (url, _stop) = spawn_router(mock_host_router(host)).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("legacy.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    assert!(rt.store.load_catalogue_cache().unwrap().is_empty());
    rt.ingest_deliveries_tick(1).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    cache_gap(&rt, false);
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn acquiring_recovery_honors_retraction() {
    recover_acquiring(SubmissionStatus::Withdrawn).await;
}

#[tokio::test]
async fn acquiring_recovery_honors_newer_merge_during_retry() {
    recover_acquiring(SubmissionStatus::Superseded).await;
}

#[tokio::test]
async fn acquiring_recovery_drops_unsent_lease() {
    recover_acquiring(SubmissionStatus::Pending).await;
}

async fn recover_acquiring(expected: SubmissionStatus) {
    let host = Arc::new(Mutex::new(MockHostState {
        acquire_wrong_guard_id: true,
        fail_guard_release: true,
        ..host_with_delivery()
    }));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("guard.db"), &url, "http://127.0.0.1:1");
    cfg.desks.push("erdos".into());
    cfg.goldbach_account = Some("team".into());
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    cache_gap(&rt, true);
    rt.ingest_deliveries_tick(1).await.unwrap();
    let key = rt.adapter.submissions.keys().next().unwrap().clone();
    let retry = expected == SubmissionStatus::Superseded;
    if retry {
        let sub = rt.adapter.submissions.get_mut(&key).unwrap();
        sub.status = SubmissionStatus::RetryScheduled;
        sub.attempts = 1;
        sub.next_retry_at_ms = Some(2);
    }
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let sub = &rt.adapter.submissions[&key];
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert!(sub.dispatch_binding.is_some());
    assert_eq!(sub.dispatch_account.as_deref(), Some("team"));
    drop(rt);

    {
        let mut state = host.lock().unwrap();
        state.fail_guard_release = false;
        match expected {
            SubmissionStatus::Withdrawn => {
                state.deliveries[0]["review_status"] = json!("retracted")
            }
            SubmissionStatus::Superseded => {
                state.deliveries[0]["is_current"] = json!(false);
                state
                    .deliveries
                    .push(accepted_delivery("goldbach", WORK, "del-2", 2, MID_CONTENT));
            }
            SubmissionStatus::Pending => {}
            _ => unreachable!(),
        }
    }
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    // Hold the replacement at recheck so only the original guard is recovered.
    cache_gap(&rt, false);
    rt.ingest_deliveries_tick(3).await.unwrap();
    assert_eq!(
        rt.adapter.submissions[&key].status,
        SubmissionStatus::Dispatching
    );
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    let saved = Adapter::load(&cfg.db_path).unwrap();
    let sub = &saved.submissions[&key];
    assert_eq!(sub.status, expected);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(sub.dispatch_guard_phase.is_none());
    assert_eq!(sub.next_retry_at_ms, None);
    assert_eq!(sub.attempts, u32::from(retry));
    assert_eq!(sub.dispatch_binding.is_some(), retry);
    assert_eq!(sub.dispatch_account.as_deref(), retry.then_some("team"));
    assert_eq!(host.lock().unwrap().guard_releases, 1);
    if expected != SubmissionStatus::Pending {
        let reason = if retry {
            "superseded_by_newer_final_merge"
        } else {
            "delivery_retracted"
        };
        assert_eq!(sub.last_error.as_deref(), Some(reason));
        let requests = host.lock().unwrap().requests;
        let result = rt.reconcile_and_dispatch_tick(&bridge, 5).await.unwrap();
        assert_eq!(result["deferred"], 0);
        assert_eq!(host.lock().unwrap().requests, requests);
    }
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn dispatch_started_repairs_flagged_retry_without_charging_an_attempt() {
    let host = Arc::new(Mutex::new(host_with_delivery()));
    let (url, _stop) = spawn_router(mock_host_router(host)).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("facts.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let key = rt.adapter.submissions.keys().next().unwrap().clone();
    let now = rt.adapter.updated_at_ms + 1;
    for withdrawn in [true, false] {
        let mut adapter = rt.adapter.clone();
        let sub = adapter.submissions.get_mut(&key).unwrap();
        sub.status = SubmissionStatus::RetryScheduled;
        sub.attempts = 1;
        sub.next_retry_at_ms = Some(now + 100);
        sub.withdrawn = withdrawn;
        sub.superseded_by_version = (!withdrawn).then_some(2);
        let effect = adapter
            .record_fact(
                &rt.writer,
                GatewayFact::DispatchStarted { key: key.clone() },
                now,
            )
            .unwrap();
        let sub = &adapter.submissions[&key];
        if withdrawn {
            assert_eq!(effect, Effect::Withdrawn { key: key.clone() });
            assert_eq!(sub.status, SubmissionStatus::Withdrawn);
        } else {
            assert_eq!(
                effect,
                Effect::Superseded {
                    key: key.clone(),
                    by_version: 2
                }
            );
            assert_eq!(sub.status, SubmissionStatus::Superseded);
        }
        assert_eq!(sub.next_retry_at_ms, None);
        assert_eq!(sub.updated_at_ms, now);
        assert_eq!(sub.attempts, 1);
    }
}

#[tokio::test]
async fn recovery_repairs_previously_withdrawn_pending_row_before_host_lookup() {
    let host = Arc::new(Mutex::new(host_with_delivery()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("upgrade.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let key = rt.adapter.submissions.keys().next().unwrap().clone();
    // A previous release already rolled back to Pending with the flag set.
    rt.adapter.submissions.get_mut(&key).unwrap().withdrawn = true;
    rt.adapter.persist(&rt.writer, &cfg.db_path).unwrap();
    drop(rt);
    host.lock().unwrap().deliveries.clear();

    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let requests = host.lock().unwrap().requests;
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let saved = Adapter::load(&cfg.db_path).unwrap();
    assert_eq!(saved.submissions[&key].status, SubmissionStatus::Withdrawn);
    assert_eq!(host.lock().unwrap().requests, requests);
}
