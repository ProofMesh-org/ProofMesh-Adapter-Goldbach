use super::*;

// ---------------------------------------------------------------------------
// #21 follow-up: guarded Sending crash window, replay idempotence, post-success
// ledger crash, and contract-validating upstream mocks.
// ---------------------------------------------------------------------------

/// Drive a real runtime through ingest/recheck/dispatch until the durable
/// `Dispatching + dispatch_guard_phase = Sending + dispatch_guard_id` checkpoint
/// is persisted and `GatewayBridge::submit` has been entered. Aborting the
/// in-flight task then simulates SIGKILL at that exact window: the runtime,
/// future, and dispatch lock are dropped while the Host guard remains active.
async fn crash_in_sending_phase(
    tmp: &tempfile::TempDir,
    work_id: &str,
    delivery_id: &str,
) -> (
    RuntimeConfig,
    Arc<Mutex<MockHostState>>,
    Arc<PausedGatewayBridge>,
    String,
    oneshot::Sender<()>,
) {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work_id,
            delivery_id,
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, host_stop) = spawn_router(mock_host_router(state.clone())).await;
    let config = test_config(
        tmp.path().join(format!("{work_id}-sending-crash.db")),
        &host_url,
        "http://127.0.0.1:1",
    );
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime.ingest_deliveries_tick(1).await.unwrap();
    let bridge = Arc::new(PausedGatewayBridge {
        started: Arc::new(Notify::new()),
        resume: Arc::new(Notify::new()),
        calls: AtomicUsize::new(0),
    });
    let started = bridge.started.clone();
    let task_bridge = bridge.clone();
    let task = tokio::spawn(async move {
        runtime
            .reconcile_and_dispatch_tick(task_bridge.as_ref(), 2)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
        .await
        .expect("submit was never entered");

    let persisted = Adapter::load(&config.db_path).unwrap();
    let key = persisted.submissions.keys().next().unwrap().clone();
    let sub = &persisted.submissions[&key];
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(sub.dispatch_guard_phase, Some(DispatchGuardPhase::Sending));
    assert!(sub.dispatch_guard_id.is_some());
    assert_eq!(sub.attempts, 1);
    {
        let host = state.lock().unwrap();
        assert_eq!(host.guard_acquires, 1);
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.guard_releases, 0);
    }
    // Process dies mid-submit: drop the future/runtime without resuming.
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(bridge.calls.load(Ordering::SeqCst), 1);
    (config, state, bridge, key, host_stop)
}

// Keep test names in the original sending_crash module.
include!("reconciliation.rs");
include!("submit_lock.rs");
