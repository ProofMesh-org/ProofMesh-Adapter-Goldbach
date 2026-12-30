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

#[cfg(unix)]
#[tokio::test]
async fn surviving_cli_holds_guard_until_exit_then_status_is_queried_again() {
    use pm_goldbach_adapter::http_client::GoldbachCliBridge;
    use std::{fs, os::unix::fs::PermissionsExt, process::Command, time::Duration};

    let tmp = tempfile::tempdir().unwrap();
    let work = "L-surviving-cli";
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work,
            "del-child",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _stop) = spawn_router(mock_host_router(state.clone())).await;
    let cfg = test_config(tmp.path().join("child.db"), &host_url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    drop(rt);

    let state_dir = tmp.path().join("state");
    let repo = state_dir.join(work);
    fs::create_dir_all(&repo).unwrap();
    let cli = tmp.path().join("cli");
    fs::write(&cli, r#"#!/bin/sh
echo "$1" >> calls
if [ "$1" = submit ]; then
    i=0
    while [ ! -f proceed ]; do
        i=$((i+1))
        [ "$i" -lt 1000 ] || exit 1
        sleep 0.02
    done
    echo registered > receipt
elif [ -f receipt ]; then
    echo '{"gap":"L-surviving-cli","submission_id":"registered","verdict":"ACCEPTED","source_sha256":"DIGEST","version":1,"run_id":7,"points":5}'
else
    echo '{"gap":"L-surviving-cli","state":"claimed","submission_id":null}'
fi
"#.replace("DIGEST", &content_digest(EVEN_CONTENT))).unwrap();
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o755)).unwrap();
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"))
        .env_clear()
        .env("PROOFMESH_BASE_URL", &host_url)
        .env("PROOFMESH_TOKEN", HOST_TOKEN)
        .env("GOLDBACH_SITE", cfg.goldbach_site.as_str())
        .env("PROOFMESH_ADAPTER_DB_PATH", &cfg.db_path)
        .env("PROOFMESH_GOLDBACH_DESK", &cfg.desk)
        .env("PROOFMESH_WRITER_ID", &cfg.writer_id)
        .env("PROOFMESH_RUST_GOLDBACH_CLI", &cli)
        .env("PROOFMESH_RUST_GOLDBACH_STATE_DIR", &state_dir)
        .arg("dispatch")
        .spawn()
        .unwrap();
    let calls = repo.join("calls");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !calls.exists() {
            assert!(adapter.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    adapter.kill().unwrap();
    adapter.wait().unwrap();

    let bridge = GoldbachCliBridge::new(cli, state_dir, cfg.goldbach_site.clone()).unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let now = rt.adapter.updated_at_ms;
    for ts in [now + 1, now + 3_600_000] {
        let result = rt.reconcile_and_dispatch_tick(&bridge, ts).await.unwrap();
        assert_eq!(result["uncertain"], 1);
        assert_eq!(state.lock().unwrap().guard_releases, 0);
        assert_eq!(state.lock().unwrap().active_guards.len(), 1);
        assert_eq!(fs::read_to_string(&calls).unwrap(), "submit\n");
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::UncertainAwaitingQuery);
        assert!(sub.next_retry_at_ms.is_none());
    }

    fs::write(repo.join("proceed"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let tick = rt
                .reconcile_and_dispatch_tick(&bridge, now + 3_600_001)
                .await
                .unwrap();
            if tick["reconciled"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, now + 7_200_000)
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(calls).unwrap(), "submit\nstatus\n");
    assert_eq!(state.lock().unwrap().guard_acquires, 1);
    assert_eq!(state.lock().unwrap().guard_releases, 1);
    assert!(rt
        .store
        .load_staged_pass("D1", "registered")
        .unwrap()
        .is_some());
}

#[cfg(unix)]
#[tokio::test]
async fn submit_lock_creation_failure_rolls_back_before_sending_even_if_release_is_lost() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("x".repeat(200));
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-lock",
            "del-lock",
            1,
            EVEN_CONTENT,
        )],
        fail_guard_release: true,
        ..Default::default()
    }));
    // Reserve the first guard's lock path before returning the Host response.
    // This forces create_new to fail without relying on Unix permission bits.
    let router = mock_host_router(host.clone()).layer(axum::middleware::map_response({
        let host = host.clone();
        let db = db.clone();
        move |response: Response| {
            let state = host.lock().unwrap();
            if state.guard_acquires == 1 {
                if let Some(guard) = state.active_guards.keys().next() {
                    let db = db.canonicalize().unwrap();
                    let digest = Sha256::new()
                        .chain_update(db.as_os_str().as_encoded_bytes())
                        .chain_update([0])
                        .chain_update(guard)
                        .finalize();
                    let id = format!("{digest:x}");
                    std::fs::write(
                        db.with_file_name(format!(".pm-send-{}.lock", &id[..40])),
                        "",
                    )
                    .unwrap();
                }
            }
            async move { response }
        }
    }));
    let (url, _stop) = spawn_router(router).await;
    let cfg = test_config(db, &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "after-lock".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.),
        },
        QueryStatusOutcome::NotFound,
    );
    let tick = rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(tick["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    drop(rt);

    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(
        sub.dispatch_guard_phase,
        Some(DispatchGuardPhase::Acquiring)
    );
    assert_eq!(sub.last_error.as_deref(), Some("submit_lock_failed"));
    host.lock().unwrap().fail_guard_release = false;
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert!(sub.dispatch_guard_id.is_none());
    assert!(host.lock().unwrap().active_guards.is_empty());
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap()["sent"],
        1
    );
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
}
