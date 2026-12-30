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
