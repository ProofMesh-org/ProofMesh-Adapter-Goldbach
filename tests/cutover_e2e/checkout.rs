use super::*;

#[cfg(unix)]
#[tokio::test]
async fn multi_desk_checkout_waits_for_lease_then_submits_once_after_restart() {
    use pm_goldbach_adapter::{cutover_store::CachedGap, http_client::GoldbachCliBridge};
    use std::{fs, os::unix::fs::PermissionsExt, process::Command};

    let work = "L-local-lease";
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work,
            "del-local",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("local.db"), &url, "http://127.0.0.1:1");
    config.desks = vec!["goldbach".into(), "erdos".into()];
    config.goldbach_account = Some("synthetic-team".into());
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: "goldbach".into(),
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            listed: true,
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status":"open"}),
            updated_at: 1.0,
        }])
        .unwrap();
    let state_dir = tmp.path().join("state");
    fs::create_dir(&state_dir).unwrap();
    let repo = state_dir.join(work);
    let calls = repo.join("calls");
    let cli = tmp.path().join("fake-cli");
    fs::write(&cli, r#"#!/bin/sh
echo "$1" >> calls
test "$1" = submit || exit 1
echo '{"verdict":"ACCEPTED","gap":"L-local-lease","submission_id":"local-receipt","run_id":1,"version":1,"points":5}'
"#).unwrap();
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o755)).unwrap();
    let bridge = GoldbachCliBridge::new(cli, state_dir, config.goldbach_site.clone())
        .unwrap()
        .with_strict_desk(true);
    rt.ingest_deliveries_tick(1).await.unwrap();
    for (ts, reason) in [(2, "checkout_unmounted"), (3, "lease_mismatch")] {
        if ts == 3 {
            fs::create_dir(&repo).unwrap();
        }
        let result = rt.reconcile_and_dispatch_tick(&bridge, ts).await.unwrap();
        assert_eq!(result["deferred"], 1);
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::Pending);
        assert_eq!(sub.last_error.as_deref(), Some(reason));
        assert_eq!(sub.attempts, 0);
        assert_eq!(state.lock().unwrap().guard_acquire_attempts, 0);
        assert!(!calls.exists());
    }

    // The lease is now valid, but persisting attempt provenance still fails
    // after the guard is acquired. No CLI call may escape this checkpoint.
    fs::create_dir_all(repo.join("lean/Goldbach")).unwrap();
    assert!(Command::new("git")
        .args(["init", "-q"])
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());
    fs::write(
        repo.join(".git/goldbach-lease.json"),
        json!({
            "problem":"goldbach", "handle":"synthetic-team",
            "gap":{"id":work, "file":"lean/Goldbach/Synthetic.lean"}
        })
        .to_string(),
    )
    .unwrap();
    let blocked = repo.join(".git/pm-dispatch-attempt.json");
    fs::create_dir(&blocked).unwrap();
    let result = rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    assert_eq!(result["deferred"], 1);
    assert_eq!(result["uncertain"], 0);
    assert!(!calls.exists());
    assert_eq!(state.lock().unwrap().guard_releases, 1);
    drop(rt);

    fs::remove_dir(blocked).unwrap();
    let mut rt = AdapterRuntime::open(config).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Pending);
    assert_eq!(sub.attempts, 0);
    assert_eq!(sub.last_error.as_deref(), Some("attempt_write_failed"));
    assert!(sub.dispatch_guard_id.is_none());
    rt.ingest_deliveries_tick(5).await.unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 6).await.unwrap()["sent"],
        1
    );
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 7).await.unwrap()["sent"],
        0
    );
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Reconciled);
    assert_eq!(sub.attempts, 1);
    assert!(sub.last_error.is_none());
    assert_eq!(fs::read_to_string(calls).unwrap(), "submit\n");
    assert!(state.lock().unwrap().active_guards.is_empty());
}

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

#[tokio::test]
async fn v4_unmounted_checkout_defers_pre_guard_and_release_error_does_not_starve_peers() {
    struct SelectiveCheckoutBridge;
    impl GatewayBridge for SelectiveCheckoutBridge {
        fn read_catalogue<'a>(
            &'a self,
            _problem: &'a str,
        ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
            Box::pin(async { Err(TransportError::Network) })
        }
        fn checkout_ready(&self, task_id: &str) -> bool {
            task_id != "L-unmounted-v4"
        }
        fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            let receipt = format!("rcpt-{}", target.task_id);
            let sha = target.source_sha256.clone();
            let ver = target.merge_version;
            Box::pin(async move {
                SubmitOutcome::Accepted {
                    receipt_id: receipt,
                    source_sha256: sha,
                    run_id: Some(1),
                    version: Some(ver),
                    total_points: Some(2.0),
                }
            })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    // 1. Default v4 mode defers unmounted checkout BEFORE acquiring a Host dispatch guard.
    let state1 = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unmounted-v4",
            "del-unmounted-v4",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url1, _h1) = spawn_router(mock_host_router(state1.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt1 = AdapterRuntime::open(test_config(
        tmp.path().join("unmounted-v4.sqlite3"),
        &url1,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt1.ingest_deliveries_tick(1).await.unwrap();
    let bridge = SelectiveCheckoutBridge;
    let res1 = rt1.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(res1["deferred"], 1);
    assert_eq!(state1.lock().unwrap().guard_acquires, 0);
    assert_eq!(
        rt1.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::Pending
    );

    // 2. Failing guard release on submission A does not starve submission B in the same tick.
    let state2 = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![
            accepted_delivery("goldbach", "L-peer-a", "del-peer-a", 1, EVEN_CONTENT),
            accepted_delivery("goldbach", "L-peer-b", "del-peer-b", 1, CRASH_CONTENT),
        ],
        fail_guard_release_work: Some("L-peer-a".into()),
        ..Default::default()
    }));
    let (url2, _h2) = spawn_router(mock_host_router(state2.clone())).await;
    let mut rt2 = AdapterRuntime::open(test_config(
        tmp.path().join("peer-release.sqlite3"),
        &url2,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt2.ingest_deliveries_tick(1).await.unwrap();
    // Tick returns Err because L-peer-a release failed, yet L-peer-b completed & released cleanly!
    let res2 = rt2.reconcile_and_dispatch_tick(&bridge, 2).await;
    assert!(res2.is_err());
    let sub_a = rt2
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-peer-a")
        .unwrap();
    let sub_b = rt2
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-peer-b")
        .unwrap();
    assert_eq!(sub_a.status, SubmissionStatus::Reconciled);
    assert!(sub_a.dispatch_guard_id.is_some());
    assert_eq!(sub_b.status, SubmissionStatus::Reconciled);
    assert!(sub_b.dispatch_guard_id.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn erdos_registration_keeps_its_lease_and_desk_on_single_desk_restart() {
    erdos_restart(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn erdos_not_found_retry_cannot_submit_on_a_goldbach_only_restart() {
    erdos_restart(false).await;
}

#[cfg(unix)]
async fn erdos_restart(registered: bool) {
    use pm_goldbach_adapter::{cutover_store::CachedGap, http_client::GoldbachCliBridge};
    use std::{fs, os::unix::fs::PermissionsExt, process::Command};

    let work = "L-erdos";
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work,
            "del-erdos",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("desk.db"), &url, "http://127.0.0.1:1");
    cfg.desk = "goldbach".into();
    cfg.desks = vec!["goldbach".into(), "erdos".into()];
    cfg.goldbach_account = Some("team".into());
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: "erdos".into(),
            listed: true,
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status":"open"}),
            updated_at: 1.,
        }])
        .unwrap();

    let dir = tmp.path().join("state");
    let repo = dir.join(work);
    fs::create_dir_all(repo.join("lean/Erdos")).unwrap();
    assert!(Command::new("git")
        .args(["init", "-q"])
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());
    let lease = |problem: &str, handle: &str| {
        fs::write(
            repo.join(".git/goldbach-lease.json"),
            json!({
                "problem":problem, "handle":handle,
                "gap":{"id":work,"file":"lean/Erdos/Proof.lean"}
            })
            .to_string(),
        )
        .unwrap()
    };
    lease("erdos", "team");
    if !registered {
        fs::write(repo.join("fail-registration"), "").unwrap();
    }
    let cli = tmp.path().join("cli");
    fs::write(&cli, r#"#!/bin/sh
echo "$1" >> calls
if [ -f fail-registration ]; then
    [ "$1" = status ] || exit 1
    echo '{"gap":"L-erdos","state":"claimed","submission_id":null}'
elif [ "$1" = submit ]; then
    echo '{"gap":"L-erdos","submission_id":"registered"}'
else
    echo '{"gap":"L-erdos","submission_id":"registered","verdict":"ACCEPTED","version":1,"source_sha256":"DIGEST","points":5,"run_id":7}'
fi
"#.replace("DIGEST", &content_digest(EVEN_CONTENT))).unwrap();
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o755)).unwrap();
    let bridge = GoldbachCliBridge::new(cli, dir, cfg.goldbach_site.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap()["uncertain"],
        1
    );
    drop(rt);

    cfg.desks.clear();
    cfg.goldbach_account = None;
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    if !registered {
        rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(sub.status, SubmissionStatus::RetryScheduled);
        let due = sub.next_retry_at_ms.unwrap();
        let original = sub.dispatch_binding.clone();
        assert!(sub.dispatch_guard_id.is_none());
        assert_eq!(host.lock().unwrap().guard_releases, 1);
        fs::remove_file(repo.join("fail-registration")).unwrap();

        // Host work has no explicit problem. Neither the original checkout
        // nor a replacement Goldbach checkout may redirect this retry.
        for changed in [false, true] {
            if changed {
                let mut gap = rt
                    .store
                    .load_catalogue_cache()
                    .unwrap()
                    .remove(work)
                    .unwrap();
                gap.problem = "goldbach".into();
                rt.store.upsert_catalogue_items(&[gap]).unwrap();
                lease("goldbach", "team");
            }
            let tick = rt.reconcile_and_dispatch_tick(&bridge, due).await.unwrap();
            assert_eq!(tick["deferred"], 1);
            assert_eq!(tick["sent"], 0);
            assert_eq!(host.lock().unwrap().guard_acquire_attempts, 1);
            assert_eq!(
                fs::read_to_string(repo.join("calls")).unwrap(),
                "submit\nstatus\n"
            );
            let sub = rt.adapter.submissions.values().next().unwrap();
            assert_eq!(sub.attempts, 1);
            assert_eq!(sub.next_retry_at_ms, Some(due));
            assert_eq!(sub.dispatch_binding, original);
            assert!(rt.store.list_staged_passes().unwrap().is_empty());
        }
        return;
    }
    lease("erdos", "different-account");
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(fs::read_to_string(repo.join("calls")).unwrap(), "submit\n");
    assert_eq!(host.lock().unwrap().active_guards.len(), 1);

    // A pre-upgrade guarded submission with an account but no desk must
    // never be inferred from current defaults, even with a matching lease.
    lease("erdos", "team");
    let binding = rt
        .adapter
        .submissions
        .values_mut()
        .next()
        .unwrap()
        .dispatch_binding
        .take();
    rt.adapter.persist(&rt.writer, &cfg.db_path).unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap()["deferred"],
        1
    );
    assert_eq!(host.lock().unwrap().guard_releases, 0);
    assert!(rt.store.list_staged_passes().unwrap().is_empty());

    rt.adapter
        .submissions
        .values_mut()
        .next()
        .unwrap()
        .dispatch_binding = binding;
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 5).await.unwrap()["reconciled"],
        1
    );
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.official_receipt.as_ref().unwrap().desk, "erdos");
    assert!(rt
        .store
        .load_staged_pass("goldbach", "registered")
        .unwrap()
        .is_none());
    assert!(rt
        .store
        .load_staged_pass("erdos", "registered")
        .unwrap()
        .is_some());
    assert_eq!(
        fs::read_to_string(repo.join("calls")).unwrap(),
        "submit\nstatus\n"
    );
    assert_eq!(host.lock().unwrap().guard_releases, 1);
}

#[tokio::test]
async fn single_desk_rejects_explicit_host_work_for_a_disabled_problem() {
    let work = "L-disabled";
    let mut state = MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work,
            "del-disabled",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    };
    let mut detail = current_work(&state, "goldbach", work);
    detail["spec"]["problem"] = json!("erdos");
    state.work_overrides.insert(work.into(), detail);
    let host = Arc::new(Mutex::new(state));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(test_config(
        tmp.path().join("disabled.db"),
        &url,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(host.lock().unwrap().guard_acquires, 0);
}

#[cfg(unix)]
#[tokio::test]
async fn disabled_checkout_or_catalogue_alone_blocks_single_desk_guard() {
    use pm_goldbach_adapter::{cutover_store::CachedGap, http_client::GoldbachCliBridge};
    use std::fs;

    let work = "L-other-desk";
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            work,
            "del-other",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("other.db"), &url, "http://127.0.0.1:1");
    let state = tmp.path().join("state");
    let git = state.join(work).join(".git");
    fs::create_dir_all(&git).unwrap();
    let lease = git.join("goldbach-lease.json");
    fs::write(
        &lease,
        json!({"problem":"erdos","handle":"team","gap":{"id":work,"file":"lean/Erdos/Proof.lean"}})
            .to_string(),
    )
    .unwrap();
    let bridge =
        GoldbachCliBridge::new("/bin/false".into(), state, cfg.goldbach_site.clone()).unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap()["deferred"],
        1
    );
    assert_eq!(host.lock().unwrap().guard_acquire_attempts, 0);

    fs::remove_file(lease).unwrap();
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: "erdos".into(),
            listed: true,
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            points: Some(5),
            readiness: None,
            gap: None,
            metadata: json!({}),
            updated_at: 1.,
        }])
        .unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap()["deferred"],
        1
    );
    assert_eq!(host.lock().unwrap().guard_acquire_attempts, 0);
    assert_eq!(rt.adapter.submissions.values().next().unwrap().attempts, 0);
}
