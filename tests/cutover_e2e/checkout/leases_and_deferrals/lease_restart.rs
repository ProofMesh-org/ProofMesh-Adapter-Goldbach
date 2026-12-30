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
