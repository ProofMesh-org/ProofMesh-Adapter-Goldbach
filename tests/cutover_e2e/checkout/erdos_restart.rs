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
