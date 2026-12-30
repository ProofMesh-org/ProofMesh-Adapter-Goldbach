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
