#[tokio::test]
async fn auto_verified_work_waits_for_proof_and_respects_parent_revocation() {
    let mut delivery = accepted_delivery("goldbach", "L-proof", "del-proof", 1, EVEN_CONTENT);
    delivery["verification_status"] = json!("unverified");
    let mut state = MockHostState {
        deliveries: vec![delivery],
        ..Default::default()
    };
    let mut work = current_work(&state, "goldbach", "L-proof");
    work["manifest"]["delivery_kinds"]["theorem"] = json!({"auto_verify_capability":"lean4:l1"});
    work["verification_status"] = json!("unverified");
    state.work_overrides.insert("L-proof".into(), work);
    let host_state = Arc::new(Mutex::new(state));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(test_config(
        tmp.path().join("proof.db"),
        &host_url,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    let tick = rt.ingest_deliveries_tick(1_000).await.unwrap();
    assert_eq!(tick["ingested"], 1);
    assert_eq!(tick["rechecked"], 0);
    host_state.lock().unwrap().deliveries[0]["verification_status"] = json!("verified");
    assert_eq!(
        rt.ingest_deliveries_tick(2_000).await.unwrap()["rechecked"],
        0
    );
    host_state
        .lock()
        .unwrap()
        .work_overrides
        .get_mut("L-proof")
        .unwrap()["verification_status"] = json!("verified");
    assert_eq!(
        rt.ingest_deliveries_tick(3_000).await.unwrap()["rechecked"],
        1
    );

    // The per-work track is still granted. A dispatch-only tick must consult
    // the current parent grant even without another ingest pass.
    let now = rt.adapter.updated_at_ms + 1;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: false,
            },
            now,
        )
        .unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, now + 1)
            .await
            .unwrap()["deferred"],
        1
    );
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rt.adapter.submissions.values().next().unwrap().attempts, 0);

    // A new grant must neither rewrite the old event fingerprint nor revive
    // a submission that was authorized in the previous grant epoch.
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: true,
            },
            now + 2,
        )
        .unwrap();
    let replay = rt.ingest_deliveries_tick(now + 3).await.unwrap();
    assert_eq!(replay["ingested"], 0);
    rt.reconcile_and_dispatch_tick(&bridge, now + 4)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
}
