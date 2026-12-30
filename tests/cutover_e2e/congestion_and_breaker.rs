use super::*;

#[tokio::test]
async fn congestion_and_breaker_persist_snapshots_to_sqlite() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        // Real ProofMesh v4 `/api/v4/projects/{project}/work` schema (no legacy `leaves_total` / `GOLDBACH_PROVED`).
        works: vec![
            json!({
                "project_id": "goldbach",
                "work_id": "L-stalled",
                "title": "Goldbach gap L-stalled",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 1,
                "lease_epoch": 0,
                "enabled": true,
                "status": "ACCEPTED",
                "claimable": false,
                "delivery_id": "del-stalled",
                "verification_status": "unverified"
            }),
            json!({
                "project_id": "goldbach",
                "work_id": "L-poison-host",
                "title": "Goldbach gap L-poison-host",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 1,
                "lease_epoch": 2,
                "enabled": true,
                "status": "LEASED",
                "claimable": false,
                "delivery_id": null,
                "verification_status": "unverified"
            }),
        ],
        deliveries: (1..=10)
            .map(|v| revision_delivery("L-poison-host", v, Some("STATEMENT_FALSE")))
            .collect(),
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("ops.sqlite3");
    let rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();

    let s1 = rt.congestion_tick(100.0).await.unwrap();
    assert!(s1.records.is_empty());
    let s2 = rt.congestion_tick(165.0).await.unwrap();
    assert_eq!(s2.records.len(), 1);
    assert_eq!(s2.records[0].task_id, "L-stalled");
    assert_eq!(s2.records[0].recommended_action, "adapter-dispatch");

    let b_host = rt.breaker_tick_from_host(190.0).await.unwrap();
    assert_eq!(b_host.alerts, ["L-poison-host"]);
    assert_eq!(b_host.paused_now, ["L-poison-host"]);

    let b1 = rt
        .breaker_tick(
            &[TaskFailureFacts {
                task_id: "L-poison".into(),
                false_count: 10,
                stuck_count: 1,
                active_leases: 5,
                reset_through: 0,
            }],
            200.0,
        )
        .unwrap();
    assert_eq!(b1.alerts, ["L-poison"]);
    assert_eq!(b1.paused_now, ["L-poison"]);
    assert_eq!(rt.store.load_breaker_snapshot().unwrap().records.len(), 1);
}

#[tokio::test]
async fn breaker_alerts_only_on_tenth_confirmed_revision_without_auto_pause() {
    let gap = "L-audit";
    let mut deliveries: Vec<_> = (1..=9)
        .map(|v| revision_delivery(gap, v, Some("STATEMENT_FALSE")))
        .collect();
    deliveries.extend((10..=19).map(|v| revision_delivery(gap, v, None)));
    deliveries.push(revision_delivery(gap, 20, Some("NOT_STATEMENT_FALSE")));
    // A legacy list has no classification, even if detail carries a note.
    let mut legacy = revision_delivery(gap, 21, None);
    legacy
        .as_object_mut()
        .unwrap()
        .remove("review_failure_class");
    legacy["review_note"] = json!("STATEMENT_FALSE");
    deliveries.push(legacy);
    let mut other = revision_delivery(gap, 22, Some("STATEMENT_FALSE"));
    other["project_id"] = json!("other");
    deliveries.push(other);
    let mut accepted = revision_delivery(gap, 23, Some("STATEMENT_FALSE"));
    accepted["review_status"] = json!("accepted");
    deliveries.push(accepted);
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries,
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("breaker.db"), &url, "http://127.0.0.1:1");
    config.breaker_auto_pause = false;
    let rt = AdapterRuntime::open(config).unwrap();
    let first = rt.breaker_tick_from_host(100.0).await.unwrap();
    assert!(first.alerts.is_empty());
    assert!(first.snapshot.records.is_empty());

    let mut tenth = revision_delivery(gap, 24, Some("STATEMENT_FALSE"));
    tenth["verification_status"] = json!("verified");
    host.lock().unwrap().deliveries.push(tenth);
    let tripped = rt.breaker_tick_from_host(200.0).await.unwrap();
    assert_eq!(tripped.alerts, [gap]);
    assert!(tripped.paused_now.is_empty());
    assert_eq!(tripped.snapshot.records[0].false_count, 10);
    assert!(!tripped.snapshot.trip_state[gap].paused_by_breaker);
    assert!(rt
        .breaker_tick_from_host(300.0)
        .await
        .unwrap()
        .alerts
        .is_empty());
}

#[tokio::test]
async fn breaker_filters_statement_false_tracks_lease_epoch_and_defers_paused_dispatch() {
    let mut deliveries: Vec<Value> = (1..=10)
        .map(|v| revision_delivery("L-paused-gap", v, Some("STATEMENT_FALSE")))
        .collect();
    // Benign style revisions MUST NOT count toward false_count.
    deliveries.extend((1..=12).map(|v| revision_delivery("L-benign-gap", v, None)));

    let host_state = Arc::new(Mutex::new(MockHostState {
        works: vec![
            json!({
                "project_id": "goldbach",
                "work_id": "L-paused-gap",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 10,
                "lease_epoch": 5,
                "enabled": true,
                "status": "LEASED",
                "verification_status": "unverified"
            }),
            json!({
                "project_id": "goldbach",
                "work_id": "L-benign-gap",
                "kind": "theorem",
                "bench_id": "lean4",
                "manifest_version": "0.1.0",
                "work_version": 12,
                "lease_epoch": 2,
                "enabled": true,
                "status": "LEASED",
                "verification_status": "unverified"
            }),
        ],
        deliveries,
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("breaker-pause.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();

    let b = rt.breaker_tick_from_host(100.0).await.unwrap();
    assert_eq!(b.alerts, ["L-paused-gap"]);
    assert_eq!(b.paused_now, ["L-paused-gap"]);
    assert_eq!(b.snapshot.records.len(), 1);
    assert_eq!(b.snapshot.records[0].task_id, "L-paused-gap");
    assert_eq!(b.snapshot.records[0].false_count, 10);
    assert_eq!(b.snapshot.records[0].active_leases, 5);
    assert!(b.snapshot.records[0].lease_backlog);
    assert!(b.snapshot.trip_state["L-paused-gap"].paused_by_breaker);
    assert!(!b.snapshot.trip_state.contains_key("L-benign-gap"));

    // Add accepted l2_merged deliveries for both paused and healthy gaps.
    {
        let mut h = host_state.lock().unwrap();
        h.deliveries.push(accepted_delivery(
            "goldbach",
            "L-paused-gap",
            "del-paused-ok",
            11,
            EVEN_CONTENT,
        ));
        h.deliveries.push(accepted_delivery(
            "goldbach",
            "L-healthy-gap",
            "del-healthy-ok",
            1,
            CRASH_CONTENT,
        ));
    }

    let ingest = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingest["ingested"], 2);
    assert_eq!(ingest["rechecked"], 2);

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-healthy-1".into(),
            source_sha256: content_digest(CRASH_CONTENT),
            run_id: Some(9),
            version: Some(1),
            total_points: Some(4.0),
        },
        QueryStatusOutcome::NotFound,
    );
    let dispatch = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(dispatch["sent"], 1);
    assert_eq!(dispatch["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(host_state.lock().unwrap().guard_acquires, 1);

    let paused_sub = rt
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-paused-ok")
        .unwrap();
    assert_eq!(paused_sub.status, SubmissionStatus::Pending);
    assert_eq!(paused_sub.attempts, 0);

    let healthy_sub = rt
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-healthy-ok")
        .unwrap();
    assert_eq!(healthy_sub.status, SubmissionStatus::Reconciled);
}
