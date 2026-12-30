#[tokio::test]
async fn priority_sync_updates_cache_and_full_sync_preserves_first_seen_history() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        works: vec![
            json!({"work_id": "L-retired-gap"}),
            json!({"work_id": "L-grace-gap"}),
        ],
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-retired-gap",
            "del-retired",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let grace_reads = Arc::new(AtomicUsize::new(0));
    let site = Router::new().route(
        "/api/task",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let reads = grace_reads.clone();
            async move {
                let id = &q["lemma"];
                let mut detail = task_detail(id);
                if id == "L-retired-gap" {
                    detail["resolved"] = json!(true);
                    detail["refutation"] = json!({"status": "verified"});
                } else {
                    match reads.fetch_add(1, Ordering::SeqCst) {
                        0 => detail["grace_period"] = json!(true),
                        1 => detail["id"] = json!("L-other-gap"),
                        2 => detail["refutation"] = json!({"status": "pending"}),
                        _ => {}
                    }
                }
                Json(detail)
            }
        }),
    );
    let (site_url, _g) = spawn_router(site).await;

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        tmp.path().join("sync_history.sqlite3"),
        &host_url,
        &site_url,
    );
    cfg.desks.push("erdos".into());
    cfg.goldbach_account = Some("team".into());
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let catalogue = CompactCatalogue {
        ids: &["L-retired-gap", "L-grace-gap"],
        revision: 'a',
    };

    let full1 = rt.sync_tick(&catalogue, 1000.0).await.unwrap();
    assert_eq!(full1["tier"], "full");
    let hist1 = rt.store.load_catalogue_history().unwrap();
    assert_eq!(hist1["first_seen"]["L-retired-gap"], json!(1000.0));

    // Establish a send-ready candidate before priority detail blocks dispatch.
    rt.ingest_deliveries_tick(1_000_000).await.unwrap();
    assert_eq!(rt.adapter.submissions.len(), 1);
    assert_eq!(
        rt.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::Pending
    );

    let prio = rt.sync_tick(&catalogue, 1020.0).await.unwrap();
    assert_eq!(prio["tier"], "priority");
    assert_eq!(prio["retirements"], 1);
    assert_eq!(prio["grace_pauses"], 1);
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-retired-gap"].listed);
    assert!(!cache["L-grace-gap"].listed);

    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let full2 = rt.sync_tick(&catalogue, 1400.0).await.unwrap();
    assert_eq!(full2["tier"], "full");
    let hist2 = rt.store.load_catalogue_history().unwrap();
    assert_eq!(hist2["first_seen"]["L-retired-gap"], json!(1000.0));

    assert_eq!(hist2["catalogue"]["L-retired-gap"]["listed"], false);
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-retired-gap"].listed);
    assert!(!cache["L-grace-gap"].listed);

    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    let dispatch = rt
        .reconcile_and_dispatch_tick(&bridge, 1_400_001)
        .await
        .unwrap();
    assert_eq!(dispatch["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);

    // Neither another task's open response nor an ambiguous verdict lifts a pause.
    for (now, reopened) in [(1420., false), (1440., false), (1460., true)] {
        assert_eq!(
            rt.sync_tick(&catalogue, now).await.unwrap()["tier"],
            "priority"
        );
        let cache = rt.store.load_catalogue_cache().unwrap();
        assert_eq!(cache["L-grace-gap"].listed, reopened);
        assert!(!cache["L-retired-gap"].listed);
    }

    // Also confirm ProofMeshHostClient refuses cross-origin settlement sink push!
    let client = ProofMeshHostClient::new(
        Url::parse("https://pm.example").unwrap(),
        Some(HOST_TOKEN.into()),
    )
    .unwrap();
    let cross_origin = Url::parse("https://evil.example/settlements").unwrap();
    let dummy_event = pm_goldbach_adapter::cutover_store::ScoreLedgerEvent {
        event_id: "e1".into(),
        source: "problem_pass".into(),
        member_id: "alice".into(),
        subject: "D1:R1".into(),
        points: 1.0,
        reversal_of: None,
        idempotency_key: "D1:R1:settle:alice".into(),
        created_at: 1.0,
        host_pushed_at: None,
    };
    assert!(matches!(
        client
            .push_settlement_event(&cross_origin, &dummy_event)
            .await,
        Err(TransportError::InvalidUrl)
    ));
}
