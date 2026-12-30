use super::*;

#[tokio::test]
async fn priority_sync_updates_cache_and_full_sync_preserves_first_seen_history() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("sync_history.sqlite3");
    let mut cfg = test_config(db_path, &host_url, &site_url);
    // Defer detail checks to priority sync so full1 seeds `catalogue_cache` as listed
    // and priority sync verifies retirement + grace pause transitions.
    cfg.import_max = 0;
    let mut rt = AdapterRuntime::open(cfg).unwrap();

    struct MultiGapBridge;
    impl GatewayBridge for MultiGapBridge {
        fn read_catalogue<'a>(
            &'a self,
            _problem: &'a str,
        ) -> BoxFuture<'a, Result<(Value, Value, Vec<Value>), TransportError>> {
            Box::pin(async {
                let rev = "0123456789abcdef0123456789abcdef01234567";
                let rows = vec![
                    json!({"id": "L-retired-gap", "status": "open", "points": 5, "readiness": "ready"}),
                    json!({"id": "L-grace-gap", "status": "open", "points": 3, "readiness": "ready"}),
                ];
                let manifest = json!({"catalogue_revision": rev, "gaps": rows.clone()});
                let registry = json!({"catalogue_revision": rev, "gaps": []});
                Ok((manifest, registry, rows))
            })
        }
        fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            Box::pin(async { SubmitOutcome::OutcomeUnknown })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    let full1 = rt.sync_tick(&MultiGapBridge, 1000.0).await.unwrap();
    assert_eq!(full1["tier"], "full");
    let hist1 = rt.store.load_catalogue_history().unwrap();
    assert_eq!(hist1["first_seen"]["L-retired-gap"], json!(1000.0));

    // Priority sync parses Detail/ExternalState: retires L-retired-gap and pauses L-grace-gap!
    let prio = rt.sync_tick(&MultiGapBridge, 1020.0).await.unwrap();
    assert_eq!(prio["tier"], "priority");
    assert_eq!(prio["retirements"], 1);
    assert_eq!(prio["grace_pauses"], 1);
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-retired-gap"].listed);
    assert!(!cache["L-grace-gap"].listed);

    // Subsequent Full sync preserves the original `first_seen` timestamp from t=1000.0!
    let full2 = rt.sync_tick(&MultiGapBridge, 1400.0).await.unwrap();
    assert_eq!(full2["tier"], "full");
    let hist2 = rt.store.load_catalogue_history().unwrap();
    assert_eq!(hist2["first_seen"]["L-retired-gap"], json!(1000.0));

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

#[tokio::test]
async fn single_desk_legacy_uppercase_desk_label_validates_and_syncs_goldbach() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("legacy_desk.sqlite3"), &host_url, &site_url);
    cfg.desk = "D1".into();
    cfg.desks = vec![];
    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.problems(), vec!["goldbach"]);

    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    let sync = rt.sync_tick(&bridge, 1000.0).await.unwrap();
    assert_eq!(sync["tier"], "full");
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert_eq!(cache["L-even-prime"].problem, "goldbach");
}

#[tokio::test]
async fn live_upstream_contract_sync_imports_file_only_open_and_skips_refuted_and_proved() {
    struct LiveShapeBridge;
    impl GatewayBridge for LiveShapeBridge {
        fn read_catalogue<'a>(
            &'a self,
            problem: &'a str,
        ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
            Box::pin(async move {
                let rev = "944da691d2d02f918c8112399310a7a406da20d1";
                let gaps = if problem == "goldbach" {
                    vec![
                        json!({"id": "L-goldbach-proved-one", "generated": false, "proved": true, "statement_sha256": "a".repeat(64)}),
                        json!({"id": "L-goldbach-refuted-one", "generated": false, "proved": false, "statement_sha256": "b".repeat(64)}),
                        json!({"id": "L-goldbach-open-one", "generated": false, "proved": false, "statement_sha256": "c".repeat(64)}),
                    ]
                } else {
                    vec![
                        json!({"id": "L-erdos-open-one", "generated": false, "proved": false, "statement_sha256": "d".repeat(64)}),
                    ]
                };
                let manifest = json!({
                    "catalogue_revision": rev,
                    "desk": {"assignments": {"L-goldbach-cut-1": "working"}},
                    "gaps": gaps,
                });
                Ok((manifest.clone(), manifest, gaps))
            })
        }
        fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            Box::pin(async { SubmitOutcome::OutcomeUnknown })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;

    let fetched = Arc::new(Mutex::new(Vec::<String>::new()));
    let fetched_gb = fetched.clone();
    let fetched_er = fetched.clone();
    let live_site = Router::new()
        .route(
            "/api/task",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let fetched = fetched_gb.clone();
                async move {
                    let lemma = q.get("lemma").cloned().unwrap_or_default();
                    fetched.lock().unwrap().push(lemma.clone());
                    if lemma == "L-goldbach-refuted-one" {
                        Json(json!({
                            "id": lemma,
                            "proved": false,
                            "resolved": true,
                            "claims_closed": false,
                            "refutation": {"status": "verified", "pr": 0, "handle": "wutuo6"},
                            "points": null,
                            "file": "lean/Conjectures/Goldbach/RefutedOne.lean",
                            "statement": "True",
                            "imports": []
                        }))
                        .into_response()
                    } else {
                        Json(json!({
                            "id": lemma,
                            "proved": false,
                            "resolved": false,
                            "claims_closed": false,
                            "refutation": null,
                            "points": 13719,
                            "readiness": "ready",
                            "file": "lean/Conjectures/Goldbach/OpenOne.lean",
                            "statement": "True",
                            "imports": []
                        }))
                        .into_response()
                    }
                }
            }),
        )
        .route(
            "/problems/erdos/api/task",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let fetched = fetched_er.clone();
                async move {
                    let lemma = q.get("lemma").cloned().unwrap_or_default();
                    fetched.lock().unwrap().push(lemma.clone());
                    Json(json!({
                        "id": lemma,
                        "proved": false,
                        "resolved": false,
                        "claims_closed": false,
                        "refutation": null,
                        "points": 10170,
                        "readiness": "ready",
                        "file": "lean/Conjectures/Erdos/OpenOne.lean",
                        "statement": "True",
                        "imports": ["Mathlib"]
                    }))
                    .into_response()
                }
            }),
        );
    let (site_url, _site_stop) = spawn_router(live_site).await;

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        tmp.path().join("live-contract.sqlite3"),
        &host_url,
        &site_url,
    );
    cfg.desks = vec!["goldbach".into(), "erdos".into()];
    cfg.goldbach_account = Some("team".into());
    cfg.import_max = 10;
    cfg.import_min_points = 100;

    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let res = rt.sync_tick(&LiveShapeBridge, 1000.0).await.unwrap();
    assert_eq!(res["state"], "ok");
    assert_eq!(res["imported"], 2);
    assert_eq!(res["fetch_errors"], 0);
    assert_eq!(res["parse_errors"], 0);

    // Proved item was never fetched; refuted item was fetched once, delisted, and NOT imported.
    let seen = fetched.lock().unwrap().clone();
    assert!(!seen.contains(&"L-goldbach-proved-one".to_string()));
    assert!(seen.contains(&"L-goldbach-refuted-one".to_string()));

    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-goldbach-proved-one"].listed);
    assert!(!cache["L-goldbach-refuted-one"].listed);
    assert!(cache["L-goldbach-open-one"].listed);
    assert_eq!(cache["L-goldbach-open-one"].points, Some(13719));
    assert_eq!(
        cache["L-goldbach-open-one"]
            .gap
            .as_ref()
            .unwrap()
            .module_name,
        "Conjectures.Goldbach.OpenOne"
    );
    assert!(cache["L-erdos-open-one"].listed);
    assert_eq!(
        cache["L-erdos-open-one"].gap.as_ref().unwrap().module_name,
        "Conjectures.Erdos.OpenOne"
    );

    let host_works: Vec<String> = host_state
        .lock()
        .unwrap()
        .works
        .iter()
        .map(|w| w["work_id"].as_str().unwrap().to_string())
        .collect();
    assert!(host_works.contains(&"L-goldbach-open-one".to_string()));
    assert!(host_works.contains(&"L-erdos-open-one".to_string()));
    assert!(!host_works.contains(&"L-goldbach-refuted-one".to_string()));
    assert!(!host_works.contains(&"L-goldbach-proved-one".to_string()));
}
