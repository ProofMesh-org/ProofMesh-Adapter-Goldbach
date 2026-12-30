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
