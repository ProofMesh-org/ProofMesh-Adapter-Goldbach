use super::*;
use pm_goldbach_adapter::goldbach_sync::Source;

struct CompactCatalogue {
    ids: &'static [&'static str],
    revision: char,
}

impl GatewayBridge for CompactCatalogue {
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async move {
            let rows = self
                .ids
                .iter()
                .filter(|_| problem == "goldbach")
                .map(|id| json!({"id": id, "proved": false, "points": 5}))
                .collect::<Vec<_>>();
            let manifest = json!({
                "desk": problem, "catalogue_revision": self.revision.to_string().repeat(40),
                "gaps": rows
            });
            Ok((manifest.clone(), manifest, rows))
        })
    }

    fn submit<'a>(&'a self, _: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        unreachable!()
    }

    fn query_status<'a>(&'a self, _: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome> {
        unreachable!()
    }
}

fn task_detail(id: &str) -> Value {
    json!({
        "id": id, "proved": false, "resolved": false, "refutation": null,
        "file": "lean/Conjectures/Goldbach/Example.lean", "statement": "True",
        "imports": ["Mathlib"]
    })
}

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

fn quota_site(calls: Arc<Mutex<Vec<String>>>, limited: &'static [usize]) -> Router {
    Router::new().route(
        "/api/task",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let calls = calls.clone();
            async move {
                let id = &q["lemma"];
                let mut calls = calls.lock().unwrap();
                calls.push(id.clone());
                if limited.contains(&calls.len()) {
                    return (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "30")])
                        .into_response();
                }
                let mut detail = task_detail(id);
                if matches!(id.as_str(), "L-first" | "L-second") {
                    detail["refutation"] = json!({"status": "verified"});
                    detail["readiness"] = json!("refuted");
                }
                Json(detail).into_response()
            }
        }),
    )
}

#[tokio::test]
async fn full_sync_resumes_past_refutations_across_two_quota_windows_and_restarts() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(quota_site(calls.clone(), &[2, 4])).await;
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let (host, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("quota.db"), &host, &site);
    let catalogue = CompactCatalogue {
        ids: &["L-first", "L-second", "L-third"],
        revision: 'a',
    };
    for (now, completed) in [(1000., 1), (1030., 2)] {
        let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
        let result = rt.sync_tick(&catalogue, now).await.unwrap();
        assert_eq!(result["retry_after"], now + 30.);
        assert_eq!(
            rt.sync_tick(&catalogue, now + 29.).await.unwrap()["state"],
            "deferred"
        );
        let progress = rt
            .store
            .load_sync_checkpoint(Source::Host)
            .unwrap()
            .progress;
        assert_eq!(progress.full_sync_runs, 0);
        assert_eq!(
            progress.full_cursor.unwrap().next_task,
            catalogue.ids[completed]
        );
        let cache = rt.store.load_catalogue_cache().unwrap();
        assert_eq!(cache.len(), completed);
        assert!(cache.values().all(|entry| !entry.listed));
        assert!(rt.store.load_catalogue_history().unwrap().is_null());
    }
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let result = rt.sync_tick(&catalogue, 1060.).await.unwrap();
    assert_eq!(result["tier"], "full");
    assert_eq!(result["imported"], 1);
    assert_eq!(result["checked"], 3);
    let history = rt.store.load_catalogue_history().unwrap();
    for id in ["L-first", "L-second"] {
        let row = &history["catalogue"][id];
        assert_eq!(row["listed"], false);
        assert_eq!(row["gap"]["refutation"]["status"], "verified");
        assert_eq!(row["readiness"], "refuted");
        assert_eq!(history["first_seen"][id], 1000.);
    }
    let work = host_state.lock().unwrap().works.clone();
    assert_eq!(work.len(), 1);
    assert_eq!(work[0]["work_id"], "L-third");
    let progress = rt
        .store
        .load_sync_checkpoint(Source::Host)
        .unwrap()
        .progress;
    assert_eq!(progress.full_sync_runs, 1);
    assert_eq!(progress.rate_limit_deferrals, 2);
    assert_eq!(progress.retry_after, 0.);
    assert!(progress.full_cursor.is_none());
    assert_eq!(
        rt.sync_tick(&catalogue, 1080.).await.unwrap()["tier"],
        "priority"
    );
    assert_eq!(
        *calls.lock().unwrap(),
        ["L-first", "L-second", "L-second", "L-third", "L-third", "L-third"]
    );
}

#[tokio::test]
async fn changed_revision_or_desk_set_discards_the_full_scan_prefix() {
    for change_desks in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (site, _s) = spawn_router(quota_site(calls.clone(), &[2])).await;
        let (host, _h) = spawn_router(mock_host_router(Default::default())).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = test_config(tmp.path().join("reset.db"), &host, &site);
        cfg.goldbach_account = Some("team".into());
        let mut catalogue = CompactCatalogue {
            ids: &["L-first", "L-third"],
            revision: 'a',
        };
        let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
        assert_eq!(
            rt.sync_tick(&catalogue, 1000.).await.unwrap()["state"],
            "deferred"
        );
        drop(rt);
        if change_desks {
            cfg.desks.push("erdos".into());
        } else {
            catalogue.revision = 'b';
        }
        let mut rt = AdapterRuntime::open(cfg).unwrap();
        assert_eq!(
            rt.sync_tick(&catalogue, 1030.).await.unwrap()["tier"],
            "full"
        );
        assert_eq!(
            *calls.lock().unwrap(),
            ["L-first", "L-third", "L-first", "L-third"]
        );
    }
}

#[tokio::test]
async fn revision_reset_delists_imports_from_the_unpublished_prefix() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(quota_site(calls.clone(), &[2, 4])).await;
    let state = Arc::new(Mutex::new(MockHostState::default()));
    let (host, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("reset-import.db"), &host, &site);
    cfg.desks.push("erdos".into());
    cfg.goldbach_account = Some("team".into());
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let mut catalogue = CompactCatalogue {
        ids: &["L-open-a", "L-open-b"],
        revision: 'a',
    };
    assert_eq!(
        rt.sync_tick(&catalogue, 1000.).await.unwrap()["retry_after"],
        1030.
    );
    assert_eq!(state.lock().unwrap().works[0]["work_id"], "L-open-a");
    assert!(rt.store.load_catalogue_history().unwrap().is_null());
    assert!(rt.store.load_catalogue_cache().unwrap()["L-open-a"].listed);
    state.lock().unwrap().deliveries.push(accepted_delivery(
        "goldbach",
        "L-open-a",
        "del-a",
        1,
        EVEN_CONTENT,
    ));
    rt.ingest_deliveries_tick(1_000_000).await.unwrap();
    assert_eq!(
        rt.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::Pending
    );
    drop(rt);

    catalogue.revision = 'b';
    catalogue.ids = &["L-open-b"];
    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    for now in [1030., 1330.] {
        assert_eq!(rt.sync_tick(&catalogue, now).await.unwrap()["tier"], "full");
        let cache = rt.store.load_catalogue_cache().unwrap();
        assert!(cache["L-open-b"].listed);
        assert!(!cache["L-open-a"].listed);
        let dispatch = rt
            .reconcile_and_dispatch_tick(&bridge, (now * 1000.) as u64)
            .await
            .unwrap();
        assert_eq!(dispatch["deferred"], 1);
        assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    }
    // B now has published history. It sorts after the next rate-limited
    // detail, but the active snapshot already confirms its withdrawal.
    catalogue.revision = 'c';
    catalogue.ids = &["L-first"];
    assert_eq!(
        rt.sync_tick(&catalogue, 1630.).await.unwrap()["state"],
        "deferred"
    );
    let cache = rt.store.load_catalogue_cache().unwrap();
    assert!(!cache["L-open-a"].listed);
    assert!(!cache["L-open-b"].listed);
    assert_eq!(
        *calls.lock().unwrap(),
        ["L-open-a", "L-open-b", "L-open-b", "L-first"]
    );
}

#[tokio::test]
async fn recurring_quota_reserves_one_priority_read_before_the_next_full_scan() {
    // One successful detail per 300s window, even across adapter restarts.
    let clock = Arc::new(AtomicUsize::new(700));
    let now = clock.clone();
    let used = Arc::new(AtomicUsize::new(0));
    let site = Router::new().route(
        "/api/task",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let now = now.load(Ordering::SeqCst);
            let deadline = now + 300 - (now - 700) % 300;
            let exhausted = used.swap(deadline, Ordering::SeqCst) == deadline;
            async move {
                if exhausted {
                    return (
                        StatusCode::TOO_MANY_REQUESTS,
                        [(header::RETRY_AFTER, (deadline - now).to_string())],
                    )
                        .into_response();
                }
                let id = &q["lemma"];
                let mut detail = task_detail(id);
                if matches!(id.as_str(), "L-first" | "L-second") {
                    detail["refutation"] = json!({"status": "verified"});
                } else if id == "L-paused" && now == 700 {
                    detail["answer_review"] = json!(true);
                }
                Json(detail).into_response()
            }
        }),
    );
    let (site, _s) = spawn_router(site).await;
    let state = Arc::new(Mutex::new(MockHostState::default()));
    let (host, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("recurring.db"), &host, &site);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let mut catalogue = CompactCatalogue {
        ids: &["L-paused"],
        revision: 'a',
    };
    rt.sync_tick(&catalogue, 700.).await.unwrap();
    assert!(!rt.store.load_catalogue_cache().unwrap()["L-paused"].listed);
    state.lock().unwrap().works = vec![json!({"work_id":"L-paused"}), json!({"work_id":"L-spare"})];
    catalogue.ids = &["L-first", "L-second", "L-paused", "L-spare"];
    catalogue.revision = 'b';

    clock.store(1000, Ordering::SeqCst);
    assert_eq!(
        rt.sync_tick(&catalogue, 1000.).await.unwrap()["retry_after"],
        1300.
    );
    clock.store(1300, Ordering::SeqCst);
    assert_eq!(
        rt.sync_tick(&catalogue, 1300.).await.unwrap()["tier"],
        "full"
    );
    clock.store(1315, Ordering::SeqCst);
    assert_eq!(
        rt.sync_tick(&catalogue, 1315.).await.unwrap()["retry_after"],
        1600.
    );
    assert!(!rt.store.load_catalogue_cache().unwrap()["L-paused"].listed);
    drop(rt);

    let mut rt = AdapterRuntime::open(cfg).unwrap();
    assert_eq!(
        rt.sync_tick(&catalogue, 1599.).await.unwrap()["state"],
        "deferred"
    );
    clock.store(1600, Ordering::SeqCst);
    let priority = rt.sync_tick(&catalogue, 1600.).await.unwrap();
    assert_eq!(priority["tier"], "priority");
    assert_eq!(priority["checked"], 1);
    assert!(rt.store.load_catalogue_cache().unwrap()["L-paused"].listed);

    // The second priority candidate must yield to the overdue full scan.
    clock.store(1615, Ordering::SeqCst);
    assert_eq!(
        rt.sync_tick(&catalogue, 1615.).await.unwrap()["retry_after"],
        1900.
    );
    let progress = rt
        .store
        .load_sync_checkpoint(Source::Host)
        .unwrap()
        .progress;
    assert_eq!(progress.full_cursor.unwrap().next_task, "L-first");
    clock.store(1900, Ordering::SeqCst);
    assert_eq!(
        rt.sync_tick(&catalogue, 1900.).await.unwrap()["retry_after"],
        2200.
    );
    clock.store(2200, Ordering::SeqCst);
    assert_eq!(
        rt.sync_tick(&catalogue, 2200.).await.unwrap()["tier"],
        "full"
    );
}

#[tokio::test]
async fn a_withdrawn_pause_needs_both_relisting_and_fresh_detail() {
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = calls.clone();
    let site = Router::new().route(
        "/api/task",
        get(move || {
            let mut detail = task_detail("L-paused");
            if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                detail["claims_closed"] = json!(true);
            }
            async move { Json(detail) }
        }),
    );
    let (site, _s) = spawn_router(site).await;
    let (host, _h) = spawn_router(mock_host_router(Default::default())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("withdrawn.db"), &host, &site);
    cfg.import_max = 0;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let listed = CompactCatalogue {
        ids: &["L-paused"],
        revision: 'a',
    };
    let empty = CompactCatalogue {
        ids: &[],
        revision: 'b',
    };
    rt.sync_tick(&listed, 1000.).await.unwrap();
    rt.sync_tick(&listed, 1020.).await.unwrap();
    assert!(!rt.store.load_catalogue_cache().unwrap()["L-paused"].listed);
    rt.sync_tick(&empty, 1300.).await.unwrap();
    rt.sync_tick(&empty, 1320.).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    rt.sync_tick(&listed, 1600.).await.unwrap();
    assert!(!rt.store.load_catalogue_cache().unwrap()["L-paused"].listed);
    rt.sync_tick(&listed, 1620.).await.unwrap();
    assert!(rt.store.load_catalogue_cache().unwrap()["L-paused"].listed);
}

#[tokio::test]
async fn resumed_full_scan_keeps_its_import_limit() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(quota_site(calls.clone(), &[2])).await;
    let state = Arc::new(Mutex::new(MockHostState::default()));
    let (host, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("budget.db"), &host, &site);
    cfg.import_max = 2;
    let catalogue = CompactCatalogue {
        ids: &["L-open-a", "L-open-b", "L-open-c"],
        revision: 'a',
    };
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    assert_eq!(
        rt.sync_tick(&catalogue, 1000.).await.unwrap()["state"],
        "deferred"
    );
    assert_eq!(state.lock().unwrap().works.len(), 1);
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let checkpoint = rt.store.load_sync_checkpoint(Source::Host).unwrap();
    assert_eq!(checkpoint.progress.full_cursor.unwrap().imported, 1);
    let result = rt.sync_tick(&catalogue, 1030.).await.unwrap();
    assert_eq!(result["tier"], "full");
    assert_eq!(result["imported"], 2);
    assert_eq!(state.lock().unwrap().works.len(), 2);
    assert_eq!(*calls.lock().unwrap(), ["L-open-a", "L-open-b", "L-open-b"]);
}
