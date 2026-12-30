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
