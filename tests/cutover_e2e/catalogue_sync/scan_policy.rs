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

#[tokio::test]
async fn monitor_only_skips_complete_and_compact_gaps_but_keeps_host_withdrawals() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(quota_site(calls.clone(), &[])).await;
    let state = Arc::new(Mutex::new(MockHostState::default()));
    let (host, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("monitor.db"), &host, &site);
    cfg.v4_static_mirror = false;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    assert_eq!(rt.sync_tick(&bridge, 1000.).await.unwrap()["imported"], 0);
    assert!(state.lock().unwrap().works.is_empty());
    assert_eq!(rt.status_summary().unwrap()["v4_static_mirror"], false);

    // A legitimate existing Host item must still get detail-based closure checks.
    state
        .lock()
        .unwrap()
        .works
        .push(json!({"work_id":"L-first"}));
    let catalogue = CompactCatalogue {
        ids: &["L-first", "L-goldbach-cut-unused", "L-erdos-new"],
        revision: 'b',
    };
    let full = rt.sync_tick(&catalogue, 1300.).await.unwrap();
    assert_eq!(full["imported"], 0);
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(rt.sync_tick(&catalogue, 1320.).await.unwrap()["checked"], 1);
    assert_eq!(*calls.lock().unwrap(), ["L-first"]);
    assert!(!rt.store.load_catalogue_cache().unwrap()["L-first"].listed);
    assert_eq!(state.lock().unwrap().works.len(), 1);
}

#[tokio::test]
async fn disabling_mirror_during_a_rate_limited_scan_cannot_resume_imports() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(quota_site(calls.clone(), &[2])).await;
    let state = Arc::new(Mutex::new(MockHostState::default()));
    let (host, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("upgrade.db"), &host, &site);
    let catalogue = CompactCatalogue {
        ids: &["L-open-a", "L-open-b"],
        revision: 'a',
    };
    {
        let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
        assert_eq!(
            rt.sync_tick(&catalogue, 1000.).await.unwrap()["state"],
            "deferred"
        );
        assert_eq!(state.lock().unwrap().works.len(), 1);
    }
    cfg.v4_static_mirror = false;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    assert_eq!(
        rt.sync_tick(&catalogue, 1015.).await.unwrap()["state"],
        "deferred"
    );
    let result = rt.sync_tick(&catalogue, 1030.).await.unwrap();
    assert_eq!(result["imported"], 0);
    assert_eq!(*calls.lock().unwrap(), ["L-open-a", "L-open-b"]);
    rt.sync_tick(&catalogue, 1050.).await.unwrap();
    assert_eq!(*calls.lock().unwrap(), ["L-open-a", "L-open-b", "L-open-a"]);
    assert_eq!(state.lock().unwrap().works.len(), 1);

    // The local import history remains after the Host archives a mirror.
    // It must neither re-create that item nor keep fetching its detail.
    state.lock().unwrap().works.clear();
    assert_eq!(
        rt.sync_tick(&catalogue, 1400.).await.unwrap()["imported"],
        0
    );
    assert_eq!(rt.sync_tick(&catalogue, 1420.).await.unwrap()["checked"], 0);
    assert_eq!(calls.lock().unwrap().len(), 3);
    assert!(state.lock().unwrap().works.is_empty());
}
