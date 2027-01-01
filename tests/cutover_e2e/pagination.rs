use super::*;
use pm_goldbach_adapter::goldbach_sync::Source;

#[tokio::test]
async fn incomplete_second_work_page_preserves_monitor_membership_and_checkpoint() {
    let second = Arc::new(Mutex::new(json!({
        "work": [{"work_id":"L-even-prime"}], "next_after":null
    })));
    let page = second.clone();
    let host = Router::new()
        .route(
            "/api/v4/projects/{project}",
            get(|| async { Json(json!({"project_id":"goldbach","benches":[]})) }),
        )
        .route(
            "/api/v4/projects/{project}/work",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let page = page.clone();
                async move {
                    Json(match q.get("after").map(String::as_str) {
                        None => json!({"items":[{"work_id":"L-a"}],"next_after":"L-a"}),
                        Some("L-a") => page.lock().unwrap().clone(),
                        other => panic!("unexpected cursor {other:?}"),
                    })
                }
            }),
        );
    let (host_url, _h) = spawn_router(host).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(tmp.path().join("sync.db"), &host_url, "http://127.0.0.1:1");
    cfg.v4_static_mirror = false;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    rt.sync_tick(&bridge, 1000.).await.unwrap();
    let cached = rt.store.load_catalogue_cache().unwrap();
    let checkpoint = rt.store.load_sync_checkpoint(Source::Host).unwrap();
    assert_eq!(cached["L-even-prime"].metadata["_sync_host_work"], true);

    for bad in [
        json!({}),
        json!({"items":null}),
        json!({"items":[{}]}),
        json!({"items":[{"work_id":"L-b"}]}),
        json!({"items":[]}),
        json!({"items":[{"work_id":"L-b"}],"next_after":"L-a"}),
        json!({"items":[],"next_after":"L-a"}),
        json!({"items":[],"next_after":123}),
    ] {
        *second.lock().unwrap() = bad.clone();
        assert!(
            matches!(
                rt.sync_tick(&bridge, 1300.).await,
                Err(RuntimeError::Catalogue(_))
            ),
            "accepted invalid second page {bad}"
        );
        assert_eq!(rt.store.load_catalogue_cache().unwrap(), cached);
        assert_eq!(
            rt.store.load_sync_checkpoint(Source::Host).unwrap(),
            checkpoint
        );
    }
    // An explicit empty terminal page really does withdraw the old membership.
    *second.lock().unwrap() = json!({"items":[],"next_after":null});
    rt.sync_tick(&bridge, 1300.).await.unwrap();
    let refreshed = rt.store.load_catalogue_cache().unwrap();
    assert_eq!(refreshed["L-even-prime"].metadata["_sync_host_work"], false);
}

#[tokio::test]
async fn pagination_truncation_fails_loud_across_ingest_sync_congestion_and_breaker() {
    let truncate_work = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let truncate_deliveries = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let tw = truncate_work.clone();
    let td = truncate_deliveries.clone();

    let paginated_host = Router::new()
        .route(
            "/api/v4/projects/{project}",
            get(|| async { Json(json!({"project_id": "goldbach", "benches": []})) }),
        )
        .route(
            "/api/v4/projects/{project}/work",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let tw = tw.clone();
                async move {
                    let page_idx: usize = q
                        .get("after")
                        .and_then(|s| s.strip_prefix("w-"))
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0)
                        + 1;
                    let next = if tw.load(Ordering::SeqCst) {
                        json!(format!("w-{page_idx}"))
                    } else {
                        Value::Null
                    };
                    Json(json!({
                        "items": [{
                            "work_id": format!("L-gap-{page_idx}"),
                            "status": "OPEN"
                        }],
                        "next_after": next
                    }))
                }
            }),
        )
        .route(
            "/api/v4/projects/{project}/deliveries",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let td = td.clone();
                async move {
                    let page_idx: usize = q
                        .get("after")
                        .and_then(|s| s.strip_prefix("d-"))
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0)
                        + 1;
                    let next = if td.load(Ordering::SeqCst) {
                        json!(format!("d-{page_idx}"))
                    } else {
                        Value::Null
                    };
                    Json(json!({
                        "items": [{
                            "delivery_id": format!("del-{page_idx}"),
                            "work_id": "L-gap-1",
                            "review_status": "pending"
                        }],
                        "next_after": next
                    }))
                }
            }),
        );
    let (host_url, _h) = spawn_router(paginated_host).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        tmp.path().join("pagination.sqlite3"),
        &host_url,
        "http://127.0.0.1:1",
    );
    cfg.max_list_pages = 2;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );

    assert!(matches!(
        rt.ingest_deliveries_tick(10).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_deliveries",
            max_pages: 2
        })
    ));
    assert!(matches!(
        rt.sync_tick(&bridge, 1000.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages: 2
        })
    ));
    assert!(matches!(
        rt.congestion_tick(100.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages: 2
        })
    ));
    assert!(matches!(
        rt.breaker_tick_from_host(100.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_work",
            max_pages: 2
        })
    ));

    // When list_work finishes cleanly but list_deliveries truncates, breaker still fails loud!
    truncate_work.store(false, Ordering::SeqCst);
    assert!(matches!(
        rt.breaker_tick_from_host(100.0).await,
        Err(RuntimeError::PaginationTruncated {
            endpoint: "list_deliveries",
            max_pages: 2
        })
    ));

    // When both terminate cleanly with next_after=null, all ticks succeed.
    truncate_deliveries.store(false, Ordering::SeqCst);
    assert!(rt.ingest_deliveries_tick(20).await.is_ok());
    assert!(rt.congestion_tick(110.0).await.is_ok());
    assert!(rt.breaker_tick_from_host(110.0).await.is_ok());
}
