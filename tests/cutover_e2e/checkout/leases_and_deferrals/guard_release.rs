#[tokio::test]
async fn v4_unmounted_checkout_defers_pre_guard_and_release_error_does_not_starve_peers() {
    struct SelectiveCheckoutBridge;
    impl GatewayBridge for SelectiveCheckoutBridge {
        fn read_catalogue<'a>(
            &'a self,
            _problem: &'a str,
        ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
            Box::pin(async { Err(TransportError::Network) })
        }
        fn checkout_ready(&self, task_id: &str) -> bool {
            task_id != "L-unmounted-v4"
        }
        fn submit<'a>(&'a self, target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
            let receipt = format!("rcpt-{}", target.task_id);
            let sha = target.source_sha256.clone();
            let ver = target.merge_version;
            Box::pin(async move {
                SubmitOutcome::Accepted {
                    receipt_id: receipt,
                    source_sha256: sha,
                    run_id: Some(1),
                    version: Some(ver),
                    total_points: Some(2.0),
                }
            })
        }
        fn query_status<'a>(
            &'a self,
            _target: &'a DispatchTarget,
        ) -> BoxFuture<'a, QueryStatusOutcome> {
            Box::pin(async { QueryStatusOutcome::Unavailable })
        }
    }

    // 1. Default v4 mode defers unmounted checkout BEFORE acquiring a Host dispatch guard.
    let state1 = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-unmounted-v4",
            "del-unmounted-v4",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url1, _h1) = spawn_router(mock_host_router(state1.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt1 = AdapterRuntime::open(test_config(
        tmp.path().join("unmounted-v4.sqlite3"),
        &url1,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt1.ingest_deliveries_tick(1).await.unwrap();
    let bridge = SelectiveCheckoutBridge;
    let res1 = rt1.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert_eq!(res1["deferred"], 1);
    assert_eq!(state1.lock().unwrap().guard_acquires, 0);
    assert_eq!(
        rt1.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::Pending
    );

    // 2. Failing guard release on submission A does not starve submission B in the same tick.
    let state2 = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![
            accepted_delivery("goldbach", "L-peer-a", "del-peer-a", 1, EVEN_CONTENT),
            accepted_delivery("goldbach", "L-peer-b", "del-peer-b", 1, CRASH_CONTENT),
        ],
        fail_guard_release_work: Some("L-peer-a".into()),
        ..Default::default()
    }));
    let (url2, _h2) = spawn_router(mock_host_router(state2.clone())).await;
    let mut rt2 = AdapterRuntime::open(test_config(
        tmp.path().join("peer-release.sqlite3"),
        &url2,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt2.ingest_deliveries_tick(1).await.unwrap();
    // Tick returns Err because L-peer-a release failed, yet L-peer-b completed & released cleanly!
    let res2 = rt2.reconcile_and_dispatch_tick(&bridge, 2).await;
    assert!(res2.is_err());
    let sub_a = rt2
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-peer-a")
        .unwrap();
    let sub_b = rt2
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-peer-b")
        .unwrap();
    assert_eq!(sub_a.status, SubmissionStatus::Reconciled);
    assert!(sub_a.dispatch_guard_id.is_some());
    assert_eq!(sub_b.status, SubmissionStatus::Reconciled);
    assert!(sub_b.dispatch_guard_id.is_none());
}
