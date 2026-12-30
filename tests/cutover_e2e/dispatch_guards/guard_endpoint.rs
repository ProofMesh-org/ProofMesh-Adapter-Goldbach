#[tokio::test]
async fn mock_guard_endpoint_validates_binding_format_and_tombstones() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-guard-contract",
            "del-guard-contract",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _host_stop) = spawn_router(mock_host_router(state.clone())).await;
    let client =
        ProofMeshHostClient::new(Url::parse(&url).unwrap(), Some(HOST_TOKEN.into())).unwrap();
    let base = DispatchGuardRequest {
        guard_id: "not-a-uuid".into(),
        delivery_id: "del-guard-contract".into(),
        work_version: 1,
        lease_epoch: 1,
        manifest_version: "0.1.0".into(),
        bench_id: "lean4".into(),
        kind: "theorem".into(),
        content_sha256: content_digest(EVEN_CONTENT),
        evidence_level: Some("l2_merged".into()),
    };

    let err = client
        .acquire_dispatch_guard("goldbach", "L-guard-contract", &base)
        .await
        .unwrap_err();
    assert!(
        matches!(err, TransportError::HttpStatus { status: 400, .. }),
        "{err:?}"
    );
    {
        let host = state.lock().unwrap();
        assert_eq!(host.guard_acquire_attempts, 1);
        assert_eq!(host.invalid_guard_requests, 1);
        assert_eq!(host.guard_acquires, 0);
        assert!(host.active_guards.is_empty());
    }

    let guard_id = uuid::Uuid::new_v4().to_string();
    let request = DispatchGuardRequest {
        guard_id: guard_id.clone(),
        ..base
    };
    client
        .acquire_dispatch_guard("goldbach", "L-guard-contract", &request)
        .await
        .unwrap();
    // Releasing the same guard under another work is refused.
    let wrong = client
        .release_dispatch_guard("goldbach", "L-other-work", &guard_id)
        .await
        .unwrap_err();
    assert!(
        matches!(wrong, TransportError::HttpStatus { status: 409, .. }),
        "{wrong:?}"
    );
    {
        let host = state.lock().unwrap();
        assert_eq!(host.active_guards.len(), 1);
        assert_eq!(host.invalid_guard_releases, 1);
        assert_eq!(host.guard_releases, 0);
    }
    client
        .release_dispatch_guard("goldbach", "L-guard-contract", &guard_id)
        .await
        .unwrap();
    // Repeated release is idempotent through the tombstone.
    client
        .release_dispatch_guard("goldbach", "L-guard-contract", &guard_id)
        .await
        .unwrap();
    let host = state.lock().unwrap();
    assert!(host.active_guards.is_empty());
    assert_eq!(host.guard_releases, 2);
    assert_eq!(host.guard_release_replays, 1);
    assert_eq!(host.guard_release_unknown, 0);
}
