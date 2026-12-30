use super::*;

#[test]
fn retry_after_preserves_dates_and_rejects_malformed_deltas() {
    for (raw, expected) in [
        ("0", 1.0),
        ("+45", 45.0),
        ("000000000000000000000000007", 7.0),
        ("3601", 3600.0),
        ("18446744073709551615", 3600.0),
        ("Thu, 01 Jan 1970 00:02:30 GMT", 120.0),
        ("", 60.0),
        ("18446744073709551616oops", 60.0),
        (" 18446744073709551616 ", 3600.0),
    ] {
        assert_eq!(parse_retry_after_secs(raw, 30.0), expected, "{raw:?}");
    }
}

#[test]
fn retry_after_cli_caps_overflowing_digits() {
    assert_eq!(parse_cli_rate_limit_hint(b"429 Retry in 45s"), Some(45.0));
    assert_eq!(
        parse_cli_rate_limit_hint(b"429 Retry-After: unknown"),
        Some(60.0)
    );
    assert_eq!(
        parse_cli_rate_limit_hint(b"429 Retry-After: 18446744073709551616"),
        Some(3600.0)
    );
}

#[tokio::test]
async fn retry_after_caps_overflowing_host_header() {
    let app = Router::new().route(
        "/api/v4/projects/demo",
        get(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "18446744073709551616")],
            )
        }),
    );
    let (url, _shutdown) = spawn_router(app).await;
    let client = ProofMeshHostClient::new(Url::parse(&url).unwrap(), None).unwrap();
    let err = client.get_project("demo").await.unwrap_err();
    assert!(
        matches!(
            err,
            TransportError::RateLimited {
                retry_after_secs: 3600.0
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn http_guards_cap_oversized_block_redirects_and_honor_429_without_burning_attempts() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        force_429: true,
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state.clone())).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("guards.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    rt.store
        .save_roster(&BTreeMap::from([("alice".into(), (101, "a".into()))]))
        .unwrap();
    let pass = StagedProblemPass {
        receipt_key: "R-guard".into(),
        task_id: "L-guard".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 1.0,
        gap: Some("L-guard".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&pass, 1.0).unwrap();

    // 429 must NOT burn report_attempts.
    let r429 = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(r429["rate_limited"], true);
    let after_429 = rt.store.load_staged_pass("D1", "R-guard").unwrap().unwrap();
    assert_eq!(after_429.report_attempts, 0);
    // Body was still frozen and persisted BEFORE the first send.
    assert!(after_429.frozen_request_body.is_some());

    // Oversized response (> 64 KiB) is rejected by streaming cap.
    {
        let mut g = gb_state.lock().unwrap();
        g.force_429 = false;
        g.force_oversized = true;
    }
    let err = rt
        .site
        .post_distribution(SIGNER_UID, REPORT_SECRET, 200, "{}")
        .await
        .unwrap_err();
    assert!(matches!(err, TransportError::ResponseTooLarge { .. }));

    // Redirect (302) is refused (not followed).
    {
        let mut g = gb_state.lock().unwrap();
        g.force_oversized = false;
        g.force_redirect = true;
    }
    let err = rt.site.fetch_task_detail("L-guard").await.unwrap_err();
    assert!(matches!(
        err,
        TransportError::HttpStatus { status: 307, .. }
    ));
}
