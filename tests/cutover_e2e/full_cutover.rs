use super::*;

#[tokio::test]
async fn full_cutover_sync_dispatch_posted_reversed_corrected_and_host_push() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    // Count even a best-effort legacy request whose 404 the client might ignore.
    let unexpected = Arc::new(AtomicUsize::new(0));
    let host = mock_host_router(host_state.clone()).fallback({
        let calls = unexpected.clone();
        move || async move {
            calls.fetch_add(1, Ordering::SeqCst);
            (
                StatusCode::NOT_FOUND,
                Json(json!({"error": "route_retired"})),
            )
        }
    });
    let (host_url, _host_stop) = spawn_router(host).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("adapter.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();

    // Seed cluster roster (alice=101, bob=102).
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-1".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    // 1. Two-tier sync: Full at 1000 imports `L-even-prime` via `POST /api/v4/projects/goldbach/work`,
    //    Priority runs at 1005 (does not duplicate work), then Idle at 1010!
    let sync1 = rt.sync_tick(&bridge, 1000.0).await.unwrap();
    assert_eq!(sync1["tier"], "full");
    assert_eq!(sync1["imported"], 1);
    assert_eq!(host_state.lock().unwrap().works.len(), 1);
    assert_eq!(
        host_state.lock().unwrap().works[0]["work_id"],
        "L-even-prime"
    );

    let sync2 = rt.sync_tick(&bridge, 1005.0).await.unwrap();
    assert_eq!(sync2["tier"], "priority");
    assert_eq!(host_state.lock().unwrap().works.len(), 1);

    let sync3 = rt.sync_tick(&bridge, 1010.0).await.unwrap();
    assert_eq!(sync3["state"], "idle");

    // 2. Host records an accepted `l2_merged` delivery using real `pm-data` schema (`review_status`).
    host_state.lock().unwrap().deliveries.push(json!({
        "project_id": "goldbach",
        "delivery_id": "del-1",
        "work_id": "L-even-prime",
        "version": 1,
        "bench_id": "lean4",
        "manifest_version": "0.1.0",
        "kind": "theorem",
        "author_id": "alice",
        "review_status": "accepted",
        "evidence_level": "l2_merged",
        "content_sha256": content_digest(EVEN_CONTENT),
        "is_current": true,
        "verification_status": "unverified",
        "content": EVEN_CONTENT
    }));
    let ingest = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingest["ingested"], 1);
    assert_eq!(ingest["rechecked"], 1);

    // Re-polling the exact same delivery list on a later tick must deduplicate cleanly
    // without EventIdConflict (stable event position stored in SQLite).
    let ingest_replay = rt.ingest_deliveries_tick(2_500).await.unwrap();
    assert_eq!(ingest_replay["ingested"], 0);
    assert_eq!(ingest_replay["rechecked"], 0);

    // A missing v4 detail must never trigger a fallback to the retired Host API.
    let deliveries = std::mem::take(&mut host_state.lock().unwrap().deliveries);
    let missing = rt
        .reconcile_and_dispatch_tick(&bridge, 2_750)
        .await
        .unwrap();
    assert_eq!(missing["deferred"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(host_state.lock().unwrap().guard_acquire_attempts, 0);
    assert_eq!(unexpected.load(Ordering::SeqCst), 0);
    host_state.lock().unwrap().deliveries = deliveries;

    // 3. A failed live read falls back to the seeded roster for capture.
    host_state.lock().unwrap().fail_roster = true;
    let dispatch = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    host_state.lock().unwrap().fail_roster = false;
    assert_eq!(dispatch["sent"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    {
        let host = host_state.lock().unwrap();
        assert_eq!(host.guard_acquires, 1);
        assert_eq!(host.guard_releases, 1);
        assert!(host.active_guards.is_empty());
    }
    assert!(rt.store.load_staged_pass("D1", "R-1").unwrap().is_some());

    // Restart between receipt and settlement. The persisted receipt must
    // survive without another submit or an old Host lookup.
    let config = rt.config.clone();
    drop(rt);
    let mut rt = AdapterRuntime::open(config).unwrap();
    let replay = rt
        .reconcile_and_dispatch_tick(&bridge, 4_000)
        .await
        .unwrap();
    assert_eq!(replay["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);

    // 4. First settlement (`posted`): exact `{desk}:{submission_id}:settle:{member}` keys!
    let settle1 = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle1["applied"], 1);
    assert_eq!(settle1["host_events_pushed"], 2);
    let events1 = rt.store.list_ledger_events().unwrap();
    assert_eq!(events1.len(), 2);
    assert!(events1
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:alice" && (e.points - 3.0).abs() < 1e-9));
    assert!(events1
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:bob" && (e.points - 2.0).abs() < 1e-9));
    assert!(events1.iter().all(|e| e.host_pushed_at.is_some()));

    // Finalized batch is NOT re-polled on normal settle ticks.
    let calls_before = gb_state.lock().unwrap().distribution_calls;
    let settle_noop = rt.settle_tick(&[], 1110.0).await.unwrap();
    assert_eq!(settle_noop["applied"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, calls_before);

    // 5. Unbind `alice` from live roster, then Goldbach site reverses `R-1`.
    // Frozen UID attribution must preserve `alice`!
    rt.store
        .save_roster(&BTreeMap::from([("bob".into(), (102, "bob-gh".into()))]))
        .unwrap();
    gb_state.lock().unwrap().verdict_status = "reversed".into();

    let settle_rev = rt.settle_tick(&[("D1", "R-1")], 1200.0).await.unwrap();
    assert_eq!(settle_rev["reversed"], 1);
    assert_eq!(settle_rev["host_events_pushed"], 2);

    let events2 = rt.store.list_ledger_events().unwrap();
    assert_eq!(events2.len(), 4);
    let reversals: Vec<_> = events2.iter().filter(|e| e.source == "reversal").collect();
    assert_eq!(reversals.len(), 2);
    for rev in &reversals {
        let orig_id = rev.reversal_of.as_ref().unwrap();
        assert_eq!(rev.idempotency_key, format!("reversal:{orig_id}"));
    }
    let balances_after_rev = rt.store.member_balances().unwrap();
    assert!(balances_after_rev["alice"].abs() < 1e-9);
    assert!(balances_after_rev["bob"].abs() < 1e-9);

    // 6. Corrected `posted` after `reversed` allocates `:g2` (even with `alice` unbound!).
    {
        let mut g = gb_state.lock().unwrap();
        g.verdict_status = "posted".into();
        g.awards = vec![(101, 4), (102, 1)];
    }
    let settle_g2 = rt.settle_tick(&[("D1", "R-1")], 1300.0).await.unwrap();
    assert_eq!(settle_g2["applied"], 1);
    assert_eq!(settle_g2["host_events_pushed"], 2);
    let events3 = rt.store.list_ledger_events().unwrap();
    assert!(events3
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:alice:g2" && (e.points - 4.0).abs() < 1e-9));
    assert!(events3
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:bob:g2" && (e.points - 1.0).abs() < 1e-9));

    // Second reversal + second correction allocates `:g3` (no collision with `:g2`!).
    gb_state.lock().unwrap().verdict_status = "reversed".into();
    assert_eq!(
        rt.settle_tick(&[("D1", "R-1")], 1400.0).await.unwrap()["reversed"],
        1
    );
    {
        let mut g = gb_state.lock().unwrap();
        g.verdict_status = "posted".into();
        g.awards = vec![(101, 5), (102, 0)];
    }
    assert_eq!(
        rt.settle_tick(&[("D1", "R-1")], 1500.0).await.unwrap()["applied"],
        1
    );
    let events4 = rt.store.list_ledger_events().unwrap();
    assert!(events4
        .iter()
        .any(|e| e.idempotency_key == "D1:R-1:settle:alice:g3" && (e.points - 5.0).abs() < 1e-9));
    let final_balances = rt.store.member_balances().unwrap();
    assert!((final_balances["alice"] - 5.0).abs() < 1e-9);
    assert!(final_balances["bob"].abs() < 1e-9);

    // 7. Desk isolation: `(D2, R-1)` is completely isolated from `(D1, R-1)`.
    let d2_roster: Roster = BTreeMap::from([("carol".into(), (101, "carol-gh".into()))]);
    let d2_pass = StagedProblemPass {
        receipt_key: "R-1".into(),
        task_id: "L-even-prime".into(),
        desk: Some("D2".into()),
        ratio_vector: BTreeMap::from([("carol".into(), 1.0)]),
        captured_at: 1500.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "carol".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&d2_pass, 1500.0).unwrap();
    apply_report_result(
        &rt.store,
        "D2",
        "R-1",
        &ReportOutcome::Posted {
            awards: vec![(101, 9)],
        },
        &d2_roster,
        1510.0,
    )
    .unwrap();
    let d2_events = rt.store.list_ledger_events().unwrap();
    assert!(d2_events
        .iter()
        .any(|e| e.idempotency_key == "D2:R-1:settle:carol" && (e.points - 9.0).abs() < 1e-9));

    // Security assertions: no token leaked to Goldbach site, all HMACs valid, all Host auth valid.
    assert!(!gb_state.lock().unwrap().saw_host_token_leak);
    assert!(!gb_state.lock().unwrap().saw_invalid_hmac);
    assert!(!host_state.lock().unwrap().saw_bad_auth);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 10);
    assert_eq!(unexpected.load(Ordering::SeqCst), 0);
}
