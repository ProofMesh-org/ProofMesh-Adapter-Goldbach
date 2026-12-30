use super::*;

#[tokio::test]
async fn roster_auto_sync_from_host_drives_settlement_and_preserves_cache_on_error() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        roster: vec![
            json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
            json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
        ],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("roster-auto-sync.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    assert!(rt.store.load_roster().unwrap().is_empty());

    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-auto-roster".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );

    // Full sync automatically pulls `/api/v4/projects/goldbach/roster` into SQLite.
    rt.sync_tick(&bridge, 1000.0).await.unwrap();
    let cached = rt.store.load_roster().unwrap();
    assert_eq!(cached.len(), 2);
    assert_eq!(cached["alice"], (101, "alice-gh".to_string()));
    assert_eq!(cached["bob"], (102, "bob-gh".to_string()));

    // Ingest -> dispatch stages pass with equal-split ratio_vector from live roster.
    host_state
        .lock()
        .unwrap()
        .deliveries
        .push(accepted_delivery(
            "goldbach",
            "L-even-prime",
            "del-auto-1",
            1,
            EVEN_CONTENT,
        ));
    rt.ingest_deliveries_tick(2_000).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();

    // Even if Host `/roster` subsequently fails with 500, settle_tick keeps cached roster!
    host_state.lock().unwrap().fail_roster = true;
    let settle = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle["applied"], 1);
    assert_eq!(settle["errors"], 0);
    assert_eq!(settle["host_events_pushed"], 2);
    assert_eq!(settle["host_push_errors"], 0);
    assert_eq!(rt.store.load_roster().unwrap().len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn roster_approval_recovers_missing_shares_once_and_keeps_reversal_attribution() {
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-gap",
            "del-gap",
            1,
            EVEN_CONTENT,
        )],
        fail_roster: true,
        ..Default::default()
    }));
    let site = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "pending".into(),
        awards: vec![(101, 2_500_000), (102, 2_500_000)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(site.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("approve.db"), &host_url, &site_url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-gap".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(7),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.ingest_deliveries_tick(1_000).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    let read = |runtime: &AdapterRuntime| {
        runtime
            .store
            .load_staged_pass("D1", "R-gap")
            .unwrap()
            .unwrap()
    };
    let captured = read(&rt);
    assert!(captured.needs_roster_approval());
    assert!(!captured.reportable());
    assert_eq!(
        rt.settle_tick(&[], 3.0).await.unwrap()["pending_roster_approvals"],
        1
    );
    drop(rt);

    // A new member joins before the first successful roster refresh.
    {
        let mut state = host.lock().unwrap();
        state.fail_roster = false;
        state.roster = vec![
            json!({"member_id":"alice","github_id":101,"login":"a"}),
            json!({"member_id":"bob","github_id":102,"login":"b"}),
            json!({"member_id":"new","github_id":103,"login":"c"}),
        ];
    }
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let batch = [("D1", "R-gap")];
    for recheck in [&[][..], &batch[..]] {
        let summary = rt.settle_tick(recheck, 4.0).await.unwrap();
        assert_eq!(summary["pending_roster_approvals"], 1);
        assert_eq!(summary["missing_roster_skips"], 1);
    }
    let status = AdapterRuntime::status_readonly(&cfg).unwrap();
    assert_eq!(status["pending_roster_approvals"], 1);
    assert_eq!(
        status["pending_roster_batches"],
        json!([{"desk":"D1","receipt_key":"R-gap","captured_at":captured.captured_at}])
    );
    let approved = [("alice".to_owned(), 101), ("bob".to_owned(), 102)];
    // Cached data cannot authorize a freeze during another outage.
    host.lock().unwrap().fail_roster = true;
    assert!(matches!(
        rt.approve_roster("D1", "R-gap", &approved, 5.0).await,
        Err(RuntimeError::Transport(_))
    ));
    host.lock().unwrap().fail_roster = false;
    for wrong in [
        vec![],
        vec![("bob".into(), 101)],
        vec![("alice".into(), 101), ("alice".into(), 101)],
        vec![("alice".into(), 101), ("missing".into(), 104)],
    ] {
        assert!(rt.approve_roster("D1", "R-gap", &wrong, 5.0).await.is_err());
    }
    // A failed local commit must leave neither a partial split nor a request.
    let db = rusqlite::Connection::open(&cfg.db_path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_approval BEFORE UPDATE ON staged_passes
        BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;",
    )
    .unwrap();
    assert!(matches!(
        rt.approve_roster("D1", "R-gap", &approved, 6.0).await,
        Err(RuntimeError::Store(StoreError::Sqlite(_)))
    ));
    db.execute_batch("DROP TRIGGER reject_approval").unwrap();
    drop(db);
    assert_eq!(read(&rt), captured);

    // Exercise the operator command with only local mock endpoints and a fresh process.
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    cmd.env_clear()
        .env("PROOFMESH_BASE_URL", host_url)
        .env("PROOFMESH_TOKEN", HOST_TOKEN)
        .env("GOLDBACH_SITE", site_url)
        .env("PROOFMESH_ADAPTER_DB_PATH", &cfg.db_path)
        .env("PROOFMESH_GOLDBACH_DESK", "D1")
        .env("PROOFMESH_WRITER_ID", &cfg.writer_id)
        .args(["approve-roster", "D1:R-gap", "alice:101", "bob:102"]);
    let out = tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["state"],
        "frozen"
    );
    let frozen = read(&rt);
    assert_eq!(frozen.row_version, captured.row_version + 1);
    assert_eq!(
        frozen.ratio_vector,
        BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)])
    );
    assert_eq!(
        frozen.frozen_uid_members,
        Some(vec![(101, "alice".into()), (102, "bob".into())])
    );
    assert_eq!(frozen.report_attempts, 0);
    assert_eq!(site.lock().unwrap().distribution_calls, 0);
    assert!(rt
        .approve_roster("D1", "R-gap", &[("new".into(), 103)], 7.0)
        .await
        .is_err());
    assert_eq!(read(&rt), frozen);
    drop(rt);

    // Restart before the first send. UID 101 now maps to someone else on Host.
    host.lock().unwrap().roster = vec![json!({"member_id":"new","github_id":101,"login":"c"})];
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    assert_eq!(rt.status_summary().unwrap()["pending_roster_approvals"], 0);
    assert_eq!(rt.settle_tick(&[], 8.0).await.unwrap()["pending"], 1);
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    site.lock().unwrap().verdict_status = "posted".into();
    assert_eq!(rt.settle_tick(&[], 9.0).await.unwrap()["applied"], 1);
    assert!(read(&rt).confirmed);
    rt.settle_tick(&batch, 10.0).await.unwrap();
    assert_eq!(rt.store.list_ledger_events().unwrap().len(), 2);
    site.lock().unwrap().verdict_status = "reversed".into();
    assert_eq!(rt.settle_tick(&batch, 11.0).await.unwrap()["reversed"], 1);
    let events = rt.store.list_ledger_events().unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(host.lock().unwrap().settlement_events.len(), 4);
    assert_eq!(
        rt.store.member_balances().unwrap(),
        BTreeMap::from([("alice".into(), 0.0), ("bob".into(), 0.0)])
    );
    let body: Value = serde_json::from_str(frozen.frozen_request_body.as_deref().unwrap()).unwrap();
    assert_eq!(
        body["members"],
        json!([
            {"uid":101,"login":"a","weight":2_500_000},
            {"uid":102,"login":"b","weight":2_500_000}
        ])
    );
    assert_eq!(site.lock().unwrap().distribution_bodies, vec![body; 4]);
}

#[tokio::test]
async fn roster_approval_ignores_later_balances_and_rejects_protected_rows() {
    let host = Arc::new(Mutex::new(MockHostState {
        roster: vec![
            json!({"member_id":"original","github_id":101,"login":"a"}),
            json!({"member_id":"later","github_id":102,"login":"b"}),
        ],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("pending.db"), &url, "http://127.0.0.1:1");
    let rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let pass = StagedProblemPass {
        receipt_key: "R".into(),
        task_id: "L".into(),
        desk: Some("D1".into()),
        gap: Some("L".into()),
        captured_at: 1.0,
        run_id: Some(7),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    let members = [("original".to_owned(), 101)];
    rt.store.stage_pass(&pass, 1.0).unwrap();
    let other = StagedProblemPass {
        desk: Some("D2".into()),
        ..pass.clone()
    };
    rt.store.stage_pass(&other, 1.0).unwrap();
    for key in [
        "nonempty",
        "confirmed",
        "reported",
        "attempted",
        "stuck",
        "body",
        "mapping",
        "metadata",
    ] {
        let mut pinned = StagedProblemPass {
            receipt_key: key.into(),
            ..pass.clone()
        };
        match key {
            "nonempty" => pinned.ratio_vector = BTreeMap::from([("later".into(), 1.0)]),
            "confirmed" => pinned.confirmed = true,
            "reported" => pinned.reported = true,
            "attempted" => pinned.report_attempts = 1,
            "stuck" => pinned.report_stuck = true,
            "body" => pinned.frozen_request_body = Some(r#"{"members":[{"uid":102}]}"#.into()),
            "mapping" => pinned.frozen_uid_members = Some(vec![(102, "later".into())]),
            "metadata" => pinned.total_points = None,
            _ => unreachable!(),
        }
        rt.store.stage_pass(&pinned, 2.0).unwrap();
        assert!(rt.approve_roster("D1", key, &members, 3.0).await.is_err());
        assert_eq!(
            rt.store.load_staged_pass("D1", key).unwrap(),
            Some(pinned),
            "{key}"
        );
    }
    apply_report_result(
        &rt.store,
        "D1",
        "nonempty",
        &ReportOutcome::Posted {
            awards: vec![(102, 3)],
        },
        &BTreeMap::from([("later".into(), (102, "b".into()))]),
        4.0,
    )
    .unwrap();
    assert_eq!(rt.store.member_balances().unwrap()["later"], 3.0);
    host.lock()
        .unwrap()
        .roster
        .push(json!({"member_id":"alias","github_id":101,"login":"a"}));
    assert!(rt.approve_roster("D1", "R", &members, 5.0).await.is_err());
    host.lock().unwrap().roster.pop();
    rt.approve_roster("D1", "R", &members, 6.0).await.unwrap();
    assert_eq!(
        rt.store
            .load_staged_pass("D1", "R")
            .unwrap()
            .unwrap()
            .ratio_vector,
        BTreeMap::from([("original".into(), 1.0)])
    );
    assert_eq!(
        rt.store.load_staged_pass("D2", "R").unwrap(),
        Some(other.clone())
    );

    let _successor = AdapterRuntime::open(RuntimeConfig {
        writer_epoch: 2,
        ..cfg
    })
    .unwrap();
    assert!(matches!(
        rt.approve_roster("D2", "R", &members, 7.0).await,
        Err(RuntimeError::Adapter(
            pm_goldbach_adapter::adapter::AdapterError::Fenced
        ))
    ));
    assert_eq!(rt.store.load_staged_pass("D2", "R").unwrap(), Some(other));
}

#[tokio::test]
async fn pending_query_reconcile_bootstraps_empty_roster_before_freezing_pass() {
    reconcile_roster(false).await;
}

#[tokio::test]
async fn pending_query_refreshes_cached_alice_before_freezing_alice_and_bob() {
    reconcile_roster(true).await;
}

async fn reconcile_roster(cached: bool) {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-reconcile-roster",
            "del-rec-1",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 5), (102, 5)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("reconcile-empty-roster.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    assert!(rt.store.load_roster().unwrap().is_empty());

    // Initial submit leaves submission in UncertainAwaitingQuery while roster is still empty.
    rt.ingest_deliveries_tick(1_000).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    let first = rt
        .reconcile_and_dispatch_tick(&bridge, 2_000)
        .await
        .unwrap();
    assert_eq!(first["uncertain"], 1);
    assert!(rt.store.load_roster().unwrap().is_empty());

    if cached {
        rt.store
            .save_roster(&BTreeMap::from([(
                "alice".into(),
                (101, "alice-gh".into()),
            )]))
            .unwrap();
    }
    // Now Host exposes the project roster and gateway query confirms the receipt.
    // Standalone reconcile_and_dispatch_tick (without prior sync_tick/settle_tick)
    // MUST sync roster before persist_reconciled_with_staged_pass freezes ratio_vector.
    host_state.lock().unwrap().roster = vec![
        json!({"member_id": "alice", "github_id": 101, "login": "alice-gh"}),
        json!({"member_id": "bob", "github_id": 102, "login": "bob-gh"}),
    ];
    *bridge.query_mode.lock().unwrap() = QueryStatusOutcome::Found {
        receipt_id: "R-reconcile-roster".into(),
        source_sha256: content_digest(EVEN_CONTENT),
        run_id: Some(7),
        version: Some(1),
        total_points: Some(10.0),
    };

    let recovered = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(recovered["reconciled"], 1);
    assert_eq!(rt.store.load_roster().unwrap().len(), 2);

    let pass = rt
        .store
        .load_staged_pass("D1", "R-reconcile-roster")
        .unwrap()
        .unwrap();
    assert_eq!(pass.ratio_vector.len(), 2);
    assert!((pass.ratio_vector["alice"] - 0.5).abs() < 1e-9);
    assert!((pass.ratio_vector["bob"] - 0.5).abs() < 1e-9);

    let settle = rt.settle_tick(&[], 1100.0).await.unwrap();
    assert_eq!(settle["applied"], 1);
    let frozen = rt
        .store
        .load_staged_pass("D1", "R-reconcile-roster")
        .unwrap()
        .unwrap();
    let body: Value = serde_json::from_str(frozen.frozen_request_body.as_deref().unwrap()).unwrap();
    assert_eq!(
        body["members"],
        json!([
            {"uid":101,"login":"alice-gh","weight":5_000_000},
            {"uid":102,"login":"bob-gh","weight":5_000_000}
        ])
    );
    assert_eq!(settle["missing_roster_skips"], 0);
    assert_eq!(settle["host_events_pushed"], 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn authoritative_empty_roster_does_not_award_cached_members() {
    let host = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-empty",
            "del-empty",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _stop) = spawn_router(mock_host_router(host)).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(test_config(
        tmp.path().join("empty.db"),
        &url,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    rt.store
        .save_roster(&BTreeMap::from([(
            "alice".into(),
            (101, "alice-gh".into()),
        )]))
        .unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "empty".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(10.),
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    assert!(rt
        .store
        .load_staged_pass("D1", "empty")
        .unwrap()
        .unwrap()
        .needs_roster_approval());
}
