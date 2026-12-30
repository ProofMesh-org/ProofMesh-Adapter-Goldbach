use super::*;

#[test]
fn replayed_posted_and_reversed_verdicts_do_not_double_settle_store() {
    let tmp = tempfile::tempdir().unwrap();
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(
        tmp.path().join("verdict-replay-store.sqlite3"),
    )
    .unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let pass = StagedProblemPass {
        receipt_key: "R-replay".into(),
        task_id: "L-replay".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 1.0,
        gap: Some("L-replay".into()),
        run_id: Some(7),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.0).unwrap();

    let posted = ReportOutcome::Posted {
        awards: vec![(101, 3), (102, 2)],
    };
    assert_eq!(
        apply_report_result(&store, "D1", "R-replay", &posted, &roster, 2.0).unwrap(),
        ApplyOutcome::Applied
    );
    let events = store.list_ledger_events().unwrap();
    assert_eq!(events.len(), 2);
    let settle_keys: BTreeSet<String> = events
        .iter()
        .map(|event| event.idempotency_key.clone())
        .collect();
    assert_eq!(
        settle_keys,
        BTreeSet::from([
            "D1:R-replay:settle:alice".to_string(),
            "D1:R-replay:settle:bob".to_string(),
        ])
    );
    let original_ids: Vec<String> = events.iter().map(|event| event.event_id.clone()).collect();
    let balances = store.member_balances().unwrap();
    assert!((balances["alice"] - 3.0).abs() < 1e-9);
    assert!((balances["bob"] - 2.0).abs() < 1e-9);

    // Replaying the exact same Posted verdict (same awards) must be a no-op.
    assert_eq!(
        apply_report_result(&store, "D1", "R-replay", &posted, &roster, 3.0).unwrap(),
        ApplyOutcome::Applied
    );
    let after_posted_replay = store.list_ledger_events().unwrap();
    assert_eq!(after_posted_replay.len(), 2);
    assert_eq!(
        after_posted_replay
            .iter()
            .map(|event| event.event_id.clone())
            .collect::<Vec<_>>(),
        original_ids
    );
    assert_eq!(store.member_balances().unwrap(), balances);

    // First Reversed books exactly one reversal per original award.
    assert_eq!(
        apply_report_result(
            &store,
            "D1",
            "R-replay",
            &ReportOutcome::Reversed,
            &roster,
            4.0
        )
        .unwrap(),
        ApplyOutcome::Applied
    );
    let reversed_events = store.list_ledger_events().unwrap();
    assert_eq!(reversed_events.len(), 4);
    let reversals: Vec<_> = reversed_events
        .iter()
        .filter(|event| event.source == "reversal")
        .collect();
    assert_eq!(reversals.len(), 2);
    let reversal_of: BTreeSet<String> = reversals
        .iter()
        .filter_map(|event| event.reversal_of.clone())
        .collect();
    assert_eq!(reversal_of, original_ids.iter().cloned().collect());
    let reversal_ids: Vec<String> = reversals
        .iter()
        .map(|event| event.event_id.clone())
        .collect();
    let zero_balances = store.member_balances().unwrap();
    assert!(zero_balances["alice"].abs() < 1e-9);
    assert!(zero_balances["bob"].abs() < 1e-9);

    // Replaying the exact same Reversed verdict must not add another reversal
    // generation or change the ledger.
    assert_eq!(
        apply_report_result(
            &store,
            "D1",
            "R-replay",
            &ReportOutcome::Reversed,
            &roster,
            5.0
        )
        .unwrap(),
        ApplyOutcome::Applied
    );
    let after_reversed_replay = store.list_ledger_events().unwrap();
    assert_eq!(after_reversed_replay.len(), 4);
    assert_eq!(
        after_reversed_replay
            .iter()
            .filter(|event| event.source == "reversal")
            .map(|event| event.event_id.clone())
            .collect::<Vec<_>>(),
        reversal_ids
    );
    assert!(after_reversed_replay
        .iter()
        .all(|event| !event.idempotency_key.contains(":g2")));
    assert_eq!(store.member_balances().unwrap(), zero_balances);
    let confirmed = store.load_staged_pass("D1", "R-replay").unwrap().unwrap();
    assert_eq!(confirmed.confirmed_verdict.as_deref(), Some("reversed"));
}

#[tokio::test]
async fn replayed_posted_and_reversed_verdicts_do_not_double_settle_after_restart() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 3), (102, 2)],
        ..Default::default()
    }));
    let (host_url, _host_stop) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _site_stop) = spawn_router(mock_goldbach_router(gb_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("verdict-replay.db"), &host_url, &site_url);
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let mut runtime = AdapterRuntime::open(config.clone()).unwrap();
    runtime.store.save_roster(&roster).unwrap();
    runtime
        .store
        .stage_pass(
            &StagedProblemPass {
                receipt_key: "R-replay".into(),
                task_id: "L-replay".into(),
                desk: Some("D1".into()),
                ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
                captured_at: 1.0,
                gap: Some("L-replay".into()),
                run_id: Some(7),
                version: Some(1),
                total_points: Some(5.0),
                ..Default::default()
            },
            1.0,
        )
        .unwrap();
    let posted = ReportOutcome::Posted {
        awards: vec![(101, 3), (102, 2)],
    };

    let first = runtime.settle_tick(&[], 2.0).await.unwrap();
    assert_eq!(first["applied"], 1);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    let events = runtime.store.list_ledger_events().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);
    let balances = runtime.store.member_balances().unwrap();
    let expected_keys: BTreeSet<String> = BTreeSet::from([
        "D1:R-replay:settle:alice".to_string(),
        "D1:R-replay:settle:bob".to_string(),
    ]);
    assert_eq!(
        events
            .iter()
            .map(|event| event.idempotency_key.clone())
            .collect::<BTreeSet<_>>(),
        expected_keys
    );

    // Replay the exact same formal Posted verdict through the apply path.
    assert_eq!(
        apply_report_result(&runtime.store, "D1", "R-replay", &posted, &roster, 2.5).unwrap(),
        ApplyOutcome::Applied
    );
    assert_eq!(runtime.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(runtime.store.member_balances().unwrap(), balances);
    drop(runtime);

    // Restart: a normal settle tick skips the finalized pass: no POST, no ledger
    // write, no additional Host settlement push.
    let mut recovered = AdapterRuntime::open(config.clone()).unwrap();
    let second = recovered.settle_tick(&[], 3.0).await.unwrap();
    assert_eq!(second["applied"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 1);
    assert_eq!(recovered.store.list_ledger_events().unwrap().len(), 2);
    assert_eq!(recovered.store.member_balances().unwrap(), balances);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 2);

    // An explicit operator recheck reversal books one reversal per original award.
    gb_state.lock().unwrap().verdict_status = "reversed".into();
    let third = recovered
        .settle_tick(&[("D1", "R-replay")], 4.0)
        .await
        .unwrap();
    assert_eq!(third["reversed"], 1);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 2);
    let reversed_events = recovered.store.list_ledger_events().unwrap();
    assert_eq!(reversed_events.len(), 4);
    let original_ids: BTreeSet<String> = reversed_events
        .iter()
        .filter(|event| event.source == "problem_pass")
        .map(|event| event.event_id.clone())
        .collect();
    assert_eq!(original_ids.len(), 2);
    let reversal_ids: BTreeSet<String> = reversed_events
        .iter()
        .filter(|event| event.source == "reversal")
        .map(|event| event.event_id.clone())
        .collect();
    assert_eq!(reversal_ids.len(), 2);
    assert_eq!(
        reversed_events
            .iter()
            .filter_map(|event| event.reversal_of.clone())
            .collect::<BTreeSet<_>>(),
        original_ids
    );
    let zero_balances = recovered.store.member_balances().unwrap();
    assert!(zero_balances["alice"].abs() < 1e-9);
    assert!(zero_balances["bob"].abs() < 1e-9);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 4);

    // Replay the exact same Reversed verdict: no new rows or generation, and no
    // new distributions POST.
    let calls_before_replay = gb_state.lock().unwrap().distribution_calls;
    for now in [4.5, 4.6] {
        assert_eq!(
            apply_report_result(
                &recovered.store,
                "D1",
                "R-replay",
                &ReportOutcome::Reversed,
                &roster,
                now
            )
            .unwrap(),
            ApplyOutcome::Applied
        );
        let replay_events = recovered.store.list_ledger_events().unwrap();
        assert_eq!(replay_events.len(), 4);
        assert_eq!(
            replay_events
                .iter()
                .filter(|event| event.source == "reversal")
                .map(|event| event.event_id.clone())
                .collect::<BTreeSet<_>>(),
            reversal_ids
        );
        assert!(replay_events
            .iter()
            .all(|event| !event.idempotency_key.contains(":g2")));
        assert_eq!(recovered.store.member_balances().unwrap(), zero_balances);
    }
    assert_eq!(
        gb_state.lock().unwrap().distribution_calls,
        calls_before_replay
    );
    let confirmed = recovered
        .store
        .load_staged_pass("D1", "R-replay")
        .unwrap()
        .unwrap();
    assert_eq!(confirmed.confirmed_verdict.as_deref(), Some("reversed"));
    {
        let gb = gb_state.lock().unwrap();
        assert_eq!(gb.distribution_bodies.len(), 2);
        // The explicit reversal recheck reuses the exact frozen body.
        assert_eq!(gb.distribution_bodies[0], gb.distribution_bodies[1]);
        assert!(
            gb.distribution_validation_errors.is_empty(),
            "{:?}",
            gb.distribution_validation_errors
        );
    }
    drop(recovered);

    // A further restart and normal settle tick still does not POST or re-settle.
    let mut after_restart = AdapterRuntime::open(config).unwrap();
    let fourth = after_restart.settle_tick(&[], 5.0).await.unwrap();
    assert_eq!(fourth["applied"], 0);
    assert_eq!(fourth["reversed"], 0);
    assert_eq!(gb_state.lock().unwrap().distribution_calls, 2);
    assert_eq!(after_restart.store.list_ledger_events().unwrap().len(), 4);
    assert_eq!(
        after_restart.store.member_balances().unwrap(),
        zero_balances
    );
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 4);
}
