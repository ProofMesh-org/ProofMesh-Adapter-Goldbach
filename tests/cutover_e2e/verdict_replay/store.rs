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
