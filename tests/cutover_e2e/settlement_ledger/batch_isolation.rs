#[tokio::test]
async fn settle_tick_isolates_poisoned_batch_and_still_settles_and_pushes_healthy_batches() {
    let host_state = Arc::new(Mutex::new(MockHostState::default()));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState {
        verdict_status: "posted".into(),
        awards: vec![(101, 5)],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("poison_settle.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    rt.store.save_roster(&roster).unwrap();

    // Batch 1 (`R-bad`) expects UIDs {101, 102}, so response awarding only {101} fails with StoreError::Query.
    let bad_pass = StagedProblemPass {
        receipt_key: "R-bad".into(),
        task_id: "L-bad".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 10.0,
        gap: Some("L-bad".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&bad_pass, 10.0).unwrap();

    // Batch 2 (`R-good`) expects only UID {101} and MUST still settle and push to Host!
    let good_pass = StagedProblemPass {
        receipt_key: "R-good".into(),
        task_id: "L-good".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        captured_at: 20.0,
        gap: Some("L-good".into()),
        run_id: Some(2),
        version: Some(1),
        total_points: Some(5.0),
        ..Default::default()
    };
    rt.store.stage_pass(&good_pass, 20.0).unwrap();

    let out = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(out["errors"], 1);
    assert_eq!(out["applied"], 1);
    assert_eq!(out["host_events_pushed"], 1);

    let bad_after = rt.store.load_staged_pass("D1", "R-bad").unwrap().unwrap();
    assert_eq!(bad_after.report_attempts, 1);
    assert!(!bad_after.confirmed);
    let good_after = rt.store.load_staged_pass("D1", "R-good").unwrap().unwrap();
    assert!(good_after.confirmed);
    assert_eq!(host_state.lock().unwrap().settlement_events.len(), 1);
}
