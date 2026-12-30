#[test]
fn early_return_must_keep_clock_monotonic() {
    let (mut a, w, k) = sent();
    a.ingest(&w, retract(), 14).unwrap();
    let outcome = a
        .record_fact(
            &w,
            GatewayFact::StatusNotFound {
                attempt: 1,
                key: k.clone(),
            },
            50,
        )
        .unwrap();
    assert!(matches!(outcome, Effect::Withdrawn { .. }));
    assert_eq!(a.submissions[&k].updated_at_ms, 50);
    assert!(
        a.record_fact(&w, GatewayFact::GatewayOnline, 25).is_err(),
        "state accepted time 25 after 50"
    );
}
#[test]
fn checkpoint_after_ignored_events() {
    // Stress the persisted receipt/cursor path with enough events to exercise
    // the index without paying a 50k SQLite round-trip in every CI run.
    const IGNORED_EVENTS: u64 = 1_000;
    let (mut a, w) = setup();
    for i in 1..=IGNORED_EVENTS {
        let mut env = accepted(&format!("e{i}"), "demo", "d", 1, &digest('a'));
        env.position = i;
        env.event.root = false;
        let result = a.ingest(&w, env, i + 10).unwrap();
        assert!(matches!(result.disposition, Disposition::Ignored { .. }));
    }
    let path = temp_state("ignored");
    a.persist(&w, &path).unwrap();
    let mut restored = Adapter::load(&path).unwrap();
    assert_eq!(restored.contiguous_position, IGNORED_EVENTS);
    assert!(restored.submissions.is_empty());
    let mut first = accepted("e1", "demo", "d", 1, &digest('a'));
    first.event.root = false;
    let after_checkpoint = IGNORED_EVENTS + 11;
    assert!(
        restored
            .ingest(&w, first.clone(), after_checkpoint)
            .unwrap()
            .deduplicated
    );
    first.event.root = true;
    assert!(matches!(
        restored.ingest(&w, first, after_checkpoint + 1),
        Err(AdapterError::EventIdConflict(_))
    ));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn checkpoint_rolls_back_index_and_can_be_retried() {
    let (mut a, w) = setup();
    let path = temp_state("rollback");
    a.persist(&w, &path).unwrap();
    let envelope = accepted("evt", "demo", "d", 1, &digest('a'));
    a.ingest(&w, envelope.clone(), 11).unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_save BEFORE UPDATE ON checkpoint
        BEGIN SELECT RAISE(ABORT, 'stop before commit'); END;",
    )
    .unwrap();
    assert!(matches!(
        a.persist(&w, &path),
        Err(AdapterError::Persistence(_))
    ));
    assert_eq!(Adapter::load(&path).unwrap().contiguous_position, 0);
    assert_eq!(
        db.query_row("SELECT count(*) FROM receipts", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    db.execute_batch("DROP TRIGGER fail_save").unwrap();
    drop(db);
    a.persist(&w, &path).unwrap();
    let mut restored = Adapter::load(&path).unwrap();
    assert_eq!(restored.contiguous_position, 1);
    assert!(restored.ingest(&w, envelope, 12).unwrap().deduplicated);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn legacy_snapshot_migrates_clock_and_event_index_to_a_fresh_file() {
    let (a, w, k) = sent();
    let old = temp_state("legacy");
    let new = temp_state("import");
    let mut json = serde_json::to_value(&a).unwrap();
    json["updated_at_ms"] = 10.into();
    json.as_object_mut().unwrap().remove("retractions");
    let bytes = serde_json::to_vec(&json).unwrap();
    std::fs::write(&old, &bytes).unwrap();
    let mut imported = Adapter::load(&old).unwrap();
    assert_eq!(imported.updated_at_ms, a.submissions[&k].updated_at_ms);
    imported.persist(&w, &new).unwrap();
    let restored = Adapter::load(&new).unwrap();
    assert_eq!(restored.submissions[&k].attempts, 1);
    assert_eq!(std::fs::read(&old).unwrap(), bytes);
    let db = rusqlite::Connection::open(&new).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM receipts", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    drop(db);
    std::fs::remove_file(old).unwrap();
    std::fs::remove_file(new).unwrap();
}
