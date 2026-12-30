#[test]
fn sqlite_busy_timeout_waits_for_short_concurrent_lock() {
    let (mut a, w, _k) = sent();
    let path = temp_state("busy-timeout");
    a.persist(&w, &path).unwrap();

    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let locker_path = path.clone();
    let holder = std::thread::spawn(move || {
        let db = rusqlite::Connection::open(&locker_path).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        locked_tx.send(()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(80));
        db.execute_batch("COMMIT").unwrap();
    });
    locked_rx.recv().unwrap();

    // Concurrent load and ingest-time ledger check wait cleanly instead of failing SQLITE_BUSY.
    let mut loaded = Adapter::load(&path).unwrap();
    let mut second = accepted("e2", "demo", "d2", 2, &digest('b'));
    second.position = 2;
    let receipt = loaded.ingest(&w, second, 20).unwrap();
    assert!(!receipt.deduplicated);
    loaded.persist(&w, &path).unwrap();

    holder.join().unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn persist_fences_higher_disk_epoch_and_load_validates_invariants() {
    let (mut a, w1, k) = sent();
    let path = temp_state("epoch-fence");
    a.persist(&w1, &path).unwrap();

    // Replace the checkpoint row with the same revision=1 but a higher writer epoch.
    let mut higher = Adapter::load(&path).unwrap();
    let w5 = Writer::new("successor", 5).unwrap();
    higher.takeover(&w1, w5, 20).unwrap();
    let payload = serde_json::to_vec(&higher).unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("UPDATE checkpoint SET data=?1 WHERE id=1", [&payload])
        .unwrap();
    assert_eq!(a.persist(&w1, &path), Err(AdapterError::Fenced));

    // Corrupt checkpoint revision (< 1) must be rejected by load().
    db.execute("UPDATE checkpoint SET revision=0 WHERE id=1", [])
        .unwrap();
    assert!(matches!(
        Adapter::load(&path),
        Err(AdapterError::Persistence(_))
    ));
    db.execute("UPDATE checkpoint SET revision=1 WHERE id=1", [])
        .unwrap();

    // Corrupt submission timestamps (created_at_ms > updated_at_ms) must be rejected by load().
    let mut bad_ts = higher.clone();
    bad_ts.submissions.get_mut(&k).unwrap().created_at_ms = 999;
    let bad_payload = serde_json::to_vec(&bad_ts).unwrap();
    db.execute("UPDATE checkpoint SET data=?1 WHERE id=1", [&bad_payload])
        .unwrap();
    assert!(matches!(
        Adapter::load(&path),
        Err(AdapterError::Persistence(_))
    ));

    // Corrupt project grant (authorization_version == 0) must be rejected by load().
    let mut bad_grant = higher.clone();
    bad_grant
        .projects
        .get_mut("demo")
        .unwrap()
        .authorization_version = 0;
    let bad_grant_payload = serde_json::to_vec(&bad_grant).unwrap();
    db.execute(
        "UPDATE checkpoint SET data=?1 WHERE id=1",
        [&bad_grant_payload],
    )
    .unwrap();
    assert!(matches!(
        Adapter::load(&path),
        Err(AdapterError::Persistence(_))
    ));
    drop(db);
    std::fs::remove_file(path).unwrap();
}
