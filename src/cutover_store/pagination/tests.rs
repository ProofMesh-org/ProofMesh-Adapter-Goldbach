use super::*;

#[test]
fn pass_pages_match_single_scan_with_ties_rechecks_and_moving_timestamps() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CutoverStore::open(tmp.path().join("passes.db")).unwrap();
    let mut db = store.connect().unwrap();
    let tx = db.transaction().unwrap();
    for i in (0..4096).rev() {
        let pass = StagedProblemPass {
            desk: Some(format!("D{}", i % 2)),
            receipt_key: format!("R{:04}", i / 2),
            task_id: format!("L-{}", i % 3),
            confirmed: i % 4 == 0,
            reported: i % 7 == 0,
            report_stuck: i % 11 == 0,
            ..Default::default()
        };
        store_row(&tx, &pass, (i % 5) as f64);
    }
    tx.commit().unwrap();
    let rechecks = [
        ("D0", "R0000"),
        ("D0", "R0000"),
        ("D1", "R0000"),
        ("D1", "R0005"),
        ("D1", "missing"),
    ];
    let all = store.list_staged_passes().unwrap();
    let expected = all.iter().filter_map(|pass| {
        let recheck = rechecks.contains(&(pass.desk.as_deref().unwrap(), &pass.receipt_key));
        (recheck || !(pass.confirmed || pass.reported || pass.report_stuck))
            .then_some((pass, recheck))
    });
    let mut queue = store.pending_passes(&rechecks, 100.).unwrap();
    for (index, (pass, recheck)) in expected.enumerate() {
        let (actual, explicit) = queue.next_pass().unwrap().unwrap();
        assert_eq!((&actual, explicit), (pass, recheck));
        assert!(queue.page.len() < PAGE_SIZE);
        if index % PAGE_SIZE == 0 {
            // Simulate a retry moving a pending row past the scan's tail.
            db.execute(
                "UPDATE staged_passes SET updated_at=99, version=version+1
                 WHERE desk=?1 AND receipt_key=?2",
                params![pass.desk, pass.receipt_key],
            )
            .unwrap();
        }
    }
    assert!(queue.next_pass().unwrap().is_none());
    let counts = store
        .stuck_pass_counts(&BTreeSet::from(["L-1".into()]))
        .unwrap();
    assert_eq!(counts.len(), 1);
    assert_eq!(
        counts["L-1"],
        all.iter()
            .filter(|p| p.report_stuck && p.task_id == "L-1")
            .count() as i64
    );
}

fn store_row(tx: &rusqlite::Transaction<'_>, pass: &StagedProblemPass, updated: f64) {
    let (desk, raw) = CutoverStore::prepare_staged_pass_row(pass).unwrap();
    tx.execute(
        "INSERT INTO staged_passes(desk,receipt_key,task_id,data_json,updated_at,version)
         VALUES(?1,?2,?3,?4,?5,17)",
        params![desk, pass.receipt_key, pass.task_id, raw, updated],
    )
    .unwrap();
}

#[test]
fn event_pages_and_sql_counts_match_append_order_with_sparse_acks() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CutoverStore::open(tmp.path().join("ledger.db")).unwrap();
    let db = store.connect().unwrap();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2048)
         INSERT INTO score_ledger_events
         SELECT 'p'||i, 'problem_pass', 'a', 's', 1, NULL, 'credit'||i, 10,
                CASE WHEN i%3=0 THEN 12 END FROM n;
         INSERT INTO score_ledger_events
         SELECT 'r'||event_id, 'reversal', 'a', 's', -1, event_id, 'reverse'||event_id, 1,
                CASE WHEN rowid%6=0 THEN 13 END
         FROM score_ledger_events WHERE source='problem_pass' ORDER BY rowid;",
    )
    .unwrap();
    let events = store.list_ledger_events().unwrap();
    let unpushed = store.unpushed_ledger_events().unwrap();
    let status = CutoverStore::open_readonly(store.path())
        .unwrap()
        .settlement_status()
        .unwrap();
    assert_eq!(status.events, events.len());
    assert_eq!(status.unpushed, unpushed.len());

    // Leave all attempted credits unacknowledged. Only reversals of
    // previously acknowledged credits can be offered to the sink.
    let acknowledged: BTreeSet<_> = events
        .iter()
        .filter(|e| e.host_pushed_at.is_some())
        .map(|e| &e.event_id)
        .collect();
    let mut queue = store.pending_events().unwrap();
    for event in unpushed {
        if event
            .reversal_of
            .as_ref()
            .is_some_and(|id| !acknowledged.contains(id))
        {
            continue;
        }
        assert_eq!(queue.next_event().unwrap(), Some(event));
        assert!(queue.page.len() < PAGE_SIZE);
    }
    assert!(queue.next_event().unwrap().is_none());
}

#[test]
fn explicit_recheck_cannot_authorize_another_desk() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CutoverStore::open(tmp.path().join("mismatch.db")).unwrap();
    let pass = StagedProblemPass {
        desk: Some("D1".into()),
        receipt_key: "shared".into(),
        confirmed: true,
        ..Default::default()
    };
    store.stage_pass(&pass, 1.).unwrap();
    store
        .connect()
        .unwrap()
        .execute("UPDATE staged_passes SET desk='D2'", [])
        .unwrap();
    let mut queue = store.pending_passes(&[("D2", "shared")], 100.).unwrap();
    assert!(matches!(queue.next_pass(), Err(StoreError::Conflict(_))));
}

#[test]
fn poll_deadline_is_atomic_with_queue_rotation_and_preserves_the_frozen_row() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CutoverStore::open(tmp.path().join("polls.db")).unwrap();
    let pass = StagedProblemPass {
        desk: Some("D1".into()),
        receipt_key: "R".into(),
        task_id: "L".into(),
        frozen_request_body: Some(r#"{ "members": [] }"#.into()),
        report_attempts: 3,
        ..Default::default()
    };
    store.stage_pass(&pass, 1.).unwrap();
    let db = store.connect().unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_poll BEFORE INSERT ON distribution_polls
        BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
    )
    .unwrap();
    assert!(store.defer_pending_report("D1", "R", 1, 10.).is_err());
    assert_eq!(store.load_staged_pass("D1", "R").unwrap().unwrap(), pass);
    db.execute_batch("DROP TRIGGER reject_poll").unwrap();

    store.defer_pending_report("D1", "R", 1, 10.).unwrap();
    assert!(matches!(
        store.defer_pending_report("D1", "R", 1, 20.),
        Err(StoreError::Conflict(_))
    ));
    let due: f64 = db
        .query_row(
            "SELECT next_poll_at FROM distribution_polls WHERE polls=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!((32.5..=47.5).contains(&due));
    assert!(store
        .pending_passes(&[], due - 1.)
        .unwrap()
        .next_pass()
        .unwrap()
        .is_none());
    let (ready, explicit) = store
        .pending_passes(&[], due)
        .unwrap()
        .next_pass()
        .unwrap()
        .unwrap();
    assert!(!explicit);
    assert_eq!(
        ready,
        StagedProblemPass {
            row_version: 2,
            ..pass
        }
    );
}
