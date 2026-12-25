use super::*;
fn retract() -> EventEnvelope {
    let mut event = accepted("e2", "demo", "d1", 1, &digest('a'));
    event.position = 2;
    event.event.kind = "delivery.retracted".into();
    event
}
fn sent() -> (Adapter, Writer, String) {
    let (mut a, w) = setup();
    let key = ready(
        &mut a,
        &w,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        11,
    )
    .key;
    dispatch(&mut a, &w, &key, 13);
    (a, w, key)
}
fn official(key: &str) -> GatewayFact {
    GatewayFact::Receipt {
        key: key.into(),
        receipt_id: "receipt1".into(),
        source_sha256: digest('a'),
    }
}
#[test]
fn reversed_delivery_must_stay_withdrawn_after_restart() {
    let (mut a, w) = setup();
    a.ingest(&w, retract(), 11).unwrap();
    let path = temp_state("reorder");
    a.persist(&w, &path).unwrap();
    let mut a = Adapter::load(&path).unwrap();
    let res = a
        .ingest(&w, accepted("e1", "demo", "d1", 1, &digest('a')), 12)
        .unwrap();
    assert_eq!(a.contiguous_position, 2);
    std::fs::remove_file(path).unwrap();
    assert!(
        !a.submissions.values().any(|s| !s.withdrawn),
        "after both events: {:?}",
        res.disposition
    );
}
#[test]
fn a_duplicate_old_query_result_must_not_reschedule_the_new_dispatch() {
    let (mut a, w, k) = sent();
    let missing = || GatewayFact::StatusNotFound {
        attempt: 1,
        key: k.clone(),
    };
    a.record_fact(
        &w,
        GatewayFact::OutcomeUnknown {
            attempt: 1,
            key: k.clone(),
        },
        14,
    )
    .unwrap();
    a.record_fact(&w, missing(), 15).unwrap();
    let next = a.submissions[&k].next_retry_at_ms.unwrap();
    assert!(matches!(
        dispatch(&mut a, &w, &k, next),
        Effect::DispatchRecorded { attempt: 2, .. }
    ));
    // Delayed duplicate of the *first* query. No query for attempt 2.
    let effect = a.record_fact(&w, missing(), next + 1);
    assert_eq!(
        a.submissions[&k].status,
        SubmissionStatus::Dispatching,
        "old reply: {effect:?}"
    );
}
#[test]
fn stale_snapshot_cannot_erase_a_persisted_receipt() {
    let (mut a, w, k) = sent();
    let path = temp_state("same-epoch");
    a.persist(&w, &path).unwrap();
    let mut old = Adapter::load(&path).unwrap();
    a.record_fact(&w, official(&k), 14).unwrap();
    a.persist(&w, &path).unwrap();
    assert!(Adapter::load(&path).unwrap().submissions[&k]
        .official_receipt
        .is_some());
    let second = old.persist(&w, &path);
    assert_eq!(second, Err(AdapterError::Fenced));
    let disk = Adapter::load(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    assert!(
        disk.submissions[&k].official_receipt.is_some(),
        "old persist: {second:?}, status: {:?}",
        disk.submissions[&k].status
    );
}
#[test]
fn late_receipt_after_retry_cancellation_remains_recordable() {
    let (mut a, w, k) = sent();
    a.record_fact(
        &w,
        GatewayFact::OutcomeUnknown {
            attempt: 1,
            key: k.clone(),
        },
        14,
    )
    .unwrap();
    a.record_fact(
        &w,
        GatewayFact::StatusNotFound {
            attempt: 1,
            key: k.clone(),
        },
        15,
    )
    .unwrap();
    a.ingest(&w, retract(), 16).unwrap();
    let effect = a.record_fact(&w, official(&k), 17);
    assert!(
        a.submissions[&k].official_receipt.is_some(),
        "verified late receipt: {effect:?}"
    );
}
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

#[test]
fn inactive_project_does_not_schedule_a_retry_or_open_circuit() {
    let (mut a, w, k) = sent();
    a.config.circuit_failure_threshold = 1;
    a.record_fact(
        &w,
        GatewayFact::OutcomeUnknown {
            attempt: 1,
            key: k.clone(),
        },
        14,
    )
    .unwrap();
    a.authorize_project(&w, grant("demo", 2, false), 15)
        .unwrap();
    let effect = a
        .record_fact(&w, GatewayFact::StatusNotFound { attempt: 1, key: k }, 16)
        .unwrap();
    assert!(
        a.circuit_open_until_ms.is_none(),
        "effect={effect:?}, circuit={:?}",
        a.circuit_open_until_ms
    );
}
#[test]
fn paused_delivery_requires_fresh_recheck() {
    let (mut a, w, k) = sent();
    a.authorize_project(&w, grant("demo", 1, false), 14)
        .unwrap();
    let effect = a
        .record_fact(
            &w,
            GatewayFact::ConfirmedAbsent {
                attempt: 1,
                key: k.clone(),
                http_status: 503,
                retry_after_ms: Some(2500),
            },
            15,
        )
        .unwrap();
    assert!(matches!(effect, Effect::BlockedByAuthorization { .. }));
    assert_eq!(a.submissions[&k].status, SubmissionStatus::Paused);
    a.authorize_project(&w, grant("demo", 1, true), 16).unwrap();
    assert_eq!(a.submissions[&k].status, SubmissionStatus::AwaitingRecheck);
    assert!(try_dispatch(&mut a, &w, &k, 17).is_err());
    a.record_fact(
        &w,
        GatewayFact::RecheckConfirmed {
            key: k.clone(),
            delivery_id: "d1".into(),
            merge_version: 1,
            source_sha256: digest('a'),
        },
        18,
    )
    .unwrap();
    assert!(matches!(
        dispatch(&mut a, &w, &k, 2400),
        Effect::Deferred { until_ms: 2515, .. }
    ));
    assert!(matches!(
        dispatch(&mut a, &w, &k, 3000),
        Effect::DispatchRecorded { attempt: 2, .. }
    ));
}

#[test]
fn dispatch_started_rejects_reconciled_and_inflight_withdrawn_or_superseded() {
    // 1. Retracted while in-flight, then reconciled by a late official receipt.
    let (mut a, w, k1) = sent();
    a.ingest(&w, retract(), 14).unwrap();
    assert!(a.submissions[&k1].withdrawn);
    assert_eq!(a.submissions[&k1].status, SubmissionStatus::Dispatching);
    assert_eq!(
        try_dispatch(&mut a, &w, &k1, 15),
        Err(AdapterError::InvalidTransition {
            key: k1.clone(),
            status: SubmissionStatus::Dispatching,
        })
    );
    a.record_fact(&w, official(&k1), 16).unwrap();
    assert_eq!(a.submissions[&k1].status, SubmissionStatus::Reconciled);
    assert_eq!(
        try_dispatch(&mut a, &w, &k1, 17),
        Err(AdapterError::InvalidTransition {
            key: k1.clone(),
            status: SubmissionStatus::Reconciled,
        })
    );

    // 2. Superseded while in-flight, then reconciled by a late official receipt.
    let (mut b, w2, k2) = sent();
    let mut newer = accepted("e2", "demo", "d2", 2, &digest('b'));
    newer.position = 2;
    b.ingest(&w2, newer, 14).unwrap();
    assert_eq!(b.submissions[&k2].superseded_by_version, Some(2));
    assert_eq!(b.submissions[&k2].status, SubmissionStatus::Dispatching);
    assert_eq!(
        try_dispatch(&mut b, &w2, &k2, 15),
        Err(AdapterError::InvalidTransition {
            key: k2.clone(),
            status: SubmissionStatus::Dispatching,
        })
    );
    b.record_fact(&w2, official(&k2), 16).unwrap();
    assert_eq!(b.submissions[&k2].status, SubmissionStatus::Reconciled);
    assert_eq!(
        try_dispatch(&mut b, &w2, &k2, 17),
        Err(AdapterError::InvalidTransition {
            key: k2.clone(),
            status: SubmissionStatus::Reconciled,
        })
    );
}

#[test]
fn pending_queries_classifies_outcome_unknown_withdrawn_and_superseded_inflight() {
    // Plain Dispatching has no pending query; OutcomeUnknown produces OutcomeUnknown.
    let (mut a, w, k) = sent();
    assert!(a.pending_queries().is_empty());
    a.record_fact(
        &w,
        GatewayFact::OutcomeUnknown {
            attempt: 1,
            key: k.clone(),
        },
        14,
    )
    .unwrap();
    assert_eq!(
        a.pending_queries(),
        vec![Effect::QueryGateway {
            key: k.clone(),
            attempt: 1,
            reason: QueryReason::OutcomeUnknown,
        }]
    );
    // Retraction elevates the pending query reason to WithdrawnWhileInFlight.
    a.ingest(&w, retract(), 15).unwrap();
    assert_eq!(
        a.pending_queries(),
        vec![Effect::QueryGateway {
            key: k.clone(),
            attempt: 1,
            reason: QueryReason::WithdrawnWhileInFlight,
        }]
    );
    // Once confirmed absent and transitioned to Withdrawn, no query remains pending.
    a.record_fact(
        &w,
        GatewayFact::StatusNotFound {
            attempt: 1,
            key: k.clone(),
        },
        16,
    )
    .unwrap();
    assert!(a.pending_queries().is_empty());

    // Superseded while Dispatching surfaces SupersededWhileInFlight until reconciled.
    let (mut b, w2, k2) = sent();
    let mut newer = accepted("e2", "demo", "d2", 2, &digest('b'));
    newer.position = 2;
    b.ingest(&w2, newer, 14).unwrap();
    assert_eq!(
        b.pending_queries(),
        vec![Effect::QueryGateway {
            key: k2.clone(),
            attempt: 1,
            reason: QueryReason::SupersededWhileInFlight,
        }]
    );
    b.record_fact(&w2, official(&k2), 15).unwrap();
    assert!(b.pending_queries().is_empty());
}

#[test]
fn scenario_and_try_with_config_reject_invalid_and_unknown_config() {
    let w = writer();
    let base = AdapterConfig::default();
    for bad in [
        AdapterConfig {
            max_attempts: 0,
            ..base.clone()
        },
        AdapterConfig {
            backoff_base_ms: 0,
            ..base.clone()
        },
        AdapterConfig {
            backoff_base_ms: 5_000,
            backoff_max_ms: 1_000,
            ..base.clone()
        },
        AdapterConfig {
            circuit_failure_threshold: 0,
            ..base.clone()
        },
        AdapterConfig {
            circuit_cooldown_ms: 0,
            ..base.clone()
        },
    ] {
        assert!(matches!(
            Adapter::new(&w.id, w.epoch)
                .unwrap()
                .try_with_config(bad.clone()),
            Err(AdapterError::InvalidInput(_))
        ));
        let scenario = Scenario {
            writer: w.clone(),
            config: Some(bad),
            steps: Vec::new(),
        };
        assert!(matches!(
            run_scenario(scenario),
            Err(AdapterError::InvalidInput(_))
        ));
    }

    let unknown_field = r#"{
        "max_attempts": 5,
        "backoff_base_ms": 2000,
        "backoff_max_ms": 300000,
        "circuit_failure_threshold": 3,
        "circuit_cooldown_ms": 30000,
        "extra_flag": true
    }"#;
    assert!(serde_json::from_str::<AdapterConfig>(unknown_field).is_err());
}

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
