use super::*;

#[test]
fn authoritative_recheck_and_receipt_are_idempotent_and_bind_source() {
    let (mut adapter, actor) = setup();
    let receipt = adapter
        .ingest(&actor, accepted("e1", "demo", "d1", 1, &digest('a')), 100)
        .unwrap();
    let key = match receipt.disposition {
        Disposition::NeedsRecheck { key } => key,
        other => panic!("unexpected {other:?}"),
    };
    assert!(matches!(
        try_dispatch(&mut adapter, &actor, &key, 101),
        Err(AdapterError::InvalidTransition { .. })
    ));
    assert!(matches!(
        adapter.record_fact(
            &actor,
            GatewayFact::RecheckConfirmed {
                key: key.clone(),
                delivery_id: "d1".into(),
                merge_version: 1,
                source_sha256: digest('b')
            },
            102
        ),
        Err(AdapterError::SourceMismatch(_))
    ));
    let confirmed = GatewayFact::RecheckConfirmed {
        key: key.clone(),
        delivery_id: "d1".into(),
        merge_version: 1,
        source_sha256: digest('a'),
    };
    assert_eq!(
        adapter.record_fact(&actor, confirmed.clone(), 103).unwrap(),
        Effect::GatewaySendReady { key: key.clone() }
    );
    assert_eq!(
        adapter.record_fact(&actor, confirmed, 104).unwrap(),
        Effect::GatewaySendReady { key: key.clone() }
    );
    assert_eq!(adapter.submissions[&key].attempts, 0);
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 105),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    assert!(matches!(
        try_dispatch(&mut adapter, &actor, &key, 106),
        Err(AdapterError::InvalidTransition { .. })
    ));
    assert_eq!(adapter.submissions[&key].attempts, 1);
    assert!(matches!(
        adapter.record_fact(
            &actor,
            GatewayFact::Receipt {
                key: key.clone(),
                receipt_id: "of-001".into(),
                source_sha256: digest('b')
            },
            107
        ),
        Err(AdapterError::SourceMismatch(_))
    ));
    let official = GatewayFact::Receipt {
        key: key.clone(),
        receipt_id: "of-001".into(),
        source_sha256: digest('a'),
    };
    assert_eq!(
        adapter.record_fact(&actor, official.clone(), 108).unwrap(),
        Effect::Reconciled {
            key: key.clone(),
            receipt_id: "of-001".into()
        }
    );
    assert_eq!(
        adapter.record_fact(&actor, official, 109).unwrap(),
        Effect::Reconciled {
            key: key.clone(),
            receipt_id: "of-001".into()
        }
    );
    assert!(matches!(
        adapter.record_fact(
            &actor,
            GatewayFact::Receipt {
                key: key.clone(),
                receipt_id: "of-002".into(),
                source_sha256: digest('a')
            },
            110
        ),
        Err(AdapterError::ReceiptConflict(_))
    ));
    let stored = &adapter.submissions[&key];
    assert_eq!(stored.status, SubmissionStatus::Reconciled);
    assert_eq!(stored.attempts, 1);
    assert_eq!(
        stored.official_receipt.as_ref().unwrap().receipt_id,
        "of-001"
    );
    assert_eq!(
        stored.official_receipt.as_ref().unwrap().observed_at_ms,
        108
    );
}

#[test]
fn status_rejected_dead_letters_and_archived_receipts_enforce_uniqueness() {
    let (mut adapter, actor) = setup();
    let first = ready(
        &mut adapter,
        &actor,
        accepted("e-rej-1", "demo", "d-rej", 1, &digest('a')),
        100,
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &first.key, 102),
        Effect::DispatchRecorded {
            key: first.key.clone(),
            attempt: 1
        }
    );
    adapter
        .record_fact(
            &actor,
            GatewayFact::OutcomeUnknown {
                key: first.key.clone(),
                attempt: 1,
            },
            103,
        )
        .unwrap();
    let effect = adapter
        .record_fact(
            &actor,
            GatewayFact::StatusRejected {
                key: first.key.clone(),
                attempt: 1,
                reason: "kernel_rejected".into(),
            },
            104,
        )
        .unwrap();
    assert_eq!(
        effect,
        Effect::DeadLettered {
            key: first.key.clone(),
            reason: "status_rejected:kernel_rejected".into()
        }
    );
    assert_eq!(
        adapter.submissions[&first.key].status,
        SubmissionStatus::FailedTerminal
    );

    // Cross-version receipt reuse is blocked in memory AND after archival out of checkpoint.data.
    let mut env1 = accepted("e-r-1", "demo", "d-v1", 2, &digest('b'));
    env1.position = 2;
    let s1 = ready(&mut adapter, &actor, env1, 200);
    dispatch(&mut adapter, &actor, &s1.key, 202);
    adapter
        .record_fact(
            &actor,
            GatewayFact::Receipt {
                key: s1.key.clone(),
                receipt_id: "receipt-shared-1".into(),
                source_sha256: digest('b'),
            },
            203,
        )
        .unwrap();

    let mut env2 = accepted("e-r-2", "demo", "d-v2", 3, &digest('c'));
    env2.position = 3;
    let s2 = ready(&mut adapter, &actor, env2, 300);
    dispatch(&mut adapter, &actor, &s2.key, 302);
    assert_eq!(
        adapter.record_fact(
            &actor,
            GatewayFact::Receipt {
                key: s2.key.clone(),
                receipt_id: "receipt-shared-1".into(),
                source_sha256: digest('c'),
            },
            303,
        ),
        Err(AdapterError::ReceiptConflict(s2.key.clone()))
    );
    adapter
        .record_fact(
            &actor,
            GatewayFact::Receipt {
                key: s2.key.clone(),
                receipt_id: "receipt-shared-2".into(),
                source_sha256: digest('c'),
            },
            304,
        )
        .unwrap();

    // Generate 650 total terminal submissions so older ones (including `s1`)
    // archive out of checkpoint.data.
    let mut now = 400u64;
    for i in 4u64..=650u64 {
        let mut env = accepted(
            &format!("e-bulk-{i}"),
            "demo",
            &format!("d-bulk-{i}"),
            i,
            &digest('d'),
        );
        env.position = i;
        let sub = ready(&mut adapter, &actor, env, now);
        now += 2;
        dispatch(&mut adapter, &actor, &sub.key, now);
        now += 1;
        adapter
            .record_fact(
                &actor,
                GatewayFact::Receipt {
                    key: sub.key,
                    receipt_id: format!("receipt-bulk-{i}"),
                    source_sha256: digest('d'),
                },
                now,
            )
            .unwrap();
        now += 1;
    }

    let path = temp_state("archive-receipts");
    adapter.persist(&actor, &path).unwrap();
    assert!(adapter.submissions.len() <= 500);
    assert!(!adapter.submissions.contains_key(&s1.key));

    let conn = rusqlite::Connection::open(&path).unwrap();
    let blob_sql = "SELECT length(data) FROM checkpoint WHERE id=1";
    let blob_len: i64 = conn.query_row(blob_sql, [], |r| r.get(0)).unwrap();
    assert!(blob_len < 1024 * 1024, "blob too big: {blob_len}");
    let count_sql = "SELECT COUNT(*) FROM submissions_archive";
    let archived_rows: i64 = conn.query_row(count_sql, [], |r| r.get(0)).unwrap();
    assert!(archived_rows >= 150);
    drop(conn);

    // Reload from SQLite and verify archived `receipt-shared-1` is STILL rejected on a new version!
    let mut reloaded = Adapter::load(&path).unwrap();
    let mut env_new = accepted("e-after-archive", "demo", "d-after", 651, &digest('e'));
    env_new.position = 651;
    let s_new = ready(&mut reloaded, &actor, env_new, now + 10);
    dispatch(&mut reloaded, &actor, &s_new.key, now + 12);
    let prior = reloaded.prior_receipt_ids_for_track("demo", &s_new.key);
    assert!(prior.unwrap().contains("receipt-shared-1"));
    assert_eq!(
        reloaded.record_fact(
            &actor,
            GatewayFact::Receipt {
                key: s_new.key.clone(),
                receipt_id: "receipt-shared-1".into(),
                source_sha256: digest('e'),
            },
            now + 13,
        ),
        Err(AdapterError::ReceiptConflict(s_new.key))
    );
    std::fs::remove_file(path).ok();
}
