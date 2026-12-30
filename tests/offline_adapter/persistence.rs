use super::*;

#[test]
fn unknown_result_and_late_receipt_remain_idempotent_across_sqlite_restart() {
    let (mut adapter, actor) = setup();
    let sub = ready(
        &mut adapter,
        &actor,
        accepted("e-restart-receipt", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    dispatch(&mut adapter, &actor, &key, 102);
    adapter
        .record_fact(
            &actor,
            GatewayFact::OutcomeUnknown {
                key: key.clone(),
                attempt: 1,
            },
            103,
        )
        .unwrap();

    let path = temp_state("unknown-receipt-restart");
    adapter.persist(&actor, &path).unwrap();
    let mut restored = Adapter::load(&path).unwrap();
    assert_eq!(
        restored
            .record_fact(
                &actor,
                GatewayFact::StatusNotFound {
                    key: key.clone(),
                    attempt: 1,
                },
                104,
            )
            .unwrap(),
        Effect::RetryScheduled {
            key: key.clone(),
            at_ms: 2_104,
            attempt: 1,
        }
    );
    restored.persist(&actor, &path).unwrap();

    let mut retry = Adapter::load(&path).unwrap();
    retry
        .record_fact(
            &actor,
            GatewayFact::Receipt {
                key: key.clone(),
                receipt_id: "late-receipt".into(),
                source_sha256: digest('a'),
            },
            105,
        )
        .unwrap();
    retry.persist(&actor, &path).unwrap();
    let mut final_state = Adapter::load(&path).unwrap();
    assert_eq!(
        final_state.submissions[&key].status,
        SubmissionStatus::Reconciled
    );
    assert_eq!(final_state.submissions[&key].attempts, 1);
    assert_eq!(
        final_state
            .record_fact(
                &actor,
                GatewayFact::Receipt {
                    key: key.clone(),
                    receipt_id: "late-receipt".into(),
                    source_sha256: digest('a'),
                },
                106,
            )
            .unwrap(),
        Effect::Reconciled {
            key,
            receipt_id: "late-receipt".into()
        }
    );
    assert_eq!(final_state.submissions.len(), 1);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn single_writer_takeover_fences_old_instance_and_rollback_needs_fresh_epoch() {
    let actor_a = Writer::new("adapter-a", 1).unwrap();
    let mut first = Adapter::new(&actor_a.id, 1).unwrap();
    first
        .authorize_project(&actor_a, grant("demo", 1, true), 10)
        .unwrap();
    let sub = ready(
        &mut first,
        &actor_a,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    assert_eq!(
        dispatch(&mut first, &actor_a, &key, 102),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    let path = temp_state("writer");
    first.persist(&actor_a, &path).unwrap();
    let mut successor = Adapter::load(&path).unwrap();
    let actor_b = Writer::new("adapter-b", 2).unwrap();
    assert!(matches!(
        successor.takeover(&actor_a, Writer::new("adapter-b", 1).unwrap(), 200),
        Err(AdapterError::InvalidInput(_))
    ));
    successor.takeover(&actor_a, actor_b.clone(), 200).unwrap();
    assert!(matches!(
        successor.record_fact(
            &actor_a,
            GatewayFact::OutcomeUnknown {
                attempt: 1,
                key: key.clone()
            },
            201
        ),
        Err(AdapterError::Fenced)
    ));
    successor
        .record_fact(
            &actor_b,
            GatewayFact::OutcomeUnknown {
                attempt: 1,
                key: key.clone(),
            },
            201,
        )
        .unwrap();
    successor.persist(&actor_b, &path).unwrap();
    // The stale process may still hold an old in-memory snapshot, but its write is fenced.
    assert!(matches!(
        first.persist(&actor_a, &path),
        Err(AdapterError::Fenced)
    ));
    let mut after_restart = Adapter::load(&path).unwrap();
    assert_eq!(after_restart.writer, actor_b);
    assert_eq!(
        after_restart.submissions[&key].status,
        SubmissionStatus::UncertainAwaitingQuery
    );
    assert_eq!(
        after_restart
            .record_fact(
                &actor_b,
                GatewayFact::StatusNotFound {
                    attempt: 1,
                    key: key.clone()
                },
                300
            )
            .unwrap(),
        Effect::RetryScheduled {
            key: key.clone(),
            at_ms: 2_300,
            attempt: 1
        }
    );
    let rollback_a3 = Writer::new("adapter-a", 3).unwrap();
    after_restart
        .takeover(&actor_b, rollback_a3.clone(), 301)
        .unwrap();
    assert!(matches!(
        after_restart.record_fact(&actor_b, GatewayFact::GatewayOnline, 302),
        Err(AdapterError::Fenced)
    ));
    assert_eq!(
        after_restart
            .record_fact(&rollback_a3, GatewayFact::GatewayOnline, 302)
            .unwrap(),
        Effect::None
    );
    after_restart.persist(&rollback_a3, &path).unwrap();
    let reread = Adapter::load(&path).unwrap();
    assert_eq!(reread.writer, rollback_a3);
    assert_eq!(reread.submissions[&key].official_receipt, None);
    assert_eq!(reread.submissions[&key].next_retry_at_ms, Some(2_300));
    std::fs::remove_file(path).ok();
}
