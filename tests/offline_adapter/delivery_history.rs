use super::*;

#[test]
fn replay_out_of_order_dedupe_and_cursor_survive_persistence() {
    let (mut adapter, actor) = setup();
    let first = accepted("e-order", "demo", "d1", 1, &digest('a'));
    let mut pos2 = first.clone();
    pos2.position = 2;
    let r1 = adapter.ingest(&actor, pos2.clone(), 100).unwrap();
    let key = match &r1.disposition {
        Disposition::NeedsRecheck { key } => key.clone(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(adapter.contiguous_position, 0);
    assert_eq!(adapter.submissions.len(), 1);
    let duplicate = adapter.ingest(&actor, pos2.clone(), 101).unwrap();
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.disposition, r1.disposition);
    assert_eq!(adapter.submissions.len(), 1);
    assert_eq!(adapter.submissions[&key].attempts, 0);

    let mut conflicting = pos2.clone();
    conflicting.event.merge_version = 9;
    assert!(matches!(
        adapter.ingest(&actor, conflicting, 102),
        Err(AdapterError::EventIdConflict(_))
    ));
    let mut collision = accepted("different-event", "demo", "d1", 1, &digest('b'));
    collision.position = 2;
    assert!(matches!(
        adapter.ingest(&actor, collision, 103),
        Err(AdapterError::PositionCollision(2))
    ));

    let path = temp_state("cursor");
    adapter.persist(&actor, &path).unwrap();
    let mut loaded = Adapter::load(&path).unwrap();
    assert_eq!(loaded.contiguous_position, 0);
    assert_eq!(
        loaded.submissions[&key].status,
        SubmissionStatus::AwaitingRecheck
    );
    let mut pos1 = event(
        "e-earlier",
        "demo",
        "d1",
        "delivery.draft",
        true,
        "l2_merged",
        0,
        "",
        1,
    );
    let _ = &mut pos1;
    let ignored = EventEnvelope {
        position: 1,
        event: pos1,
    };
    let ignored_receipt = loaded.ingest(&actor, ignored, 104).unwrap();
    assert!(!ignored_receipt.deduplicated);
    assert_eq!(loaded.contiguous_position, 2);
    assert!(loaded.ingest(&actor, pos2, 105).unwrap().deduplicated);
    assert_eq!(loaded.submissions[&key].attempts, 0);
    std::fs::remove_file(path).ok();
}

#[test]
fn newer_final_merge_supersedes_older_unsubmitted_intent_and_rejects_stale_replay() {
    let (mut adapter, actor) = setup();
    let first = ready(
        &mut adapter,
        &actor,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key1 = first.key.clone();
    assert_eq!(first.status, SubmissionStatus::Pending);

    let mut newer = accepted("e2", "demo", "d1", 2, &digest('b'));
    newer.position = 2;
    let r2 = adapter.ingest(&actor, newer, 200).unwrap();
    let key2 = match r2.disposition {
        Disposition::NeedsRecheck { key } => key,
        other => panic!("unexpected {other:?}"),
    };
    assert_ne!(key1, key2);
    assert_eq!(
        adapter.submissions[&key1].status,
        SubmissionStatus::Superseded
    );
    assert_eq!(adapter.submissions[&key1].superseded_by_version, Some(2));
    assert_eq!(
        dispatch(&mut adapter, &actor, &key1, 201),
        Effect::Superseded {
            key: key1.clone(),
            by_version: 2
        }
    );
    assert!(matches!(
        adapter.record_fact(
            &actor,
            GatewayFact::RecheckConfirmed {
                key: key1.clone(),
                delivery_id: "d1".into(),
                merge_version: 1,
                source_sha256: digest('a'),
            },
            202
        ),
        Err(AdapterError::InvalidTransition { .. })
    ));

    let mut stale = accepted("e3", "demo", "d1", 1, &digest('c'));
    stale.position = 3;
    assert_eq!(
        adapter.ingest(&actor, stale, 203).unwrap().disposition,
        Disposition::Ignored {
            reason: IgnoreReason::StaleMergeVersion
        }
    );
    let mut rewritten = accepted("e4", "demo", "d1", 2, &digest('c'));
    rewritten.position = 4;
    assert!(matches!(
        adapter.ingest(&actor, rewritten, 204),
        Err(AdapterError::SourceMismatch(_))
    ));
    // Same logical final version through a new notification is not a second intent.
    let mut same = accepted("e5", "demo", "d1", 2, &digest('b'));
    same.position = 5;
    assert_eq!(
        adapter.ingest(&actor, same, 205).unwrap().disposition,
        Disposition::AlreadyTracked { key: key2.clone() }
    );
    assert_eq!(adapter.submissions.len(), 2);
}

#[test]
fn retraction_cancels_pending_and_only_queries_an_inflight_intent() {
    let (mut adapter, actor) = setup();
    let first = ready(
        &mut adapter,
        &actor,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let mut retract = accepted("e2", "demo", "d1", 1, &digest('a'));
    retract.position = 2;
    retract.event.kind = "delivery.retracted".into();
    assert_eq!(
        adapter
            .ingest(&actor, retract.clone(), 110)
            .unwrap()
            .disposition,
        Disposition::RetractionRecorded {
            key: first.key.clone()
        }
    );
    assert_eq!(
        adapter.submissions[&first.key].status,
        SubmissionStatus::Withdrawn
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &first.key, 111),
        Effect::Withdrawn {
            key: first.key.clone()
        }
    );

    let mut resurrect = accepted("e3", "demo", "d1", 1, &digest('a'));
    resurrect.position = 3;
    assert_eq!(
        adapter.ingest(&actor, resurrect, 112).unwrap().disposition,
        Disposition::AlreadyTracked {
            key: first.key.clone()
        }
    );
    assert_eq!(
        adapter.submissions[&first.key].status,
        SubmissionStatus::Withdrawn
    );

    let mut second = accepted("e4", "demo", "d2", 2, &digest('b'));
    second.position = 4;
    // Fourth stream position follows the retraction and the resurrected notification.
    let inflight = ready(&mut adapter, &actor, second, 200);
    assert_eq!(
        dispatch(&mut adapter, &actor, &inflight.key, 202),
        Effect::DispatchRecorded {
            key: inflight.key.clone(),
            attempt: 1
        }
    );
    let mut retract2 = accepted("e5", "demo", "d2", 2, &digest('b'));
    retract2.position = 5;
    retract2.event.kind = "delivery.retracted".into();
    adapter.ingest(&actor, retract2, 203).unwrap();
    let sub = &adapter.submissions[&inflight.key];
    assert!(sub.withdrawn);
    assert_eq!(sub.status, SubmissionStatus::Dispatching);
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::OutcomeUnknown {
                    attempt: 1,
                    key: inflight.key.clone()
                },
                204
            )
            .unwrap(),
        Effect::QueryGateway {
            attempt: 1,
            key: inflight.key.clone(),
            reason: QueryReason::OutcomeUnknown
        }
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::StatusNotFound {
                    attempt: 1,
                    key: inflight.key.clone()
                },
                205
            )
            .unwrap(),
        Effect::Withdrawn {
            key: inflight.key.clone()
        }
    );
    assert_eq!(
        adapter.submissions[&inflight.key].status,
        SubmissionStatus::Withdrawn
    );
}
