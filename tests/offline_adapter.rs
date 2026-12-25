use pm_goldbach_adapter::*;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn writer() -> Writer {
    Writer::new("offline-a", 1).unwrap()
}

fn digest(byte: char) -> String {
    std::iter::repeat_n(byte, 64).collect()
}

fn grant(project: &str, version: u64, authorized: bool) -> ProjectGrant {
    ProjectGrant {
        project_id: project.into(),
        authorization_version: version,
        authorized,
    }
}

#[allow(clippy::too_many_arguments)]
fn event(
    id: &str,
    project: &str,
    delivery: &str,
    kind: &str,
    root: bool,
    evidence: &str,
    merge_version: u64,
    source: &str,
    authorization_version: u64,
) -> GatewayEvent {
    GatewayEvent {
        schema_version: 1,
        event_id: id.into(),
        project_id: project.into(),
        delivery_id: delivery.into(),
        kind: kind.into(),
        root,
        evidence_level: evidence.into(),
        merge_version,
        source_sha256: source.into(),
        authorization_version,
    }
}

fn accepted(id: &str, project: &str, delivery: &str, version: u64, source: &str) -> EventEnvelope {
    EventEnvelope {
        position: 1,
        event: event(
            id,
            project,
            delivery,
            "delivery.accepted",
            true,
            "l2_merged",
            version,
            source,
            1,
        ),
    }
}

fn setup() -> (Adapter, Writer) {
    let actor = writer();
    let mut adapter = Adapter::new(&actor.id, actor.epoch).unwrap();
    adapter
        .authorize_project(&actor, grant("demo", 1, true), 10)
        .unwrap();
    (adapter, actor)
}

fn ready(adapter: &mut Adapter, actor: &Writer, envelope: EventEnvelope, now: u64) -> Submission {
    let receipt = adapter.ingest(actor, envelope, now).unwrap();
    let Disposition::NeedsRecheck { key } = receipt.disposition else {
        panic!("expected eligible event, got {:?}", receipt.disposition);
    };
    let sub = adapter.submissions[&key].clone();
    let effect = adapter
        .record_fact(
            actor,
            GatewayFact::RecheckConfirmed {
                key: key.clone(),
                delivery_id: sub.delivery_id.clone(),
                merge_version: sub.merge_version,
                source_sha256: sub.source_sha256.clone(),
            },
            now + 1,
        )
        .unwrap();
    assert_eq!(effect, Effect::GatewaySendReady { key });
    adapter.submissions[&sub.key].clone()
}

fn try_dispatch(
    adapter: &mut Adapter,
    actor: &Writer,
    key: &str,
    now: u64,
) -> Result<Effect, AdapterError> {
    adapter.record_fact(actor, GatewayFact::DispatchStarted { key: key.into() }, now)
}

fn dispatch(adapter: &mut Adapter, actor: &Writer, key: &str, now: u64) -> Effect {
    try_dispatch(adapter, actor, key, now).unwrap()
}

fn temp_state(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "pm-goldbach-{name}-{}-{nonce}.json",
        std::process::id()
    ))
}

#[test]
fn filters_need_authorized_root_accepted_final_evidence_and_digest() {
    let actor = writer();
    let mut adapter = Adapter::new(&actor.id, actor.epoch).unwrap();
    let good = digest('a');
    let envelope = accepted("e0", "demo", "d1", 1, &good);
    let receipt = adapter.ingest(&actor, envelope.clone(), 100).unwrap();
    assert_eq!(
        receipt.disposition,
        Disposition::Ignored {
            reason: IgnoreReason::ProjectNotAuthorized
        }
    );

    adapter
        .authorize_project(&actor, grant("demo", 1, true), 101)
        .unwrap();
    for (id, mutate, reason) in [
        (
            "e1",
            Box::new(|e: &mut EventEnvelope| e.event.kind = "delivery.repair_requested".into())
                as Box<dyn Fn(&mut EventEnvelope)>,
            IgnoreReason::NotAcceptedDelivery,
        ),
        (
            "e2",
            Box::new(|e: &mut EventEnvelope| e.event.root = false),
            IgnoreReason::NotRootDelivery,
        ),
        (
            "e3",
            Box::new(|e: &mut EventEnvelope| e.event.evidence_level = "l1_verified".into()),
            IgnoreReason::NotFinalEvidence,
        ),
        (
            "e4",
            Box::new(|e: &mut EventEnvelope| e.event.merge_version = 0),
            IgnoreReason::ZeroMergeVersion,
        ),
    ] {
        let mut candidate = envelope.clone();
        candidate.position = receipt.position + id.trim_start_matches('e').parse::<u64>().unwrap();
        candidate.event.event_id = id.into();
        mutate(&mut candidate);
        let result = adapter.ingest(&actor, candidate, 102).unwrap();
        assert_eq!(result.disposition, Disposition::Ignored { reason });
    }

    for bad in ["A".repeat(64), "0".repeat(64), "a".repeat(63)] {
        let mut candidate = accepted("bad", "demo", "d1", 1, &bad);
        candidate.position = 50;
        assert!(matches!(
            adapter.ingest(&actor, candidate, 103),
            Err(AdapterError::InvalidEvent(_))
        ));
    }

    let mut eligible = accepted("good", "demo", "d1", 1, &good);
    eligible.position = 6;
    let result = adapter.ingest(&actor, eligible.clone(), 104).unwrap();
    assert!(matches!(
        result.disposition,
        Disposition::NeedsRecheck { .. }
    ));
    assert_eq!(adapter.final_versions["demo"].merge_version, 1);
    // Filtered notifications consume positions and persist as receipts, but create no intent.
    assert_eq!(adapter.submissions.len(), 1);
    assert_eq!(adapter.contiguous_position, eligible.position);
    assert_eq!(
        adapter.submissions[&submission_key("demo", "d1", 1)].status,
        SubmissionStatus::AwaitingRecheck
    );
}

#[test]
fn project_grants_are_scoped_and_revocation_keeps_history_read_only() {
    let actor = writer();
    let mut adapter = Adapter::new(&actor.id, actor.epoch).unwrap();
    adapter
        .authorize_project(&actor, grant("alpha", 1, true), 10)
        .unwrap();
    let first = adapter
        .ingest(
            &actor,
            accepted("a1", "alpha", "shared-name", 1, &digest('a')),
            11,
        )
        .unwrap();
    let key_a = match first.disposition {
        Disposition::NeedsRecheck { key } => key,
        other => panic!("unexpected {other:?}"),
    };
    let mut unauth_beta = accepted("b1", "beta", "shared-name", 1, &digest('b'));
    unauth_beta.position = 2;
    let beta_ignored = adapter.ingest(&actor, unauth_beta, 12).unwrap();
    assert_eq!(
        beta_ignored.disposition,
        Disposition::Ignored {
            reason: IgnoreReason::ProjectNotAuthorized
        }
    );
    assert_eq!(adapter.submissions.len(), 1);

    adapter
        .authorize_project(&actor, grant("beta", 1, true), 13)
        .unwrap();
    let mut beta_event = accepted("b2", "beta", "shared-name", 1, &digest('b'));
    beta_event.position = 3;
    let beta = adapter.ingest(&actor, beta_event, 14).unwrap();
    let key_b = match beta.disposition {
        Disposition::NeedsRecheck { key } => key,
        other => panic!("unexpected {other:?}"),
    };
    assert_ne!(key_a, key_b);
    assert_eq!(adapter.submissions.len(), 2);

    let sub_a = adapter.submissions[&key_a].clone();
    adapter
        .record_fact(
            &actor,
            GatewayFact::RecheckConfirmed {
                key: key_a.clone(),
                delivery_id: sub_a.delivery_id,
                merge_version: sub_a.merge_version,
                source_sha256: sub_a.source_sha256,
            },
            15,
        )
        .unwrap();
    adapter
        .authorize_project(&actor, grant("alpha", 2, false), 16)
        .unwrap();
    assert_eq!(
        dispatch(&mut adapter, &actor, &key_a, 17),
        Effect::BlockedByAuthorization { key: key_a.clone() }
    );
    let mut old_grant_event = accepted("a2", "alpha", "d2", 1, &digest('c'));
    old_grant_event.position = 4;
    assert_eq!(
        adapter
            .ingest(&actor, old_grant_event.clone(), 18)
            .unwrap()
            .disposition,
        Disposition::Ignored {
            reason: IgnoreReason::ProjectNotAuthorized
        }
    );
    let mut new_grant_event = old_grant_event.clone();
    new_grant_event.position = 5;
    new_grant_event.event.event_id = "a3".into();
    new_grant_event.event.authorization_version = 2;
    assert_eq!(
        adapter
            .ingest(&actor, new_grant_event, 19)
            .unwrap()
            .disposition,
        Disposition::Ignored {
            reason: IgnoreReason::ProjectNotAuthorized
        }
    );
    // Alpha's history remains readable; beta is unaffected and can still dispatch.
    assert_eq!(
        adapter.submissions[&key_a].status,
        SubmissionStatus::Pending
    );
    let beta = adapter.submissions[&key_b].clone();
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::RecheckConfirmed {
                    key: key_b.clone(),
                    delivery_id: beta.delivery_id,
                    merge_version: beta.merge_version,
                    source_sha256: beta.source_sha256,
                },
                20,
            )
            .unwrap(),
        Effect::GatewaySendReady { key: key_b.clone() }
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key_b, 21),
        Effect::DispatchRecorded {
            key: key_b.clone(),
            attempt: 1
        }
    );
}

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
fn unknown_outcome_requires_query_and_confirmed_absence_uses_retry_budget() {
    let (mut adapter, actor) = setup();
    let sub = ready(
        &mut adapter,
        &actor,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 102),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::OutcomeUnknown {
                    attempt: 1,
                    key: key.clone()
                },
                103
            )
            .unwrap(),
        Effect::QueryGateway {
            attempt: 1,
            key: key.clone(),
            reason: QueryReason::OutcomeUnknown
        }
    );
    assert_eq!(
        adapter.submissions[&key].status,
        SubmissionStatus::UncertainAwaitingQuery
    );
    assert!(matches!(
        try_dispatch(&mut adapter, &actor, &key, 104),
        Err(AdapterError::InvalidTransition { .. })
    ));
    assert!(matches!(
        adapter.record_fact(
            &actor,
            GatewayFact::ConfirmedAbsent {
                attempt: 1,
                key: key.clone(),
                http_status: 503,
                retry_after_ms: None
            },
            104
        ),
        Err(AdapterError::InvalidTransition { .. })
    ));
    // Authoritative status query confirms the upload never registered; only then retry.
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::StatusNotFound {
                    attempt: 1,
                    key: key.clone()
                },
                105
            )
            .unwrap(),
        Effect::RetryScheduled {
            key: key.clone(),
            at_ms: 2_105,
            attempt: 1
        }
    );
    assert_eq!(adapter.consecutive_retryable_failures, 1);
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 2_104),
        Effect::Deferred {
            key: key.clone(),
            until_ms: 2_105
        }
    );
    assert_eq!(adapter.submissions[&key].attempts, 1);
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 2_105),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 2
        }
    );
}

#[test]
fn confirmed_errors_obey_terminal_retry_after_and_exhaustion_rules() {
    let actor = writer();
    let mut adapter = Adapter::new(&actor.id, actor.epoch)
        .unwrap()
        .with_config(AdapterConfig {
            max_attempts: 3,
            circuit_failure_threshold: 99,
            ..Default::default()
        });
    adapter
        .authorize_project(&actor, grant("demo", 1, true), 10)
        .unwrap();
    let sub = ready(
        &mut adapter,
        &actor,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 200),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    assert!(matches!(
        adapter.record_fact(
            &actor,
            GatewayFact::ConfirmedAbsent {
                attempt: 1,
                key: key.clone(),
                http_status: 399,
                retry_after_ms: None
            },
            201
        ),
        Err(AdapterError::InvalidInput(_))
    ));
    assert_eq!(
        adapter.submissions[&key].status,
        SubmissionStatus::Dispatching
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::ConfirmedAbsent {
                    attempt: 1,
                    key: key.clone(),
                    http_status: 503,
                    retry_after_ms: Some(5_000)
                },
                201
            )
            .unwrap(),
        Effect::RetryScheduled {
            key: key.clone(),
            at_ms: 5_201,
            attempt: 1
        }
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 5_201),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 2
        }
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::ConfirmedAbsent {
                    attempt: 2,
                    key: key.clone(),
                    http_status: 429,
                    retry_after_ms: None
                },
                5_201
            )
            .unwrap(),
        Effect::RetryScheduled {
            key: key.clone(),
            at_ms: 9_201,
            attempt: 2
        }
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 9_201),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 3
        }
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::ConfirmedAbsent {
                    attempt: 3,
                    key: key.clone(),
                    http_status: 500,
                    retry_after_ms: None
                },
                9_201
            )
            .unwrap(),
        Effect::DeadLettered {
            key: key.clone(),
            reason: "retry_budget_exhausted".into()
        }
    );
    assert_eq!(
        adapter.submissions[&key].status,
        SubmissionStatus::FailedTerminal
    );

    let mut second = accepted("e2", "demo", "d2", 2, &digest('b'));
    second.position = 2;
    let terminal = ready(&mut adapter, &actor, second, 20_000);
    assert_eq!(
        dispatch(&mut adapter, &actor, &terminal.key, 20_002),
        Effect::DispatchRecorded {
            key: terminal.key.clone(),
            attempt: 1
        }
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::ConfirmedAbsent {
                    attempt: 1,
                    key: terminal.key.clone(),
                    http_status: 403,
                    retry_after_ms: None
                },
                20_003
            )
            .unwrap(),
        Effect::DeadLettered {
            key: terminal.key.clone(),
            reason: "terminal_http_403".into()
        }
    );
}

#[test]
fn production_retry_jitter_is_variable_while_offline_replay_stays_deterministic() {
    fn scheduled_at(sample: Option<f64>, event_id: &str) -> u64 {
        let actor = writer();
        let mut adapter = setup().0;
        let sub = ready(
            &mut adapter,
            &actor,
            accepted(event_id, "demo", event_id, 1, &digest('a')),
            100,
        );
        dispatch(&mut adapter, &actor, &sub.key, 200);
        let fact = GatewayFact::ConfirmedAbsent {
            attempt: 1,
            key: sub.key,
            http_status: 503,
            retry_after_ms: None,
        };
        let effect = match sample {
            Some(sample) => adapter
                .record_fact_with_jitter_sample(&actor, fact, 201, sample)
                .unwrap(),
            None => adapter.record_fact(&actor, fact, 201).unwrap(),
        };
        let Effect::RetryScheduled { at_ms, .. } = effect else {
            panic!("expected retry scheduling")
        };
        at_ms
    }

    assert_eq!(scheduled_at(Some(0.0), "jitter-low"), 1_701);
    assert_eq!(scheduled_at(Some(1.0), "jitter-high"), 2_701);
    assert_eq!(scheduled_at(None, "jitter-offline"), 2_201);
}

#[test]
fn circuit_breaker_defers_dispatch_then_allows_a_probe_after_cooldown() {
    let actor = writer();
    let mut adapter = Adapter::new(&actor.id, actor.epoch)
        .unwrap()
        .with_config(AdapterConfig {
            max_attempts: 5,
            circuit_failure_threshold: 2,
            circuit_cooldown_ms: 30_000,
            ..Default::default()
        });
    adapter
        .authorize_project(&actor, grant("demo", 1, true), 10)
        .unwrap();
    let sub = ready(
        &mut adapter,
        &actor,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 200),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    adapter
        .record_fact(
            &actor,
            GatewayFact::ConfirmedAbsent {
                attempt: 1,
                key: key.clone(),
                http_status: 503,
                retry_after_ms: None,
            },
            201,
        )
        .unwrap();
    assert_eq!(adapter.consecutive_retryable_failures, 1);
    assert_eq!(adapter.circuit_open_until_ms, None);
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 2_201),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 2
        }
    );
    adapter
        .record_fact(
            &actor,
            GatewayFact::ConfirmedAbsent {
                attempt: 2,
                key: key.clone(),
                http_status: 502,
                retry_after_ms: None,
            },
            2_202,
        )
        .unwrap();
    assert_eq!(adapter.consecutive_retryable_failures, 2);
    assert_eq!(adapter.circuit_open_until_ms, Some(32_202));
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 6_202),
        Effect::Deferred {
            key: key.clone(),
            until_ms: 32_202
        }
    );
    assert_eq!(adapter.submissions[&key].attempts, 2);
    assert_eq!(
        adapter
            .record_fact(&actor, GatewayFact::GatewayOnline, 31_000)
            .unwrap(),
        Effect::None
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 31_001),
        Effect::Deferred {
            key: key.clone(),
            until_ms: 32_202
        }
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 32_202),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 3
        }
    );
    assert_eq!(adapter.consecutive_retryable_failures, 0);
    adapter
        .record_fact(
            &actor,
            GatewayFact::OutcomeUnknown {
                attempt: 3,
                key: key.clone(),
            },
            32_203,
        )
        .unwrap();
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::Receipt {
                    key: key.clone(),
                    receipt_id: "official-7".into(),
                    source_sha256: digest('a')
                },
                32_300
            )
            .unwrap(),
        Effect::Reconciled {
            key: key.clone(),
            receipt_id: "official-7".into()
        }
    );
    assert_eq!(adapter.circuit_open_until_ms, None);
}

#[test]
fn gateway_offline_preserves_uncertain_intent_until_compensating_receipt() {
    let (mut adapter, actor) = setup();
    let sub = ready(
        &mut adapter,
        &actor,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    assert_eq!(
        adapter
            .record_fact(&actor, GatewayFact::GatewayOffline { until_ms: 5_000 }, 150)
            .unwrap(),
        Effect::GatewayOffline { until_ms: 5_000 }
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 200),
        Effect::Deferred {
            key: key.clone(),
            until_ms: 5_000
        }
    );
    assert_eq!(adapter.submissions[&key].attempts, 0);
    assert_eq!(
        adapter
            .record_fact(&actor, GatewayFact::GatewayOnline, 5_000)
            .unwrap(),
        Effect::None
    );
    assert_eq!(
        dispatch(&mut adapter, &actor, &key, 5_000),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    adapter
        .record_fact(
            &actor,
            GatewayFact::OutcomeUnknown {
                attempt: 1,
                key: key.clone(),
            },
            5_001,
        )
        .unwrap();
    adapter
        .record_fact(
            &actor,
            GatewayFact::GatewayOffline { until_ms: 9_000 },
            5_100,
        )
        .unwrap();
    assert_eq!(
        adapter.submissions[&key].status,
        SubmissionStatus::UncertainAwaitingQuery
    );
    assert_eq!(adapter.submissions[&key].next_retry_at_ms, None);
    assert_eq!(
        adapter
            .record_fact(&actor, GatewayFact::GatewayOnline, 9_100)
            .unwrap(),
        Effect::None
    );
    assert_eq!(
        adapter
            .record_fact(
                &actor,
                GatewayFact::Receipt {
                    key: key.clone(),
                    receipt_id: "late-ok".into(),
                    source_sha256: digest('a')
                },
                9_101
            )
            .unwrap(),
        Effect::Reconciled {
            key: key.clone(),
            receipt_id: "late-ok".into()
        }
    );
    assert_eq!(adapter.submissions[&key].attempts, 1);
}

#[test]
fn gateway_offline_window_survives_checkpoint_and_expires_without_burning_attempts() {
    let (mut adapter, actor) = setup();
    let sub = ready(
        &mut adapter,
        &actor,
        accepted("e-offline-checkpoint", "demo", "d1", 1, &digest('a')),
        100,
    );
    let key = sub.key.clone();
    assert_eq!(
        adapter
            .record_fact(&actor, GatewayFact::GatewayOffline { until_ms: 5_000 }, 150)
            .unwrap(),
        Effect::GatewayOffline { until_ms: 5_000 }
    );

    let path = temp_state("offline-checkpoint");
    adapter.persist(&actor, &path).unwrap();
    let mut restored = Adapter::load(&path).unwrap();
    assert_eq!(restored.gateway_offline_until_ms, Some(5_000));
    assert_eq!(
        dispatch(&mut restored, &actor, &key, 4_999),
        Effect::Deferred {
            key: key.clone(),
            until_ms: 5_000
        }
    );
    assert_eq!(restored.submissions[&key].attempts, 0);

    assert_eq!(
        dispatch(&mut restored, &actor, &key, 5_000),
        Effect::DispatchRecorded {
            key: key.clone(),
            attempt: 1
        }
    );
    assert_eq!(restored.gateway_offline_until_ms, None);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn dispatch_state_boundaries_allow_only_pending_and_due_retry() {
    let cases = [
        (SubmissionStatus::AwaitingRecheck, None, false, false),
        (SubmissionStatus::Pending, None, false, true),
        (SubmissionStatus::Dispatching, None, false, false),
        (SubmissionStatus::RetryScheduled, Some(0), false, true),
        (SubmissionStatus::UncertainAwaitingQuery, None, false, false),
        (SubmissionStatus::Paused, None, false, false),
        (SubmissionStatus::Reconciled, None, false, false),
        (SubmissionStatus::FailedTerminal, None, false, false),
        (SubmissionStatus::Superseded, None, true, false),
        (SubmissionStatus::Withdrawn, None, false, false),
    ];

    for (status, next_retry_at_ms, superseded, can_dispatch) in cases {
        let (mut adapter, actor) = setup();
        let sub = ready(
            &mut adapter,
            &actor,
            accepted("e-state-boundary", "demo", "d1", 1, &digest('a')),
            100,
        );
        let key = sub.key;
        let current = adapter.submissions.get_mut(&key).unwrap();
        current.status = status;
        current.next_retry_at_ms = next_retry_at_ms;
        current.superseded_by_version = superseded.then_some(2);
        current.withdrawn = status == SubmissionStatus::Withdrawn;
        let before_attempts = current.attempts;

        let effect = try_dispatch(&mut adapter, &actor, &key, 200);
        if can_dispatch {
            assert!(
                matches!(effect, Ok(Effect::DispatchRecorded { attempt: 1, .. })),
                "{status:?} should be dispatchable: {effect:?}"
            );
        } else if status == SubmissionStatus::Superseded {
            assert_eq!(
                effect,
                Ok(Effect::Superseded {
                    key: key.clone(),
                    by_version: 2
                })
            );
        } else if status == SubmissionStatus::Withdrawn {
            assert_eq!(effect, Ok(Effect::Withdrawn { key: key.clone() }));
        } else {
            assert!(
                matches!(effect, Err(AdapterError::InvalidTransition { .. })),
                "{status:?} unexpectedly accepted DispatchStarted: {effect:?}"
            );
        }

        if !can_dispatch {
            assert_eq!(adapter.submissions[&key].attempts, before_attempts);
            assert_eq!(adapter.submissions[&key].status, status);
        }
    }
}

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

#[path = "regression/adapter_recovery.rs"]
mod recovery;
