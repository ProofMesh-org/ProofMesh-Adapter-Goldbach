use super::*;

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
