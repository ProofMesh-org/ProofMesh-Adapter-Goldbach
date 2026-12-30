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
