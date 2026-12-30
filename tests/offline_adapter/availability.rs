use super::*;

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
