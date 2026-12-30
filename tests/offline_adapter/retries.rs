use super::*;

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
