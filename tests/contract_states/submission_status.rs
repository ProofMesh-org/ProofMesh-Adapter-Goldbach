use super::*;

fn status_label(status: SubmissionStatus) -> String {
    // Exhaustive match ensures adding/removing a variant breaks compilation here.
    match status {
        SubmissionStatus::AwaitingRecheck
        | SubmissionStatus::Pending
        | SubmissionStatus::Dispatching
        | SubmissionStatus::RetryScheduled
        | SubmissionStatus::UncertainAwaitingQuery
        | SubmissionStatus::Paused
        | SubmissionStatus::Reconciled
        | SubmissionStatus::FailedTerminal
        | SubmissionStatus::Superseded
        | SubmissionStatus::Withdrawn => {}
    }
    serde_json::to_value(status)
        .unwrap()
        .as_str()
        .expect("SubmissionStatus serializes as string")
        .to_string()
}

fn paused_fixture() -> StateFixture {
    let mut f = StateFixture::awaiting_recheck();
    f.recheck();
    f.dispatch();
    f.authorize(1, false);
    f.confirm_absent(503);
    assert_eq!(f.status(), SubmissionStatus::Paused);
    f
}

fn fixtures_for(target: SubmissionStatus) -> Vec<StateFixture> {
    let list = match target {
        SubmissionStatus::AwaitingRecheck => {
            let fresh = StateFixture::awaiting_recheck();
            let mut resumed = paused_fixture();
            resumed.authorize(1, true);
            vec![fresh, resumed]
        }
        SubmissionStatus::Pending => {
            let mut fresh = StateFixture::awaiting_recheck();
            fresh.recheck();
            let mut resumed = paused_fixture();
            resumed.authorize(1, true);
            resumed.recheck();
            let mut exhausted = resumed.clone();
            exhausted.adapter.config.max_attempts = 1;
            vec![fresh, resumed, exhausted]
        }
        SubmissionStatus::Dispatching => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            let mut deauth = normal.clone();
            deauth.authorize(1, false);
            let mut retracted = normal.clone();
            retracted.ingest_retraction();
            let mut superseded = normal.clone();
            superseded.ingest_superseding();
            vec![normal, deauth, retracted, superseded]
        }
        SubmissionStatus::RetryScheduled => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            normal.confirm_absent(503);
            let mut exhausted = normal.clone();
            exhausted.adapter.config.max_attempts = 1;
            vec![normal, exhausted]
        }
        SubmissionStatus::UncertainAwaitingQuery => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            normal.outcome_unknown();
            let mut deauth = normal.clone();
            deauth.authorize(1, false);
            let mut retracted = normal.clone();
            retracted.ingest_retraction();
            let mut superseded = normal.clone();
            superseded.ingest_superseding();
            vec![normal, deauth, retracted, superseded]
        }
        SubmissionStatus::Paused => {
            let deauth = paused_fixture();
            let mut rotated = deauth.clone();
            rotated.authorize(2, true);
            vec![deauth, rotated]
        }
        SubmissionStatus::Reconciled => {
            let mut f = StateFixture::awaiting_recheck();
            f.recheck();
            f.dispatch();
            f.reconcile("rcpt-1");
            vec![f]
        }
        SubmissionStatus::FailedTerminal => {
            let mut f = StateFixture::awaiting_recheck();
            f.recheck();
            f.dispatch();
            f.confirm_absent(400);
            vec![f]
        }
        SubmissionStatus::Superseded => {
            let mut zero_attempts = StateFixture::awaiting_recheck();
            zero_attempts.ingest_superseding();
            let mut after_attempt = StateFixture::awaiting_recheck();
            after_attempt.recheck();
            after_attempt.dispatch();
            after_attempt.confirm_absent(503);
            after_attempt.ingest_superseding();
            vec![zero_attempts, after_attempt]
        }
        SubmissionStatus::Withdrawn => {
            let mut zero_attempts = StateFixture::awaiting_recheck();
            zero_attempts.ingest_retraction();
            let mut after_attempt = StateFixture::awaiting_recheck();
            after_attempt.recheck();
            after_attempt.dispatch();
            after_attempt.confirm_absent(503);
            after_attempt.ingest_retraction();
            vec![zero_attempts, after_attempt]
        }
    };
    for fixture in &list {
        assert_eq!(fixture.status(), target);
    }
    list
}

fn probe_transitions(fixture: &StateFixture, from: SubmissionStatus, out: &mut BTreeSet<String>) {
    let now = fixture.due_now();
    let attempt = fixture.adapter.submissions[&fixture.key].attempts.max(1);
    let auth_ver = fixture
        .adapter
        .projects
        .get("proj")
        .map_or(1, |g| g.authorization_version);
    let next_ver = fixture
        .adapter
        .final_versions
        .get("proj")
        .map_or(fixture.merge_version + 1, |v| v.merge_version + 1);
    let pos = fixture.next_pos;

    let facts = [
        GatewayFact::RecheckConfirmed {
            key: fixture.key.clone(),
            delivery_id: fixture.delivery_id.clone(),
            merge_version: fixture.merge_version,
            source_sha256: fixture.source_sha256.clone(),
        },
        GatewayFact::DispatchStarted {
            key: fixture.key.clone(),
        },
        GatewayFact::OutcomeUnknown {
            key: fixture.key.clone(),
            attempt,
        },
        GatewayFact::ConfirmedAbsent {
            key: fixture.key.clone(),
            attempt,
            http_status: 503,
            retry_after_ms: None,
        },
        GatewayFact::ConfirmedAbsent {
            key: fixture.key.clone(),
            attempt,
            http_status: 400,
            retry_after_ms: None,
        },
        GatewayFact::StatusNotFound {
            key: fixture.key.clone(),
            attempt,
        },
        GatewayFact::StatusRejected {
            key: fixture.key.clone(),
            attempt,
            reason: "rejected".into(),
        },
        GatewayFact::Receipt {
            key: fixture.key.clone(),
            receipt_id: "rcpt-probe".into(),
            source_sha256: fixture.source_sha256.clone(),
        },
    ];

    for fact in facts {
        let mut cloned = fixture.adapter.clone();
        if cloned.record_fact(&fixture.actor, fact, now).is_ok() {
            let next = cloned.submissions[&fixture.key].status;
            if next != from {
                out.insert(status_label(next));
            }
        }
    }

    for authorized in [true, false] {
        let mut cloned = fixture.adapter.clone();
        let g = grant(auth_ver, authorized);
        let ok = cloned.authorize_project(&fixture.actor, g, now).is_ok();
        if ok {
            let next = cloned.submissions[&fixture.key].status;
            if next != from {
                out.insert(status_label(next));
            }
        }
    }

    let sup_ev = format!("ev-probe-sup-{pos}");
    let sup_del = format!("del-probe-sup-{pos}");
    let ret_ev = format!("ev-probe-ret-{pos}");
    let del = &fixture.delivery_id;
    let envelopes = [
        accepted_envelope(pos, &sup_ev, &sup_del, next_ver, digest('c'), auth_ver),
        retracted_envelope(pos, &ret_ev, del, fixture.merge_version, auth_ver),
    ];

    for envelope in envelopes {
        let mut cloned = fixture.adapter.clone();
        if cloned.ingest(&fixture.actor, envelope, now).is_ok() {
            let next = cloned.submissions[&fixture.key].status;
            if next != from {
                out.insert(status_label(next));
            }
        }
    }
}

pub(super) fn submission_status_matrix() -> BTreeMap<String, Vec<String>> {
    let mut map = BTreeMap::new();
    let initial = StateFixture::awaiting_recheck();
    map.insert("(none)".to_string(), vec![status_label(initial.status())]);

    for &from in SUBMISSION_STATUSES {
        let mut reachable = BTreeSet::new();
        for fixture in fixtures_for(from) {
            probe_transitions(&fixture, from, &mut reachable);
        }
        map.insert(status_label(from), reachable.into_iter().collect());
    }
    map
}

#[test]
fn reconciled_is_strictly_absorbing() {
    let matrix = submission_status_matrix();
    assert!(
        matrix["RECONCILED"].is_empty(),
        "RECONCILED must have zero outgoing transitions to other states: {:?}",
        matrix["RECONCILED"]
    );

    let mut fixture = StateFixture::awaiting_recheck();
    fixture.recheck();
    fixture.dispatch();
    fixture.reconcile("rcpt-1");
    let now = fixture.due_now();

    let same = GatewayFact::Receipt {
        key: fixture.key.clone(),
        receipt_id: "rcpt-1".into(),
        source_sha256: fixture.source_sha256.clone(),
    };
    let res = fixture.adapter.record_fact(&fixture.actor, same, now);
    assert_eq!(
        res,
        Ok(Effect::Reconciled {
            key: fixture.key.clone(),
            receipt_id: "rcpt-1".into(),
        })
    );
    assert_eq!(fixture.status(), SubmissionStatus::Reconciled);

    let other = GatewayFact::Receipt {
        key: fixture.key.clone(),
        receipt_id: "rcpt-2".into(),
        source_sha256: fixture.source_sha256.clone(),
    };
    let later = now + 10;
    let res = fixture.adapter.record_fact(&fixture.actor, other, later);
    let expected = Err(AdapterError::ReceiptConflict(fixture.key.clone()));
    assert_eq!(res, expected);
    assert_eq!(fixture.status(), SubmissionStatus::Reconciled);
}

#[test]
fn terminal_non_reconciled_states_never_reenter_dispatch() {
    let matrix = submission_status_matrix();
    for terminal in ["FAILED_TERMINAL", "SUPERSEDED", "WITHDRAWN"] {
        assert_eq!(
            matrix[terminal],
            vec!["RECONCILED"],
            "{terminal} may only transition to RECONCILED via late verified receipt"
        );
    }

    let mut sup0 = StateFixture::awaiting_recheck();
    sup0.ingest_superseding();
    assert_eq!(sup0.status(), SubmissionStatus::Superseded);
    let sup_now = sup0.due_now();
    let dispatch_sup = GatewayFact::DispatchStarted {
        key: sup0.key.clone(),
    };
    let res = sup0.adapter.record_fact(&sup0.actor, dispatch_sup, sup_now);
    assert_eq!(
        res,
        Ok(Effect::Superseded {
            key: sup0.key.clone(),
            by_version: 2,
        })
    );
    let late_sup = GatewayFact::Receipt {
        key: sup0.key.clone(),
        receipt_id: "rcpt-zero-attempt".into(),
        source_sha256: sup0.source_sha256.clone(),
    };
    let later = sup_now + 10;
    let res = sup0.adapter.record_fact(&sup0.actor, late_sup, later);
    assert_eq!(
        res,
        Err(AdapterError::InvalidTransition {
            key: sup0.key.clone(),
            status: SubmissionStatus::Superseded,
        })
    );

    let mut wd0 = StateFixture::awaiting_recheck();
    wd0.ingest_retraction();
    assert_eq!(wd0.status(), SubmissionStatus::Withdrawn);
    let wd_now = wd0.due_now();
    let dispatch_wd = GatewayFact::DispatchStarted {
        key: wd0.key.clone(),
    };
    let res = wd0.adapter.record_fact(&wd0.actor, dispatch_wd, wd_now);
    assert_eq!(
        res,
        Ok(Effect::Withdrawn {
            key: wd0.key.clone(),
        })
    );
    let late_wd = GatewayFact::Receipt {
        key: wd0.key.clone(),
        receipt_id: "rcpt-zero-attempt".into(),
        source_sha256: wd0.source_sha256.clone(),
    };
    let res = wd0.adapter.record_fact(&wd0.actor, late_wd, wd_now + 10);
    assert_eq!(
        res,
        Err(AdapterError::InvalidTransition {
            key: wd0.key.clone(),
            status: SubmissionStatus::Withdrawn,
        })
    );
}
