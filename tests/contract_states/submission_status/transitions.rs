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
