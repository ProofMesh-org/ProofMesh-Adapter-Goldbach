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
