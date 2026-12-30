#[test]
fn reversed_delivery_must_stay_withdrawn_after_restart() {
    let (mut a, w) = setup();
    a.ingest(&w, retract(), 11).unwrap();
    let path = temp_state("reorder");
    a.persist(&w, &path).unwrap();
    let mut a = Adapter::load(&path).unwrap();
    let res = a
        .ingest(&w, accepted("e1", "demo", "d1", 1, &digest('a')), 12)
        .unwrap();
    assert_eq!(a.contiguous_position, 2);
    std::fs::remove_file(path).unwrap();
    assert!(
        !a.submissions.values().any(|s| !s.withdrawn),
        "after both events: {:?}",
        res.disposition
    );
}
#[test]
fn a_duplicate_old_query_result_must_not_reschedule_the_new_dispatch() {
    let (mut a, w, k) = sent();
    let missing = || GatewayFact::StatusNotFound {
        attempt: 1,
        key: k.clone(),
    };
    a.record_fact(
        &w,
        GatewayFact::OutcomeUnknown {
            attempt: 1,
            key: k.clone(),
        },
        14,
    )
    .unwrap();
    a.record_fact(&w, missing(), 15).unwrap();
    let next = a.submissions[&k].next_retry_at_ms.unwrap();
    assert!(matches!(
        dispatch(&mut a, &w, &k, next),
        Effect::DispatchRecorded { attempt: 2, .. }
    ));
    // Delayed duplicate of the *first* query. No query for attempt 2.
    let effect = a.record_fact(&w, missing(), next + 1);
    assert_eq!(
        a.submissions[&k].status,
        SubmissionStatus::Dispatching,
        "old reply: {effect:?}"
    );
}
#[test]
fn stale_snapshot_cannot_erase_a_persisted_receipt() {
    let (mut a, w, k) = sent();
    let path = temp_state("same-epoch");
    a.persist(&w, &path).unwrap();
    let mut old = Adapter::load(&path).unwrap();
    a.record_fact(&w, official(&k), 14).unwrap();
    a.persist(&w, &path).unwrap();
    assert!(Adapter::load(&path).unwrap().submissions[&k]
        .official_receipt
        .is_some());
    let second = old.persist(&w, &path);
    assert_eq!(second, Err(AdapterError::Fenced));
    let disk = Adapter::load(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    assert!(
        disk.submissions[&k].official_receipt.is_some(),
        "old persist: {second:?}, status: {:?}",
        disk.submissions[&k].status
    );
}
#[test]
fn late_receipt_after_retry_cancellation_remains_recordable() {
    let (mut a, w, k) = sent();
    a.record_fact(
        &w,
        GatewayFact::OutcomeUnknown {
            attempt: 1,
            key: k.clone(),
        },
        14,
    )
    .unwrap();
    a.record_fact(
        &w,
        GatewayFact::StatusNotFound {
            attempt: 1,
            key: k.clone(),
        },
        15,
    )
    .unwrap();
    a.ingest(&w, retract(), 16).unwrap();
    let effect = a.record_fact(&w, official(&k), 17);
    assert!(
        a.submissions[&k].official_receipt.is_some(),
        "verified late receipt: {effect:?}"
    );
}
