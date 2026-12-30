use super::*;

const FORMER: &str = "settlement_member_not_in_project";

#[tokio::test]
async fn correction_waits_for_rejected_reversal_across_pages_and_restart() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = parked(&tmp.path().join("correction.db"), &url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    post(&rt.store, "D1", "A", "alice");
    let first = rt.settle_tick(&[], 11.).await.unwrap();
    assert_eq!(first["host_events_pushed"], 1);
    let original = rt.store.list_ledger_events().unwrap().remove(0);
    assert_eq!(original.host_pushed_at, Some(11.));

    reverse(&rt.store, "D1", "A");
    let reversal = rt.store.unpushed_ledger_events().unwrap().remove(0);
    assert_eq!(reversal.reversal_of.as_ref(), Some(&original.event_id));
    host.lock().unwrap().settlement_reject_keys.insert(
        reversal.idempotency_key.clone(),
        (StatusCode::FORBIDDEN, json!({"error": FORMER})),
    );
    // Force the correction onto the next 64-row page. An independent
    // first credit after it must still drain, even with a generation-like ID.
    for i in 0..66 {
        post(&rt.store, "D1", &format!("B{i}"), "bob");
    }
    post(&rt.store, "D1", "A", "alice");
    post(&rt.store, "D1", "C", "carol:g2");
    let tick = rt.settle_tick(&[], 12.).await.unwrap();
    assert_eq!(tick["host_push_errors"], 1);
    assert_eq!(tick["host_events_pushed"], 67);
    let pending = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0], reversal);
    assert_eq!(pending[1].idempotency_key, "D1:A:settle:alice:g2");
    {
        let mut h = host.lock().unwrap();
        assert_eq!(h.settlement_attempts, h.settlement_events.len() + 1);
        assert_eq!(h.settlement_events.len(), 68);
        assert!(h.settlement_events[1..67]
            .iter()
            .all(|e| e["member_id"] == "bob"));
        assert_eq!(h.settlement_events.last().unwrap()["member_id"], "carol:g2");
        h.settlement_reject_keys.insert(
            reversal.idempotency_key.clone(),
            (StatusCode::UNPROCESSABLE_ENTITY, json!({})),
        );
    }
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let retry = rt.settle_tick(&[], 13.).await.unwrap();
    assert_eq!(retry["host_push_errors"], 1);
    assert_eq!(retry["host_events_pushed"], 0);
    assert_eq!(rt.store.unpushed_ledger_events().unwrap(), pending);
    host.lock().unwrap().settlement_reject_keys.clear();

    let recovered = rt.settle_tick(&[], 14.).await.unwrap();
    assert_eq!(recovered["host_events_pushed"], 2);
    assert_eq!(recovered["host_push_errors"], 0);
    assert!(rt.store.unpushed_ledger_events().unwrap().is_empty());
    let h = host.lock().unwrap();
    assert_eq!(h.settlement_attempts, h.settlement_events.len() + 2);
    let alice: Vec<_> = h
        .settlement_events
        .iter()
        .filter(|event| event["member_id"] == "alice")
        .collect();
    assert_eq!(alice.len(), 3);
    assert_eq!(alice[1]["event_id"], reversal.event_id);
    assert_eq!(alice[2]["event_id"], pending[1].event_id);
    let balance: f64 = alice.iter().map(|e| e["points"].as_f64().unwrap()).sum();
    assert_eq!(balance, 5.);
    assert_eq!(rt.store.member_balances().unwrap()["alice"], balance);
}

#[tokio::test]
async fn correction_waits_for_own_reversal_when_another_member_owns_g2() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = parked(&tmp.path().join("skipped.db"), &url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let pass = StagedProblemPass {
        desk: Some("D1".into()),
        receipt_key: "A".into(),
        task_id: "L-A".into(),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("alice:g2".into(), 0.5)]),
        frozen_request_body: Some(r#"{"members":[{"uid":101},{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into()), (102, "alice:g2".into())]),
        ..Default::default()
    };
    rt.store.stage_pass(&pass, 1.).unwrap();
    let posted = ReportOutcome::Posted {
        awards: vec![(101, 5), (102, 5)],
    };
    apply_report_result(&rt.store, "D1", "A", &posted, &Roster::new(), 10.).unwrap();
    let first = rt.settle_tick(&[], 11.).await.unwrap();
    assert_eq!(first["host_events_pushed"], 2);

    reverse(&rt.store, "D1", "A");
    let reversal = rt
        .store
        .unpushed_ledger_events()
        .unwrap()
        .into_iter()
        .find(|e| e.member_id == "alice")
        .unwrap();
    host.lock().unwrap().settlement_reject_keys.insert(
        reversal.idempotency_key.clone(),
        (StatusCode::FORBIDDEN, json!({"error": FORMER})),
    );
    apply_report_result(&rt.store, "D1", "A", &posted, &Roster::new(), 12.).unwrap();
    post(&rt.store, "D1", "B", "bob");
    let tick = rt.settle_tick(&[], 13.).await.unwrap();
    assert_eq!(tick["host_push_errors"], 1);
    assert_eq!(tick["host_events_pushed"], 3);
    let pending = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0], reversal);
    assert_eq!(pending[1].member_id, "alice");
    assert_eq!(pending[1].idempotency_key, "D1:A:settle:alice:g3");
    {
        let mut h = host.lock().unwrap();
        assert_eq!(h.settlement_attempts, 6);
        assert_eq!(
            h.settlement_events[3]["idempotency_key"],
            "D1:A:settle:alice:g2:g2"
        );
        assert_eq!(h.settlement_events[4]["member_id"], "bob");
        h.settlement_reject_keys.clear();
    }
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let recovered = rt.settle_tick(&[], 14.).await.unwrap();
    assert_eq!(recovered["host_push_errors"], 0);
    assert_eq!(recovered["host_events_pushed"], 2);
    assert!(rt.store.unpushed_ledger_events().unwrap().is_empty());
    let local = rt.store.member_balances().unwrap();
    let h = host.lock().unwrap();
    assert_eq!(h.settlement_events[5]["event_id"], reversal.event_id);
    assert_eq!(h.settlement_events[6]["event_id"], pending[1].event_id);
    for member in ["alice", "alice:g2"] {
        let balance: f64 = h
            .settlement_events
            .iter()
            .filter(|e| e["member_id"] == member)
            .map(|e| e["points"].as_f64().unwrap())
            .sum();
        assert_eq!(balance, 5., "{member}");
        assert_eq!(local[member], balance);
    }
}

#[tokio::test]
async fn membership_403_is_local_to_credit_or_reversal_and_retries_in_order() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(parked(&tmp.path().join("former.db"), &url)).unwrap();
    post(&rt.store, "D1", "A", "alice");
    reverse(&rt.store, "D1", "A");
    post(&rt.store, "D1", "B", "bob");
    let reject = (
        StatusCode::FORBIDDEN,
        json!({"error": FORMER, "message":"former member"}),
    );
    host.lock()
        .unwrap()
        .settlement_reject_keys
        .insert("D1:A:settle:alice".into(), reject.clone());
    let out = rt.settle_tick(&[], 11.).await.unwrap();
    assert_eq!(out["host_events_pushed"], 1);
    assert_eq!(out["host_push_errors"], 1);
    let pending = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[1].reversal_of.as_ref(), Some(&pending[0].event_id));
    {
        let mut h = host.lock().unwrap();
        assert_eq!(h.settlement_attempts, 2);
        assert_eq!(h.settlement_events[0]["member_id"], "bob");
        h.settlement_reject_keys.clear();
        h.settlement_reject_keys
            .insert(pending[1].idempotency_key.clone(), reject);
    }
    post(&rt.store, "D1", "C", "carol");
    let out = rt.settle_tick(&[], 12.).await.unwrap();
    assert_eq!(out["host_events_pushed"], 2);
    assert_eq!(out["host_push_errors"], 1);
    assert_eq!(rt.store.unpushed_ledger_events().unwrap(), pending[1..]);
    host.lock().unwrap().settlement_reject_keys.clear();
    assert_eq!(
        rt.settle_tick(&[], 13.).await.unwrap()["host_events_pushed"],
        1
    );
}

#[tokio::test]
async fn only_exact_bounded_membership_403_can_bypass_auth_stop() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(parked(&tmp.path().join("auth.db"), &url)).unwrap();
    let store = seed_pending_events(rt.store.path());
    let key = store.unpushed_ledger_events().unwrap()[0]
        .idempotency_key
        .clone();
    for (status, body) in [
        (StatusCode::UNAUTHORIZED, json!({"error":FORMER})),
        (
            StatusCode::FORBIDDEN,
            json!({"error":"forbidden","message":FORMER}),
        ),
        (
            StatusCode::FORBIDDEN,
            json!({"error":FORMER,"message":"x".repeat(4096)}),
        ),
        (
            StatusCode::FORBIDDEN,
            json!({"error":format!("{FORMER}_other")}),
        ),
        (StatusCode::FORBIDDEN, Value::Null),
    ] {
        let before = host.lock().unwrap().settlement_attempts;
        host.lock()
            .unwrap()
            .settlement_reject_keys
            .insert(key.clone(), (status, body));
        let out = rt.settle_tick(&[], 10.).await.unwrap();
        assert_eq!(out["host_events_pushed"], 0);
        assert_eq!(out["host_push_errors"], 1);
        assert_eq!(host.lock().unwrap().settlement_attempts, before + 1);
        assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    }
}
