use super::*;

#[tokio::test]
async fn pending_events_stay_with_original_host_and_project_even_without_a_signer() {
    let a = Arc::new(Mutex::new(MockHostState::default()));
    let b = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _sa) = spawn_router(mock_host_router(a.clone())).await;
    let (other, _sb) = spawn_router(mock_host_router(b.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("origin.db");
    let mut cfg = parked(&db, &url);
    cfg.settlement_sink_url = None;
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let store = seed_pending_events(&db);
    let mut project = parked(&db, &url);
    project.project_id = "other".into();
    project.settlement_sink_url =
        Some(Url::parse(&format!("{url}/api/v4/projects/other/settlements")).unwrap());
    for wrong in [project, parked(&db, &other)] {
        let err = AdapterRuntime::open(wrong.clone()).err().unwrap();
        assert!(err.to_string().contains("settlement database belongs to"));
        rt.config = wrong;
        assert!(rt.settle_tick(&[], 21.).await.is_err());
    }
    assert!(AdapterRuntime::bind_legacy_settlements(&rt.config, &other, "goldbach").is_err());
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    assert_eq!(b.lock().unwrap().requests, 0);
    assert_eq!(a.lock().unwrap().requests, 0);
    let mut recovered = AdapterRuntime::open(parked(&db, &url)).unwrap();
    assert_eq!(
        recovered.settle_tick(&[], 22.).await.unwrap()["host_events_pushed"],
        2
    );
    assert_eq!(a.lock().unwrap().settlement_events.len(), 2);
}

#[tokio::test]
async fn unscoped_history_requires_explicit_local_binding_before_drain() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("legacy.db");
    let cfg = parked(&db, &url);
    let store = seed_pending_events(&db);
    let err = AdapterRuntime::open(cfg.clone()).err().unwrap();
    assert!(err.to_string().contains("settle --bind-legacy"));
    assert!(AdapterRuntime::bind_legacy_settlements(&cfg, &url, "wrong").is_err());
    assert!(
        AdapterRuntime::bind_legacy_settlements(&cfg, "http://127.0.0.1:2", "goldbach").is_err()
    );
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"))
        .env_clear()
        .env("PROOFMESH_BASE_URL", &url)
        .env("PROOFMESH_PROJECT_ID", "goldbach")
        .env("PROOFMESH_ADAPTER_DB_PATH", &db)
        .args(["settle", "--bind-legacy", &url, "goldbach"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(host.lock().unwrap().requests, 0);
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    assert_eq!(
        rt.settle_tick(&[], 21.).await.unwrap()["host_events_pushed"],
        2
    );
}

#[tokio::test]
async fn wire_limits_preserve_full_local_generations_and_exact_retry_ack() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = parked(&tmp.path().join("wire.db"), &url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let desk = "d".repeat(15);
    let receipt = "r".repeat(200);
    let member = "m".repeat(32);
    post(&rt.store, &desk, &receipt, &member);
    reverse(&rt.store, &desk, &receipt);
    let base = format!("{desk}:{receipt}:settle:{member}");
    assert_eq!(base.len(), 256);
    assert_eq!(
        rt.settle_tick(&[], 20.).await.unwrap()["host_events_pushed"],
        2
    );
    assert_eq!(
        host.lock().unwrap().settlement_events[0]["idempotency_key"],
        base
    );
    post(&rt.store, &desk, &receipt, &member);
    let correction = rt.store.unpushed_ledger_events().unwrap().remove(0);
    assert_eq!(correction.idempotency_key, format!("{base}:g2"));
    host.lock().unwrap().settlement_reply = Some((
        StatusCode::OK,
        json!({
            "event_id":correction.event_id,"idempotency_key":correction.idempotency_key,"deduplicated":false
        }),
    ));
    assert_eq!(
        rt.settle_tick(&[], 21.).await.unwrap()["host_push_errors"],
        1
    );
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    assert_eq!(
        rt.settle_tick(&[], 22.).await.unwrap()["host_events_pushed"],
        1
    );
    {
        let h = host.lock().unwrap();
        assert_eq!(h.settlement_events.len(), 3);
        assert_eq!(
            h.settlement_events[2]["idempotency_key"],
            format!("sha256:{}", content_digest(&correction.idempotency_key))
        );
        assert_eq!(h.settlement_events[2]["subject"], correction.subject);
    }
    reverse(&rt.store, &desk, &receipt);
    post(&rt.store, &desk, &receipt, &member);
    let more = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(more[0].reversal_of.as_ref(), Some(&correction.event_id));
    assert_eq!(more[1].idempotency_key, format!("{base}:g3"));
    // The g1 reversal is acknowledged. Only the full local g2 key resolves
    // the outstanding reversal that must block g3, even though Host saw a hash.
    host.lock().unwrap().settlement_reject_keys.insert(
        more[0].idempotency_key.clone(),
        (StatusCode::UNPROCESSABLE_ENTITY, json!({})),
    );
    let blocked = rt.settle_tick(&[], 22.5).await.unwrap();
    assert_eq!(blocked["host_push_errors"], 1);
    assert_eq!(blocked["host_events_pushed"], 0);
    assert_eq!(rt.store.unpushed_ledger_events().unwrap(), more);
    host.lock().unwrap().settlement_reject_keys.clear();
    // UTF-8 byte lengths matter. The reversal has a short key and a long subject.
    for length in [55, 56] {
        let desk = "s".repeat(length);
        let receipt = "é".repeat(100);
        post(&rt.store, &desk, &receipt, &member);
        reverse(&rt.store, &desk, &receipt);
    }
    let local = rt.store.unpushed_ledger_events().unwrap();
    assert_eq!(
        rt.settle_tick(&[], 23.).await.unwrap()["host_events_pushed"],
        local.len()
    );
    let h = host.lock().unwrap();
    for (event, wire) in local.iter().zip(&h.settlement_events[3..]) {
        for (field, value) in [
            ("idempotency_key", &event.idempotency_key),
            ("subject", &event.subject),
        ] {
            let expected = if value.len() <= 256 {
                value.clone()
            } else {
                format!("sha256:{}", content_digest(value))
            };
            assert_eq!(wire[field], expected);
        }
    }
}
