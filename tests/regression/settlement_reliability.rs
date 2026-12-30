use super::*;
use pm_goldbach_adapter::cutover_store::{CachedGap, CutoverStore};
use rusqlite::Connection;

fn parked(path: &std::path::Path, origin: &str) -> RuntimeConfig {
    let mut cfg = test_config(path.into(), origin, "http://127.0.0.1:1");
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    cfg
}

fn post(store: &CutoverStore, desk: &str, receipt: &str, member: &str) {
    let pass = StagedProblemPass {
        receipt_key: receipt.into(),
        task_id: format!("L-{receipt}"),
        desk: Some(desk.into()),
        ratio_vector: BTreeMap::from([(member.into(), 1.0)]),
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, member.into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.).unwrap();
    apply_report_result(
        store,
        desk,
        receipt,
        &ReportOutcome::Posted {
            awards: vec![(101, 5)],
        },
        &Roster::new(),
        10.,
    )
    .unwrap();
}

fn reverse(store: &CutoverStore, desk: &str, receipt: &str) {
    apply_report_result(
        store,
        desk,
        receipt,
        &ReportOutcome::Reversed,
        &Roster::new(),
        10.,
    )
    .unwrap();
}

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

fn add_work(rt: &AdapterRuntime, host: &Mutex<MockHostState>, desk: &str, work: &str) {
    host.lock().unwrap().deliveries.push(accepted_delivery(
        "goldbach",
        work,
        &format!("del-{work}"),
        1,
        EVEN_CONTENT,
    ));
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: desk.into(),
            listed: true,
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status":"open"}),
            updated_at: 1.,
        }])
        .unwrap();
}

fn shared_receipt() -> MockGatewayBridge {
    MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.),
        },
        QueryStatusOutcome::Found {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: Some(5.),
        },
    )
}

fn remove_checkpoint_desk(conn: &Connection) {
    let data: Vec<u8> = conn
        .query_row("SELECT data FROM checkpoint", [], |r| r.get(0))
        .unwrap();
    let mut checkpoint: Value = serde_json::from_slice(&data).unwrap();
    let sub = checkpoint["submissions"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    sub["official_receipt"]
        .as_object_mut()
        .unwrap()
        .remove("desk");
    conn.execute(
        "UPDATE checkpoint SET data=?1",
        [serde_json::to_vec(&checkpoint).unwrap()],
    )
    .unwrap();
}

#[tokio::test]
async fn legacy_checkpoint_submit_and_status_recovery_share_id_only_across_desks() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("desks.db");
    let mut cfg = parked(&db, &url);
    cfg.desks = vec!["goldbach".into(), "erdos".into()];
    cfg.goldbach_account = Some("team".into());
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, &host, "goldbach", "L-gold");
    let bridge = shared_receipt();
    rt.ingest_deliveries_tick(1).await.unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap()["sent"],
        1
    );
    drop(rt);

    // Recreate the pre-upgrade global primary key and desk-less checkpoint.
    let conn = Connection::open(&db).unwrap();
    remove_checkpoint_desk(&conn);
    conn.execute_batch("ALTER TABLE reconciled_receipts RENAME TO orig;
        CREATE TABLE reconciled_receipts(receipt_id TEXT PRIMARY KEY, submission_key TEXT NOT NULL,
            project_id TEXT NOT NULL, delivery_id TEXT NOT NULL, merge_version INTEGER NOT NULL, source_sha256 TEXT NOT NULL);
        INSERT INTO reconciled_receipts SELECT receipt_id,submission_key,project_id,delivery_id,merge_version,source_sha256 FROM orig;
        DROP TABLE orig;
        DROP INDEX idx_archive_receipt;
        ALTER TABLE submissions_archive DROP COLUMN desk;
        DROP TABLE settlement_target;").unwrap();
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.official_receipt.as_ref().unwrap().desk, "goldbach");

    add_work(&rt, &host, "erdos", "L-erdos");
    *bridge.submit_mode.lock().unwrap() = SubmitOutcome::OutcomeUnknown;
    rt.ingest_deliveries_tick(3).await.unwrap();
    rt.reconcile_and_dispatch_tick(&bridge, 4).await.unwrap();
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, 5).await.unwrap()["reconciled"],
        1
    );
    for (desk, run) in [("goldbach", 1), ("erdos", 2)] {
        assert_eq!(
            rt.store
                .load_staged_pass(desk, "local")
                .unwrap()
                .unwrap()
                .run_id,
            Some(run)
        );
    }
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM reconciled_receipts WHERE receipt_id='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
    assert!(conn
        .execute(
            "INSERT INTO reconciled_receipts VALUES('erdos','local','other','p','d',1,'sha')",
            []
        )
        .is_err());
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    add_work(&rt, &host, "erdos", "L-other");
    rt.ingest_deliveries_tick(6).await.unwrap();
    assert!(matches!(
        rt.reconcile_and_dispatch_tick(&shared_receipt(), 7).await,
        Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
    ));
    assert_eq!(rt.store.list_staged_passes().unwrap().len(), 2);
}

#[tokio::test]
async fn legacy_archive_backfills_only_unique_matching_work_and_reserves_unknown_ids() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    for (case, desks, allowed) in [
        ("other", vec!["erdos"], true),
        ("same", vec!["D1"], false),
        ("ambiguous", vec!["erdos", "another"], false),
        ("missing", vec![], false),
        ("wrong-work", vec!["erdos"], false),
    ] {
        host.lock().unwrap().deliveries.clear();
        let db = tmp.path().join(case);
        let cfg = parked(&db, &url);
        let store = CutoverStore::open(&db).unwrap();
        for desk in desks {
            store
                .stage_pass(
                    &StagedProblemPass {
                        receipt_key: "local".into(),
                        desk: Some(desk.into()),
                        task_id: if case == "wrong-work" {
                            "L-other"
                        } else {
                            "L-old"
                        }
                        .into(),
                        confirmed: true,
                        ..Default::default()
                    },
                    1.,
                )
                .unwrap();
        }
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE submissions_archive (
            key TEXT PRIMARY KEY, project_id TEXT, delivery_id TEXT, merge_version INTEGER,
            status TEXT, official_receipt_id TEXT, source_sha256 TEXT, data BLOB, archived_at_ms INTEGER);
            INSERT INTO submissions_archive VALUES('old','goldbach:L-old','old',1,'RECONCILED','local','digest',X'00',1);").unwrap();
        AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
        let mut rt = AdapterRuntime::open(cfg).unwrap();
        add_work(&rt, &host, "goldbach", "L-new");
        rt.ingest_deliveries_tick(2).await.unwrap();
        let result = rt.reconcile_and_dispatch_tick(&shared_receipt(), 3).await;
        if allowed {
            assert_eq!(result.unwrap()["sent"], 1);
        } else {
            assert!(
                matches!(
                    result,
                    Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
                ),
                "{case}: {result:?}"
            );
        }
    }
}

async fn checkpoint_without_owners(cfg: &RuntimeConfig, host: &Mutex<MockHostState>) -> Connection {
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, host, "goldbach", "L-old");
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: None,
        },
        QueryStatusOutcome::Unavailable,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    drop(rt);

    // Before ownership tables existed, only the checkpoint linked the receipt
    // to a submission. The staged pass supplies the historical desk.
    let conn = Connection::open(&cfg.db_path).unwrap();
    remove_checkpoint_desk(&conn);
    conn.execute_batch(
        "DROP TABLE reconciled_receipts;
         DROP TABLE submissions_archive;
         DROP TABLE settlement_target;",
    )
    .unwrap();
    conn
}

#[tokio::test]
async fn pre_ownership_checkpoint_recovers_missing_metadata_after_binding() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("checkpoint-only.db");
    let cfg = parked(&db, &url);
    let conn = checkpoint_without_owners(&cfg, &host).await;
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let owner: String = conn
        .query_row(
            "SELECT submission_key FROM reconciled_receipts WHERE desk='D1' AND receipt_id='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let recovered = shared_receipt();
    rt.reconcile_and_dispatch_tick(&recovered, 3).await.unwrap();
    assert_eq!(recovered.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(recovered.query_calls.load(Ordering::SeqCst), 1);
    let pass = rt.store.load_staged_pass("D1", "local").unwrap().unwrap();
    assert_eq!(pass.total_points, Some(5.));
    assert_eq!(owner, rt.adapter.submissions.values().next().unwrap().key);
}

#[tokio::test]
async fn pre_ownership_staged_receipt_cannot_be_claimed_by_a_new_submission() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("orphan.db");
    let cfg = parked(&db, &url);
    let store = CutoverStore::open(&db).unwrap();
    let old = StagedProblemPass {
        desk: Some("D1".into()),
        receipt_key: "local".into(),
        task_id: "L-old".into(),
        ..Default::default()
    };
    store.stage_pass(&old, 1.).unwrap();
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, &host, "goldbach", "L-new");
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = shared_receipt();
    // Both the synchronous response and authoritative recovery must fail closed.
    for ts in [2, 3] {
        let result = rt.reconcile_and_dispatch_tick(&bridge, ts).await;
        assert!(
            matches!(
                result,
                Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
            ),
            "{result:?}"
        );
        rt = AdapterRuntime::open(cfg.clone()).unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_ne!(sub.status, SubmissionStatus::Reconciled);
        assert!(sub.official_receipt.is_none());
        assert_eq!(store.list_staged_passes().unwrap(), vec![old.clone()]);
        let count: i64 = Connection::open(&db)
            .unwrap()
            .query_row("SELECT count(*) FROM reconciled_receipts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ambiguous_checkpoint_receipt_remains_reserved_without_metadata_queries() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = parked(&tmp.path().join("ambiguous.db"), &url);
    let conn = checkpoint_without_owners(&cfg, &host).await;
    let store = CutoverStore::open(&cfg.db_path).unwrap();
    let mut pass = store.load_staged_pass("D1", "local").unwrap().unwrap();
    pass.desk = Some("D2".into());
    store.stage_pass(&pass, 2.).unwrap();
    AdapterRuntime::bind_legacy_settlements(&cfg, &url, "goldbach").unwrap();
    let desk: String = conn
        .query_row(
            "SELECT desk FROM reconciled_receipts WHERE receipt_id='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(desk.is_empty());
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge = shared_receipt();
    rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    assert!(store
        .list_staged_passes()
        .unwrap()
        .iter()
        .all(|p| p.total_points.is_none()));
}

#[tokio::test]
async fn same_task_replay_requires_preexisting_submission_owner_and_preserves_pass() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _stop) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("replay.db");
    let cfg = parked(&db, &url);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    add_work(&rt, &host, "goldbach", "L-same");
    rt.ingest_deliveries_tick(1).await.unwrap();
    let original = StagedProblemPass {
        task_id: "L-same".into(),
        desk: Some("D1".into()),
        receipt_key: "local".into(),
        captured_at: 7.,
        run_id: Some(2),
        version: Some(1),
        total_points: Some(5.),
        ..Default::default()
    };
    rt.store.stage_pass(&original, 7.).unwrap();
    let bridge = shared_receipt();
    assert!(matches!(
        rt.reconcile_and_dispatch_tick(&bridge, 2).await,
        Err(RuntimeError::Adapter(AdapterError::ReceiptConflict(_)))
    ));
    // Restore the historical mapping and retry via authoritative status.
    let sub = rt.adapter.submissions.values().next().unwrap();
    Connection::open(&db)
        .unwrap()
        .execute(
            "INSERT INTO reconciled_receipts
         (desk,receipt_id,submission_key,project_id,delivery_id,merge_version,source_sha256)
         VALUES ('D1','local',?1,?2,?3,?4,?5)",
            rusqlite::params![
                sub.key,
                sub.project_id,
                sub.delivery_id,
                sub.merge_version,
                sub.source_sha256
            ],
        )
        .unwrap();
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let result = rt.reconcile_and_dispatch_tick(&bridge, 3).await.unwrap();
    assert_eq!(result["reconciled"], 1);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rt.store.list_staged_passes().unwrap(), vec![original]);
}
