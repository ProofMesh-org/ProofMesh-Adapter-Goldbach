use super::*;
use rusqlite::{params, Connection};

const RETAINED: usize = 2048;

#[tokio::test]
async fn restart_recovery_and_signed_tick_skip_confirmed_bodies_and_visit_each_key_once() {
    let tmp = tempfile::tempdir().unwrap();
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let site = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (url, _host) = spawn_router(mock_host_router(host)).await;
    let (site_url, _site) = spawn_router(mock_goldbach_router(site.clone())).await;
    let cfg = test_config(tmp.path().join("passes.db"), &url, &site_url);
    let rt = AdapterRuntime::open(cfg.clone()).unwrap();
    rt.store
        .save_roster(&BTreeMap::from([(
            "alice".into(),
            (101, "alice-gh".into()),
        )]))
        .unwrap();

    let template = StagedProblemPass {
        desk: Some("D1".into()),
        task_id: "L-pass".into(),
        gap: Some("L-pass".into()),
        run_id: Some(1),
        version: Some(1),
        total_points: Some(5.0),
        ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
        ..Default::default()
    };
    let history = StagedProblemPass {
        confirmed: true,
        reported: true,
        frozen_request_body: Some(json!({"padding":"x".repeat(16 * 1024)}).to_string()),
        ..template.clone()
    };
    let db = Connection::open(&cfg.db_path).unwrap();
    db.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
         INSERT INTO staged_passes(desk,receipt_key,task_id,data_json,updated_at)
         SELECT 'D1','old'||i,'L-pass',json_set(?2,'$.receipt_key','old'||i),i%3 FROM n",
        params![RETAINED, serde_json::to_string(&history).unwrap()],
    )
    .unwrap();
    // Valid SQL JSON but deliberately not decodable as a pass. Neither the
    // historical scan nor a recheck of the other desk may parse this row.
    db.execute_batch(
        r#"INSERT INTO staged_passes VALUES('D1','shared','L-pass','{"confirmed":true}',1,1)"#,
    )
    .unwrap();
    let mut expected = Vec::new();
    for i in (0..131).rev() {
        let key = format!("R{i:03}");
        let pass = StagedProblemPass {
            receipt_key: key.clone(),
            ..template.clone()
        };
        rt.store.stage_pass(&pass, (i % 3) as f64).unwrap();
        expected.push((i % 3, "D1", key));
    }
    let recheck = StagedProblemPass {
        desk: Some("D2".into()),
        receipt_key: "shared".into(),
        confirmed: true,
        reported: true,
        ..template.clone()
    };
    rt.store.stage_pass(&recheck, 1.).unwrap();
    expected.push((1, "D2", "shared".to_owned()));
    expected.sort();
    for (key, stuck, reported) in [
        ("approval", false, false),
        ("stuck", true, false),
        ("sent", false, true),
    ] {
        let pass = StagedProblemPass {
            receipt_key: key.into(),
            ratio_vector: BTreeMap::new(),
            captured_at: 5.,
            report_stuck: stuck,
            reported,
            ..template.clone()
        };
        rt.store.stage_pass(&pass, 5.).unwrap();
    }
    drop(db);
    drop(rt);

    let status = AdapterRuntime::status_readonly(&cfg).unwrap();
    assert_eq!(status["staged_passes"], RETAINED + 136);
    assert_eq!(status["unreportable_passes"], 1);
    assert_eq!(
        status["pending_roster_batches"],
        json!([{"desk":"D1","receipt_key":"approval","captured_at":5.0}])
    );
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    let bridge =
        MockGatewayBridge::new(SubmitOutcome::OutcomeUnknown, QueryStatusOutcome::NotFound);
    rt.reconcile_and_dispatch_tick(&bridge, 1000).await.unwrap();
    assert_eq!(bridge.query_calls.load(Ordering::SeqCst), 0);
    let tick = rt
        .settle_tick(
            &[
                ("D2", "shared"),
                ("D2", "shared"),
                ("D1", "R011"),
                ("D1", "missing"),
            ],
            100.,
        )
        .await
        .unwrap();
    assert_eq!(tick["pending"], expected.len());
    assert_eq!(tick["errors"], 0);
    assert_eq!(tick["pending_roster_approvals"], 1);
    assert_eq!(tick["unreportable_passes"], 1);
    let site = site.lock().unwrap();
    assert_eq!(site.distribution_calls, expected.len());
    for (body, (_, desk, key)) in site.distribution_bodies.iter().zip(expected) {
        assert_eq!(body["desk"], desk);
        assert_eq!(body["submission_id"], key);
    }
}

#[tokio::test]
async fn rejected_parent_blocks_only_its_later_page_reversal_until_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _host) = spawn_router(mock_host_router(host.clone())).await;
    let mut cfg = test_config(tmp.path().join("events.db"), &url, "http://127.0.0.1:1");
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    // Parents and reversals span multiple pages. Reversal clocks predate
    // every credit and the former member's credit ends the first page.
    Connection::open(&cfg.db_path)
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<130)
         INSERT INTO score_ledger_events
         SELECT 'p'||i,'problem_pass','member'||i,'s',5,NULL,'credit'||i,20,NULL FROM n;
         INSERT INTO score_ledger_events
         SELECT 'r'||event_id,'reversal',member_id,'s',-5,event_id,'reverse'||event_id,10,NULL
         FROM score_ledger_events WHERE source='problem_pass' ORDER BY rowid;",
        )
        .unwrap();
    let single_pass = rt.store.unpushed_ledger_events().unwrap();
    host.lock().unwrap().settlement_reject_keys.insert(
        "credit64".into(),
        (
            StatusCode::FORBIDDEN,
            json!({"error":"settlement_member_not_in_project"}),
        ),
    );
    let tick = rt.settle_tick(&[], 30.).await.unwrap();
    assert_eq!(tick["host_events_pushed"], 258);
    assert_eq!(tick["host_push_errors"], 1);
    let status = rt.status_summary().unwrap();
    assert_eq!(status["ledger_events"], single_pass.len());
    assert_eq!(status["unpushed_ledger_events"], 2);
    {
        let mut h = host.lock().unwrap();
        assert_eq!(h.settlement_attempts, 259);
        let expected: Vec<_> = single_pass
            .iter()
            .filter(|e| e.member_id != "member64")
            .map(|e| e.event_id.as_str())
            .collect();
        let sent: Vec<_> = h
            .settlement_events
            .iter()
            .map(|e| e["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(sent, expected);
        h.settlement_reject_keys.clear();
    }
    drop(rt);
    let mut rt = AdapterRuntime::open(cfg.clone()).unwrap();
    assert_eq!(
        rt.settle_tick(&[], 31.).await.unwrap()["host_events_pushed"],
        2
    );
    assert_eq!(
        AdapterRuntime::status_readonly(&cfg).unwrap()["unpushed_ledger_events"],
        0
    );
    let h = host.lock().unwrap();
    assert_eq!(h.settlement_events[258]["event_id"], "p64");
    assert_eq!(h.settlement_events[259]["reversal_of"], "p64");
}
