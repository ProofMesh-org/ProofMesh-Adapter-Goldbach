use super::*;

#[tokio::test]
async fn accepted_intents_require_current_root_and_stable_delivery_binding() {
    let content = "theorem bound : True := trivial";
    let mut expired = accepted_delivery("goldbach", "L-expired", "del-expired", 1, content);
    expired["is_current"] = json!(false);
    let non_root = accepted_delivery("goldbach", "L-non-root", "del-non-root", 1, content);
    let mut unknown = accepted_delivery("goldbach", "L-missing", "del-missing", 1, content);
    unknown.as_object_mut().unwrap().remove("is_current");
    let mut state = MockHostState {
        deliveries: vec![expired, non_root, unknown],
        ..Default::default()
    };
    let mut work = current_work(&state, "goldbach", "L-non-root");
    work["spec"]["task_id"] = json!("L-other-root");
    state.work_overrides.insert("L-non-root".into(), work);
    let host_state = Arc::new(Mutex::new(state));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("stale-accepted.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();
    let stale = rt.ingest_deliveries_tick(1_000).await.unwrap();
    assert_eq!(stale["ingested"], 0);
    assert!(rt.adapter.submissions.is_empty());

    host_state.lock().unwrap().deliveries = vec![accepted_delivery(
        "goldbach",
        "L-bound",
        "del-bound",
        1,
        content,
    )];
    let ingested = rt.ingest_deliveries_tick(2_000).await.unwrap();
    assert_eq!(ingested["ingested"], 1);
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    host_state.lock().unwrap().work_overrides.insert(
        "L-bound".into(),
        json!({
            "project_id":"goldbach", "work_id":"L-bound", "work_version":2,
            "delivery_id":"del-replaced", "status":"ACCEPTED", "spec":{"task_id":"L-bound"}
        }),
    );
    assert_eq!(ingested["rechecked"], 1);
    drop(rt);
    let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let blocked = rt
        .reconcile_and_dispatch_tick(&bridge, 3_000)
        .await
        .unwrap();
    assert_eq!(blocked["deferred"], 1);
    assert_eq!(blocked["sent"], 0);
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert!(rt.adapter.submissions.values().all(|s| s.attempts == 0));
}

#[tokio::test]
async fn auto_verified_work_waits_for_proof_and_respects_parent_revocation() {
    let mut delivery = accepted_delivery("goldbach", "L-proof", "del-proof", 1, EVEN_CONTENT);
    delivery["verification_status"] = json!("unverified");
    let mut state = MockHostState {
        deliveries: vec![delivery],
        ..Default::default()
    };
    let mut work = current_work(&state, "goldbach", "L-proof");
    work["manifest"]["delivery_kinds"]["theorem"] = json!({"auto_verify_capability":"lean4:l1"});
    work["verification_status"] = json!("unverified");
    state.work_overrides.insert("L-proof".into(), work);
    let host_state = Arc::new(Mutex::new(state));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut rt = AdapterRuntime::open(test_config(
        tmp.path().join("proof.db"),
        &host_url,
        "http://127.0.0.1:1",
    ))
    .unwrap();
    let tick = rt.ingest_deliveries_tick(1_000).await.unwrap();
    assert_eq!(tick["ingested"], 1);
    assert_eq!(tick["rechecked"], 0);
    host_state.lock().unwrap().deliveries[0]["verification_status"] = json!("verified");
    assert_eq!(
        rt.ingest_deliveries_tick(2_000).await.unwrap()["rechecked"],
        0
    );
    host_state
        .lock()
        .unwrap()
        .work_overrides
        .get_mut("L-proof")
        .unwrap()["verification_status"] = json!("verified");
    assert_eq!(
        rt.ingest_deliveries_tick(3_000).await.unwrap()["rechecked"],
        1
    );

    // The per-work track is still granted. A dispatch-only tick must consult
    // the current parent grant even without another ingest pass.
    let now = rt.adapter.updated_at_ms + 1;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: false,
            },
            now,
        )
        .unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::OutcomeUnknown,
        QueryStatusOutcome::Unavailable,
    );
    assert_eq!(
        rt.reconcile_and_dispatch_tick(&bridge, now + 1)
            .await
            .unwrap()["deferred"],
        1
    );
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rt.adapter.submissions.values().next().unwrap().attempts, 0);

    // A new grant must neither rewrite the old event fingerprint nor revive
    // a submission that was authorized in the previous grant epoch.
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: true,
            },
            now + 2,
        )
        .unwrap();
    let replay = rt.ingest_deliveries_tick(now + 3).await.unwrap();
    assert_eq!(replay["ingested"], 0);
    rt.reconcile_and_dispatch_tick(&bridge, now + 4)
        .await
        .unwrap();
    assert_eq!(bridge.submit_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn invalid_delivery_detail_binding_never_consumes_a_submit_attempt() {
    let content = "theorem detail_bound : True := trivial";
    for (case, replacement) in [
        ("content", json!("theorem altered : True := trivial")),
        ("delivery_id", json!("del-other")),
        ("project_id", json!("other-project")),
        ("work_id", json!("L-unrelated")),
        ("version", json!(2)),
        ("review_status", json!("needs_revision")),
    ] {
        let accepted = accepted_delivery("goldbach", "L-detail", "del-detail", 1, content);
        let mut detail = accepted.clone();
        detail[case] = replacement;
        let host_state = Arc::new(Mutex::new(MockHostState {
            deliveries: vec![accepted],
            delivery_overrides: HashMap::from([("del-detail".into(), detail)]),
            ..Default::default()
        }));
        let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
        let (host_url, _h) = spawn_router(mock_host_router(host_state)).await;
        let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join(format!("detail-{case}.sqlite3"));
        let mut rt = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
        let tick = rt.ingest_deliveries_tick(1_000).await.unwrap();
        assert_eq!(tick["ingested"], 1);
        assert_eq!(tick["rechecked"], 0, "invalid detail passed for {case}");
        let bridge = MockGatewayBridge::new(
            SubmitOutcome::OutcomeUnknown,
            QueryStatusOutcome::Unavailable,
        );
        let result = rt
            .reconcile_and_dispatch_tick(&bridge, 2_000)
            .await
            .unwrap();
        assert_eq!(result["sent"], 0, "invalid detail passed for {case}");
        assert_eq!(
            bridge.submit_calls.load(Ordering::SeqCst),
            0,
            "submit called for {case}"
        );
        assert!(
            rt.adapter.submissions.values().all(|s| s.attempts == 0),
            "attempt consumed for {case}"
        );
    }
}

#[tokio::test]
async fn multi_gap_deliveries_at_version_one_do_not_collide_and_require_review_status() {
    let host_state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![
            // Legacy `"status": "accepted"` WITHOUT `"review_status"` must be ignored.
            json!({
                "project_id": "goldbach",
                "delivery_id": "del-legacy-ignored",
                "work_id": "L-legacy",
                "version": 1,
                "status": "accepted",
                "evidence_level": "l2_merged",
                "content_sha256": content_digest("theorem legacy : True := trivial"),
                "content": "theorem legacy : True := trivial"
            }),
            // Two distinct gaps at version=1 in the SAME project must BOTH ingest & recheck cleanly.
            json!({
                "project_id": "goldbach",
                "delivery_id": "del-a-1", "kind": "theorem",
                "work_id": "L-gap-alpha",
                "version": 1,
                "review_status": "accepted",
                "evidence_level": "l2_merged",
                "content_sha256": content_digest("theorem alpha : True := trivial"),
                "is_current": true,
                "content": "theorem alpha : True := trivial"
            }),
            json!({
                "project_id": "goldbach",
                "delivery_id": "del-b-1", "kind": "theorem",
                "work_id": "L-gap-beta",
                "version": 1,
                "review_status": "accepted",
                "evidence_level": "l2_merged",
                "content_sha256": content_digest("theorem beta : True := trivial"),
                "is_current": true,
                "content": "theorem beta : True := trivial"
            }),
        ],
        ..Default::default()
    }));
    let gb_state = Arc::new(Mutex::new(MockGoldbachState::default()));
    let (host_url, _h) = spawn_router(mock_host_router(host_state.clone())).await;
    let (site_url, _g) = spawn_router(mock_goldbach_router(gb_state)).await;

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("multigap.sqlite3");
    let mut rt = AdapterRuntime::open(test_config(db_path.clone(), &host_url, &site_url)).unwrap();

    let t0 = rt.adapter.updated_at_ms + 1_000;
    let res = rt.ingest_deliveries_tick(t0).await.unwrap();
    assert_eq!(res["ingested"], 2);
    assert_eq!(res["rechecked"], 2);
    assert_eq!(rt.adapter.submissions.len(), 2);
    assert!(rt
        .adapter
        .submissions
        .values()
        .all(|s| s.status == SubmissionStatus::Pending));

    // Version 2 of L-gap-alpha supersedes ONLY L-gap-alpha v1, leaving L-gap-beta Pending!
    host_state.lock().unwrap().deliveries.push(json!({
        "project_id": "goldbach",
        "delivery_id": "del-a-2", "kind": "theorem",
        "work_id": "L-gap-alpha",
        "version": 2,
        "review_status": "accepted",
        "evidence_level": "l2_merged",
        "content_sha256": content_digest("theorem alpha_v2 : True := trivial"),
        "is_current": true,
        "content": "theorem alpha_v2 : True := trivial"
    }));
    let res2 = rt.ingest_deliveries_tick(t0 + 1_000).await.unwrap();
    assert_eq!(res2["ingested"], 1);
    assert_eq!(res2["rechecked"], 1);
    let statuses: BTreeMap<String, SubmissionStatus> = rt
        .adapter
        .submissions
        .values()
        .map(|s| (s.delivery_id.clone(), s.status))
        .collect();
    assert_eq!(statuses["del-a-1"], SubmissionStatus::Superseded);
    assert_eq!(statuses["del-a-2"], SubmissionStatus::Pending);
    assert_eq!(statuses["del-b-1"], SubmissionStatus::Pending);

    // Self-healing test: even if `ingested_events` is wiped, `event_position` falls back to `receipts`
    // and re-polling does NOT wedge with EventIdConflict!
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute("DELETE FROM ingested_events", []).unwrap();
    drop(conn);
    let mut rt_reloaded = AdapterRuntime::open(test_config(db_path, &host_url, &site_url)).unwrap();
    let res3 = rt_reloaded
        .ingest_deliveries_tick(t0 + 2_000)
        .await
        .unwrap();
    assert_eq!(res3["ingested"], 0);
    assert_eq!(res3["rechecked"], 0);
}
