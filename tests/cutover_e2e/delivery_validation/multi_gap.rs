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
