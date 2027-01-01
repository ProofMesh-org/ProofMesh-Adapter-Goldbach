fn content_digest(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

fn revision_delivery(work: &str, version: u64, class: Option<&str>) -> Value {
    json!({
        "project_id": "goldbach",
        "delivery_id": format!("del-{work}-{version}"),
        "work_id": work,
        "version": version,
        "bench_id": "lean4",
        "manifest_version": "0.1.0",
        "kind": "theorem",
        "author_id": "alice",
        "review_status": "needs_revision",
        "review_failure_class": class,
        "evidence_level": "l1_draft",
        "content_sha256": content_digest("draft"),
        "is_current": false,
        "verification_status": "unverified"
    })
}

fn accepted_delivery(
    project: &str,
    work: &str,
    delivery: &str,
    version: u64,
    content: &str,
) -> Value {
    json!({
        "project_id": project,
        "work_id": work,
        "delivery_id": delivery,
        "kind": "theorem",
        "version": version,
        "review_status": "accepted",
        "evidence_level": "l2_merged",
        "content_sha256": content_digest(content),
        "is_current": true,
        "content": content
    })
}

fn current_work(state: &MockHostState, project: &str, work: &str) -> Value {
    if let Some(override_value) = state.work_overrides.get(work) {
        return override_value.clone();
    }
    let delivery =
        state.deliveries.iter().rev().find(|d| {
            d["project_id"] == project && d["work_id"] == work && d["is_current"] == true
        });
    let version = delivery.and_then(|d| d["version"].as_u64()).unwrap_or(1);
    let delivery_id = delivery.and_then(|d| d["delivery_id"].as_str());
    json!({
        "project_id": project,
        "work_id": work,
        "work_version": version,
        "enabled": true, "lease_epoch": 1, "manifest_version":"0.1.0",
        "delivery_id": delivery_id,
        "status": "ACCEPTED",
        "bench_id": "lean4",
        "kind": "theorem",
        "manifest": {"delivery_kinds": {"theorem": {}}},
        "spec": {"task_id": work}
    })
}

async fn spawn_router(app: Router) -> (String, oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    (format!("http://{addr}"), tx)
}

fn test_config(db_path: std::path::PathBuf, host_url: &str, site_url: &str) -> RuntimeConfig {
    RuntimeConfig {
        db_path,
        proofmesh_base_url: Url::parse(host_url).unwrap(),
        proofmesh_token: Some(HOST_TOKEN.into()),
        settlement_token: None,
        settlement_sink_url: Some(
            Url::parse(&format!("{host_url}/api/v4/projects/goldbach/settlements")).unwrap(),
        ),
        goldbach_site: Url::parse(site_url).unwrap(),
        goldbach_token: None, // Explicitly unset: must NOT receive HOST_TOKEN!
        goldbach_cli: None,
        gateway_state_dir: None,
        report_secret: Some(REPORT_SECRET.to_vec()),
        report_signer_uid: Some(SIGNER_UID),
        project_id: "goldbach".into(),
        bench_id: "lean4".into(),
        manifest_version: "0.1.0".into(),
        work_kind: "theorem".into(),
        desk: "D1".into(),
        desks: vec!["goldbach".into()],
        goldbach_account: None,
        max_list_pages: pm_goldbach_adapter::config::DEFAULT_MAX_LIST_PAGES,
        writer_id: "adapter-1".into(),
        writer_epoch: 1,
        full_sync_interval_secs: 300.,
        priority_sync_interval_secs: 15.,
        v4_static_mirror: true,
        import_max: 25,
        import_min_points: 1,
        daemon_interval_secs: 15,
        congestion_threshold_secs: 60.,
        breaker_false_threshold: 10,
        breaker_lease_threshold: 5,
        breaker_auto_pause: true,
    }
}

#[track_caller]
fn assert_fenced<T>(result: Result<T, RuntimeError>) {
    assert!(matches!(
        result,
        Err(RuntimeError::Adapter(AdapterError::Fenced))
    ));
}

fn seed_pending_events(
    db_path: &std::path::Path,
) -> pm_goldbach_adapter::cutover_store::CutoverStore {
    // Seed local SQLite ledger with 2 unpushed settlement events.
    let store = pm_goldbach_adapter::cutover_store::CutoverStore::open(db_path).unwrap();
    let roster: Roster = BTreeMap::from([
        ("alice".into(), (101, "alice-gh".into())),
        ("bob".into(), (102, "bob-gh".into())),
    ]);
    let pass = StagedProblemPass {
        receipt_key: "R-parked".into(),
        task_id: "L-parked".into(),
        desk: Some("D1".into()),
        ratio_vector: BTreeMap::from([("alice".into(), 0.5), ("bob".into(), 0.5)]),
        captured_at: 10.0,
        frozen_request_body: Some(r#"{"members":[{"uid":101},{"uid":102}]}"#.into()),
        frozen_uid_members: Some(vec![(101, "alice".into()), (102, "bob".into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 10.0).unwrap();
    apply_report_result(
        &store,
        "D1",
        "R-parked",
        &ReportOutcome::Posted {
            awards: vec![(101, 6), (102, 4)],
        },
        &roster,
        20.0,
    )
    .unwrap();
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);

    store
}
