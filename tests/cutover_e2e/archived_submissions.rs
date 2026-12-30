use super::*;

fn archive_bulk_terminal_submissions(rt: &mut AdapterRuntime, template_key: &str, count: u64) {
    let template = rt.adapter.submissions[template_key].clone();
    let base_ms = rt.adapter.updated_at_ms.max(10);
    for i in 1..=count {
        let mut sub = template.clone();
        let ts = base_ms + i;
        sub.project_id = format!("goldbach:L-bulk-{i}");
        sub.delivery_id = format!("del-bulk-{i}");
        sub.key = format!("goldbach:L-bulk-{i}|del-bulk-{i}|v1");
        sub.origin_event_id = format!("ev:del-bulk-{i}:1:delivery.accepted");
        if let Some(receipt) = sub.official_receipt.as_mut() {
            receipt.receipt_id = format!("R-bulk-{i}");
            receipt.observed_at_ms = ts;
        }
        sub.created_at_ms = ts;
        sub.updated_at_ms = ts;
        rt.adapter.submissions.insert(sub.key.clone(), sub);
    }
    rt.adapter.updated_at_ms = base_ms + count + 1;
    rt.adapter.persist(&rt.writer, &rt.config.db_path).unwrap();
}

#[tokio::test]
async fn archived_reconciled_work_is_not_flagged_as_congested() {
    let state = Arc::new(Mutex::new(MockHostState {
        works: vec![
            json!({
                "project_id": "goldbach",
                "work_id": "L-archived-ok",
                "kind": "theorem",
                "status": "ACCEPTED",
                "delivery_id": "del-archived-ok",
                "verification_status": "unverified"
            }),
            json!({
                "project_id": "goldbach",
                "work_id": "L-still-stalled",
                "kind": "theorem",
                "status": "ACCEPTED",
                "delivery_id": "del-still-stalled",
                "verification_status": "unverified"
            }),
        ],
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-archived-ok",
            "del-archived-ok",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(
        tmp.path().join("archived-congestion.sqlite3"),
        &host_url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-archived-ok".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let archived_key = rt.adapter.submissions.keys().next().unwrap().clone();
    // Confirm the staged pass so `L-archived-ok` becomes eligible for archival.
    let empty_roster = Roster::new();
    apply_report_result(
        &rt.store,
        "D1",
        "R-archived-ok",
        &ReportOutcome::NoCredit,
        &empty_roster,
        10.0,
    )
    .unwrap();
    archive_bulk_terminal_submissions(&mut rt, &archived_key, 520);
    assert!(!rt.adapter.submissions.contains_key(&archived_key));
    assert_eq!(rt.adapter.submissions.len(), 500);

    let s1 = rt.congestion_tick(100.0).await.unwrap();
    assert!(s1.records.is_empty());
    let s2 = rt.congestion_tick(200.0).await.unwrap();
    assert_eq!(s2.records.len(), 1);
    assert_eq!(s2.records[0].task_id, "L-still-stalled");
    assert_eq!(s2.records[0].recommended_action, "adapter-dispatch");
}

#[tokio::test]
async fn archived_submission_survives_auth_version_rotation_on_ingest() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-archived-auth",
            "del-archived-auth",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (host_url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(
        tmp.path().join("archived-auth-rotate.sqlite3"),
        &host_url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let bridge = MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "R-archived-auth".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.0),
        },
        QueryStatusOutcome::NotFound,
    );
    rt.reconcile_and_dispatch_tick(&bridge, 2).await.unwrap();
    let archived_key = rt.adapter.submissions.keys().next().unwrap().clone();
    let empty_roster = Roster::new();
    apply_report_result(
        &rt.store,
        "D1",
        "R-archived-auth",
        &ReportOutcome::NoCredit,
        &empty_roster,
        10.0,
    )
    .unwrap();
    archive_bulk_terminal_submissions(&mut rt, &archived_key, 520);
    assert!(!rt.adapter.submissions.contains_key(&archived_key));

    // Rotate authorization_version from 1 -> 2 on both parent project and track.
    let rotate_ms = rt.adapter.updated_at_ms + 10;
    for pid in ["goldbach", "goldbach:L-archived-auth"] {
        rt.adapter
            .authorize_project(
                &rt.writer,
                ProjectGrant {
                    project_id: pid.into(),
                    authorization_version: 2,
                    authorized: true,
                },
                rotate_ms,
            )
            .unwrap();
    }
    rt.adapter.persist(&rt.writer, &rt.config.db_path).unwrap();

    // Also add a fresh epoch-2 delivery alongside the archived epoch-1 delivery.
    state.lock().unwrap().deliveries.push(accepted_delivery(
        "goldbach",
        "L-after-rotate",
        "del-after-rotate",
        1,
        CRASH_CONTENT,
    ));

    // Re-ingesting the archived delivery must recover its epoch-1 grant from
    // `submissions_archive` instead of failing with `EventIdConflict`.
    let replay = rt.ingest_deliveries_tick(rotate_ms + 10).await.unwrap();
    assert_eq!(replay["ingested"], 1);
    let fresh = rt
        .adapter
        .submissions
        .values()
        .find(|s| s.delivery_id == "del-after-rotate")
        .unwrap();
    assert_eq!(fresh.authorization_version, 2);
}
