use super::*;

#[tokio::test]
async fn rotation_before_recheck_persists_pause_without_rebinding() {
    let mut delivery = accepted_delivery("goldbach", "L-epoch", "del-epoch", 1, EVEN_CONTENT);
    delivery["content"] = json!("");
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![delivery],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("rotation.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    assert_eq!(
        rt.adapter.submissions.values().next().unwrap().status,
        SubmissionStatus::AwaitingRecheck
    );
    state.lock().unwrap().deliveries[0]["content"] = json!(EVEN_CONTENT);
    let now = rt.adapter.updated_at_ms + 1;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 2,
                authorized: true,
            },
            now,
        )
        .unwrap();
    rt.ingest_deliveries_tick(now + 1).await.unwrap();
    drop(rt);
    let mut rt = AdapterRuntime::open(config).unwrap();
    let sub = rt.adapter.submissions.values().next().unwrap();
    assert_eq!(sub.status, SubmissionStatus::Paused);
    assert_eq!(sub.authorization_version, 1);
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: "goldbach".into(),
                authorization_version: 1,
                authorized: true,
            },
            now + 2,
        )
        .unwrap();
    assert_eq!(
        rt.ingest_deliveries_tick(now + 3).await.unwrap()["rechecked"],
        1
    );
}

#[tokio::test]
async fn same_version_reauthorization_resumes_unchanged_track_after_restart() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-resume",
            "del-resume",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(tmp.path().join("resume.db"), &url, "http://127.0.0.1:1");
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    assert_eq!(rt.ingest_deliveries_tick(1).await.unwrap()["rechecked"], 1);
    for authorized in [false, true] {
        if authorized {
            state.lock().unwrap().hide_delivery_list = true;
        }
        let now = rt.adapter.updated_at_ms + 1;
        rt.adapter
            .authorize_project(
                &rt.writer,
                ProjectGrant {
                    project_id: "goldbach".into(),
                    authorization_version: 1,
                    authorized,
                },
                now,
            )
            .unwrap();
        let tick = rt.ingest_deliveries_tick(now + 1).await.unwrap();
        assert_eq!(tick["rechecked"], u64::from(authorized));
        drop(rt);
        rt = AdapterRuntime::open(config.clone()).unwrap();
        let sub = rt.adapter.submissions.values().next().unwrap();
        assert_eq!(
            sub.status,
            if authorized {
                SubmissionStatus::Pending
            } else {
                SubmissionStatus::Paused
            }
        );
        assert_eq!(sub.authorization_version, 1);
        assert_eq!(sub.attempts, 0);
    }
}

#[tokio::test]
async fn revoked_individual_track_stays_revoked_after_parent_project_regrant() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![accepted_delivery(
            "goldbach",
            "L-track-revoke",
            "del-track-revoke",
            1,
            EVEN_CONTENT,
        )],
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = test_config(
        tmp.path().join("track-revoke.db"),
        &url,
        "http://127.0.0.1:1",
    );
    let mut rt = AdapterRuntime::open(config).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let track_id = rt
        .adapter
        .projects
        .keys()
        .find(|id| *id != "goldbach")
        .unwrap()
        .clone();
    let auth_version = rt.adapter.projects[&track_id].authorization_version;
    let now = rt.adapter.updated_at_ms + 1000;
    rt.adapter
        .authorize_project(
            &rt.writer,
            ProjectGrant {
                project_id: track_id.clone(),
                authorization_version: auth_version + 1,
                authorized: false,
            },
            now,
        )
        .unwrap();

    for (index, authorized) in [false, true].into_iter().enumerate() {
        let tick_time = now + index as u64 * 10;
        state.lock().unwrap().hide_delivery_list = !authorized;
        rt.adapter
            .authorize_project(
                &rt.writer,
                ProjectGrant {
                    project_id: "goldbach".into(),
                    authorization_version: 1,
                    authorized,
                },
                tick_time + 1,
            )
            .unwrap();
        // Exercise both an empty list and a listed delivery row.
        let tick = rt.ingest_deliveries_tick(tick_time + 2).await.unwrap();
        assert_eq!(tick["rechecked"], 0);
        let track = &rt.adapter.projects[&track_id];
        assert!(!track.authorized);
        assert_eq!(track.authorization_version, auth_version + 1);
        assert!(rt
            .adapter
            .submissions
            .values()
            .all(|s| s.status == SubmissionStatus::Paused));
    }
}
