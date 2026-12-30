use super::*;

pub(super) fn add_routes(router: HostRouter) -> HostRouter {
    router
        .route(
            "/api/v4/projects/{project}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path(project): Path<String>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    Json(json!({
                        "project_id": project,
                        "title": "Goldbach",
                        "visibility": "private",
                        "benches": []
                    }))
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>, headers: HeaderMap| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    Json(json!({"items": guard.works})).into_response()
                },
            )
            .post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let mut work = body.clone();
                    work["project_id"] = json!("goldbach");
                    work["work_version"] = json!(1);
                    work["lease_epoch"] = json!(0);
                    work["enabled"] = json!(true);
                    work["status"] = json!("ACCEPTED");
                    work["claimable"] = json!(false);
                    work["verification_status"] = json!("unverified");
                    guard.works.push(work);
                    Json(json!({"ok": true, "work_id": body["work_id"]})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work/{work}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((project, work)): Path<(String, String)>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if guard.fail_work_reads > 0 {
                        guard.fail_work_reads -= 1;
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    let snapshot = current_work(&guard, &project, &work);
                    if let Some((remaining, next)) = guard.change_after_work_reads.take() {
                        if remaining <= 1 {
                            if next["manifest_version"] != snapshot["manifest_version"] {
                                guard.deliveries[0]["manifest_version"] =
                                    next["manifest_version"].clone();
                            }
                            guard.work_overrides.insert(work.clone(), next);
                        } else {
                            guard.change_after_work_reads = Some((remaining - 1, next));
                        }
                    }
                    if let Some(next) = guard.change_after_read.take() {
                        // Rotate both snapshots together to exercise cross-read equality.
                        if next["manifest_version"] != snapshot["manifest_version"] {
                            guard.deliveries[0]["manifest_version"] =
                                next["manifest_version"].clone();
                        }
                        guard.work_overrides.insert(work, next);
                    }
                    Json(snapshot).into_response()
                },
            ),
        )
}
