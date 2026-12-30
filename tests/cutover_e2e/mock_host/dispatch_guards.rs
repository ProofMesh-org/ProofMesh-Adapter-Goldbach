use super::*;

pub(super) fn add_routes(router: HostRouter) -> HostRouter {
    router
        .route(
            "/api/v4/projects/{project}/work/{work}/dispatch-guard",
            post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((project, work)): Path<(String, String)>,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    guard.guard_acquire_attempts += 1;
                    if guard.fail_acquire_503 {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    let id = body["guard_id"].as_str().unwrap_or_default().to_owned();
                    // A guard identity is a client-generated UUID. Reject
                    // malformed requests before any snapshot/binding check.
                    if uuid::Uuid::parse_str(&id).is_err() {
                        guard.invalid_guard_requests += 1;
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    let snapshot = current_work(&guard, &project, &work);
                    let current_delivery = guard.deliveries.iter().rev().find(|delivery| {
                        delivery["project_id"] == project
                            && delivery["work_id"] == work
                            && delivery["is_current"] == true
                    });
                    if snapshot["enabled"] != true
                        || snapshot["status"] != "ACCEPTED"
                        || body["delivery_id"] != snapshot["delivery_id"]
                        || body["work_version"] != snapshot["work_version"]
                        || body["lease_epoch"] != snapshot["lease_epoch"]
                        || body["manifest_version"] != snapshot["manifest_version"]
                        || body["bench_id"] != snapshot["bench_id"]
                        || body["kind"] != snapshot["kind"]
                        || current_delivery.is_none_or(|delivery| {
                            delivery["delivery_id"] != body["delivery_id"]
                                || delivery["content_sha256"] != body["content_sha256"]
                        })
                    {
                        return StatusCode::CONFLICT.into_response();
                    }
                    guard.guard_acquires += 1;
                    guard.active_guards.insert(id.clone(), body);
                    guard
                        .guard_bindings
                        .insert(id.clone(), (project.clone(), work.clone()));
                    if guard.fail_work_after_guard {
                        guard.fail_work_after_guard = false;
                        guard.fail_work_reads = guard.fail_work_reads.saturating_add(1);
                    }
                    if let Some(next) = guard.change_after_guard.take() {
                        if next["manifest_version"] != snapshot["manifest_version"] {
                            guard.deliveries[0]["manifest_version"] =
                                next["manifest_version"].clone();
                        }
                        guard.work_overrides.insert(work.clone(), next);
                    }
                    // Ambiguous success failures: the guard may exist even
                    // though the client cannot accept the response.
                    if guard.acquire_inactive {
                        return Json(json!({"guard_id": id, "active": false})).into_response();
                    }
                    if guard.acquire_wrong_guard_id {
                        return Json(json!({
                            "guard_id": format!("{id}-mismatch"),
                            "active": true
                        }))
                        .into_response();
                    }
                    Json(json!({"guard_id":id,"active":true})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/work/{work}/dispatch-guard/release",
            post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((project, work)): Path<(String, String)>,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let id = body["guard_id"].as_str().unwrap_or_default().to_owned();
                    if id.is_empty() {
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    if guard.fail_guard_release
                        || guard.fail_guard_release_work.as_deref() == Some(work.as_str())
                    {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    match guard.guard_bindings.get(&id).cloned() {
                        Some((bound_project, bound_work)) => {
                            // Release is bound to the project/work that acquired
                            // the guard; a mismatched binding is never released.
                            if bound_project != project || bound_work != work {
                                guard.invalid_guard_releases += 1;
                                return StatusCode::CONFLICT.into_response();
                            }
                            guard.guard_releases += 1;
                            if guard.active_guards.remove(&id).is_none() {
                                // Repeated release of the tombstoned guard is
                                // idempotent and returns the same shape.
                                guard.guard_release_replays += 1;
                            }
                            Json(json!({"guard_id": id, "active": false})).into_response()
                        }
                        None => {
                            // Releasing a guard this mock never issued is
                            // idempotent success (already released / never
                            // created), matching Host tombstone semantics.
                            guard.guard_releases += 1;
                            guard.guard_release_unknown += 1;
                            Json(json!({"guard_id": id, "active": false})).into_response()
                        }
                    }
                },
            ),
        )
}
