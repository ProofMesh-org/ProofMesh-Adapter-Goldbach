use super::*;

// Match the asymmetric v4 responses. Only detail carries the body and
// review note. Only the list supplies is_current and review_failure_class.
fn list_delivery(mut delivery: Value) -> Value {
    let fields = delivery.as_object_mut().unwrap();
    fields.remove("content");
    fields.remove("root");
    fields.remove("review_note");
    delivery
}

fn delivery_detail(mut delivery: Value) -> Value {
    let fields = delivery.as_object_mut().unwrap();
    fields.entry("lease_epoch").or_insert(json!(1));
    fields.entry("manifest_version").or_insert(json!("0.1.0"));
    fields.remove("is_current");
    fields.remove("review_failure_class");
    fields.remove("root");
    delivery
}

fn check_host_bearer(headers: &HeaderMap, state: &mut MockHostState) -> bool {
    check_expected_bearer(headers, state, HOST_TOKEN)
}

fn check_expected_bearer(headers: &HeaderMap, state: &mut MockHostState, expected: &str) -> bool {
    state.requests += 1;
    let ok = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        == Some(&format!("Bearer {expected}"));
    if !ok {
        state.saw_bad_auth = true;
    }
    ok
}

pub(super) fn mock_host_router(state: Arc<Mutex<MockHostState>>) -> Router {
    Router::new()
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
        .route(
            "/api/v4/projects/{project}/deliveries",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>, headers: HeaderMap| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let items: Vec<_> = if guard.hide_delivery_list {
                        vec![]
                    } else {
                        guard
                            .deliveries
                            .iter()
                            .cloned()
                            .map(list_delivery)
                            .collect()
                    };
                    Json(json!({"items": items})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/deliveries/{delivery}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((_project, delivery)): Path<(String, String)>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    match guard
                        .deliveries
                        .iter()
                        .find(|d| d["delivery_id"].as_str() == Some(delivery.as_str()))
                        .cloned()
                    {
                        Some(d) => Json(delivery_detail(
                            guard
                                .delivery_overrides
                                .get(&delivery)
                                .cloned()
                                .unwrap_or(d),
                        ))
                        .into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/roster",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path(project): Path<String>| async move {
                    let mut guard = st.lock().unwrap();
                    let expected = guard.settlement_token.unwrap_or(HOST_TOKEN);
                    if !check_expected_bearer(&headers, &mut guard, expected) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if guard.fail_roster {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    Json(json!({
                        "project_id": project,
                        "members": guard.roster
                    }))
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/settlements",
            post(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    let expected = guard.settlement_token.unwrap_or(HOST_TOKEN);
                    guard.settlement_attempts += 1;
                    if !check_expected_bearer(&headers, &mut guard, expected) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    if guard.fail_settlement_pushes > 0 {
                        guard.fail_settlement_pushes -= 1;
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    if ["idempotency_key", "subject"]
                        .iter()
                        .any(|field| body[field].as_str().is_none_or(|s| s.len() > 256))
                    {
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    if let Some(key) = body["idempotency_key"].as_str() {
                        if let Some((status, error)) = guard.settlement_reject_keys.get(key) {
                            return (*status, Json(error.clone())).into_response();
                        }
                    }
                    let prior = guard
                        .settlement_events
                        .iter()
                        .find(|event| event["idempotency_key"] == body["idempotency_key"]);
                    if prior.is_some_and(|event| event != &body) {
                        return StatusCode::CONFLICT.into_response();
                    }
                    let duplicate = prior.is_some();
                    let ack = json!({
                        "event_id": body["event_id"],
                        "idempotency_key": body["idempotency_key"],
                        "deduplicated": duplicate,
                    });
                    if !duplicate {
                        guard.settlement_events.push(body);
                    }
                    if let Some((status, reply)) = guard.settlement_reply.take() {
                        return (status, Json(reply)).into_response();
                    }
                    Json(ack).into_response()
                },
            ),
        )
        .with_state(state)
}
