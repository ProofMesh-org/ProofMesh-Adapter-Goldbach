use super::*;

pub(super) fn add_routes(router: HostRouter) -> HostRouter {
    router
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
}
