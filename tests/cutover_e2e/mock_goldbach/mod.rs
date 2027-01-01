mod distribution_contract;

use super::*;
use distribution_contract::validate_distribution_request;

pub(super) fn mock_goldbach_router(state: Arc<Mutex<MockGoldbachState>>) -> Router {
    Router::new()
        .route(
            "/api/task",
            get(
                |State(st): State<Arc<Mutex<MockGoldbachState>>>,
                 headers: HeaderMap,
                 Query(params): Query<HashMap<String, String>>| async move {
                    let mut guard = st.lock().unwrap();
                    if headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.contains(HOST_TOKEN))
                    {
                        guard.saw_host_token_leak = true;
                    }
                    if guard.force_redirect {
                        return Redirect::temporary("http://127.0.0.1/redirected").into_response();
                    }
                    let lemma = params.get("lemma").cloned().unwrap_or_default();
                    let status = if lemma == "L-retired-gap" {
                        "proved"
                    } else if lemma == "L-grace-gap" {
                        "grace_period"
                    } else {
                        "open"
                    };
                    Json(json!({
                        "id": lemma,
                        "status": status,
                        "proved": status == "proved",
                        "grace_period": status == "grace_period",
                        "module": "Conjectures.Goldbach.EvenPrime",
                        "file": "lean/Conjectures/Goldbach/EvenPrime.lean",
                        "statement": "True",
                        "imports": ["Mathlib"]
                    }))
                    .into_response()
                },
            ),
        )
        .route(
            DISTRIBUTIONS_PATH,
            post(
                |State(st): State<Arc<Mutex<MockGoldbachState>>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    let mut guard = st.lock().unwrap();
                    guard.distribution_attempts += 1;
                    if headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.contains(HOST_TOKEN))
                    {
                        guard.saw_host_token_leak = true;
                    }
                    if guard.force_redirect {
                        return Redirect::temporary("http://127.0.0.1/redirected").into_response();
                    }
                    if guard.force_429 {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            [(header::RETRY_AFTER, "30")],
                            Json(json!({"error": "rate_limited"})),
                        )
                            .into_response();
                    }
                    if guard.force_500 {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({"error": "upstream_error"})),
                        )
                            .into_response();
                    }
                    if guard.force_oversized {
                        let big = "x".repeat(70 * 1024);
                        return (StatusCode::OK, big).into_response();
                    }

                    // Verify upstream X-PM-Uid / X-PM-Time / X-PM-Signature HMAC-SHA256.
                    let uid = headers
                        .get("x-pm-uid")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let time_str = headers
                        .get("x-pm-time")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let sig = headers
                        .get("x-pm-signature")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let body_str = std::str::from_utf8(&body).unwrap_or("");
                    let expected = time_str.parse::<u64>().ok().map(|t| {
                        sign_headers(REPORT_SECRET, "POST", DISTRIBUTIONS_PATH, t, body_str)
                    });
                    if uid != SIGNER_UID.to_string()
                        || expected.as_ref().map(|(_, s)| s.as_str()) != Some(sig)
                    {
                        guard.saw_invalid_hmac = true;
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    guard.distribution_calls += 1;

                    // Validate the authenticated request against the published
                    // distributions contract; reject drift with HTTP 400.
                    let parsed_body: Value = match serde_json::from_str(body_str) {
                        Ok(value) => value,
                        Err(error) => {
                            guard
                                .distribution_validation_errors
                                .push(format!("invalid JSON request body: {error}"));
                            return (
                                StatusCode::BAD_REQUEST,
                                Json(json!({"error": "invalid_distribution_request"})),
                            )
                                .into_response();
                        }
                    };
                    guard.last_distribution_body = Some(parsed_body.clone());
                    guard.distribution_bodies.push(parsed_body.clone());
                    let validation = validate_distribution_request(
                        &headers,
                        &parsed_body,
                        guard.expected_distribution.as_ref(),
                    );
                    if let Err(error) = validation {
                        guard.distribution_validation_errors.push(error);
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"error": "invalid_distribution_request"})),
                        )
                            .into_response();
                    }

                    let response: Response = match guard.verdict_status.as_str() {
                        "posted" => {
                            let awards: Vec<Value> = guard
                                .awards
                                .iter()
                                .map(|(u, p)| json!({"uid": u, "points": p}))
                                .collect();
                            Json(json!({"status": "posted", "awards": awards})).into_response()
                        }
                        "reversed" => Json(json!({"status": "reversed"})).into_response(),
                        "no_credit" => {
                            Json(json!({"status": "no_credit", "awards": []})).into_response()
                        }
                        _ => Json(json!({"status": "pending"})).into_response(),
                    };
                    response
                },
            ),
        )
        .with_state(state)
}
