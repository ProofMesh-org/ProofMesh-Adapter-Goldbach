use super::*;

/// Contract validation for `POST /api/internal/proofmesh/distributions`.
///
/// This deliberately hardcodes the published contract (`contract_version = 1`)
/// instead of importing `REPORT_CONTRACT_VERSION`, so a constant/builder drift
/// makes the mock reject the request and fails the e2e test.
fn validate_distribution_request(
    headers: &HeaderMap,
    body: &Value,
    expected: Option<&ExpectedDistribution>,
) -> Result<(), String> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if media_type != "application/json" {
        return Err(format!(
            "Content-Type must be application/json, got {content_type:?}"
        ));
    }
    let object = body
        .as_object()
        .ok_or("request body is not a JSON object")?;
    let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
    keys.sort_unstable();
    let expected_keys = [
        "contract_version",
        "desk",
        "gap",
        "members",
        "run_id",
        "submission_id",
        "total",
        "version",
    ];
    if keys != expected_keys {
        return Err(format!(
            "request body keys drifted: got {keys:?}, expected {expected_keys:?}"
        ));
    }
    if object.get("contract_version").and_then(Value::as_u64) != Some(1) {
        return Err(format!(
            "contract_version must be 1, got {:?}",
            object.get("contract_version")
        ));
    }
    let desk = object
        .get("desk")
        .and_then(Value::as_str)
        .filter(|desk| !desk.is_empty() && !desk.contains(':'))
        .ok_or("desk must be a non-empty string without ':'")?;
    let gap = object
        .get("gap")
        .and_then(Value::as_str)
        .filter(|gap| !gap.trim().is_empty())
        .ok_or("gap must be a non-empty string")?;
    let submission_id = object
        .get("submission_id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or("submission_id must be a non-empty string")?;
    let run_id = object
        .get("run_id")
        .and_then(Value::as_u64)
        .filter(|run_id| *run_id > 0)
        .ok_or("run_id must be a positive integer")?;
    let version = object
        .get("version")
        .and_then(Value::as_u64)
        .filter(|version| *version > 0)
        .ok_or("version must be a positive integer")?;
    let total = object
        .get("total")
        .and_then(Value::as_u64)
        .filter(|total| *total > 0)
        .ok_or("total must be a positive integer in 1e-6 point units")?;
    let members = object
        .get("members")
        .and_then(Value::as_array)
        .filter(|members| !members.is_empty())
        .ok_or("members must be a non-empty array")?;
    let mut uids = std::collections::BTreeSet::new();
    let mut weight_sum: u128 = 0;
    for member in members {
        let member = member
            .as_object()
            .ok_or("each member must be a JSON object")?;
        let mut member_keys: Vec<&str> = member.keys().map(String::as_str).collect();
        member_keys.sort_unstable();
        if member_keys != ["login", "uid", "weight"] {
            return Err(format!(
                "member keys drifted: got {member_keys:?}, expected [\"login\", \"uid\", \"weight\"]"
            ));
        }
        let uid = member
            .get("uid")
            .and_then(Value::as_u64)
            .filter(|uid| *uid > 0)
            .ok_or("member uid must be a positive integer")?;
        if !uids.insert(uid) {
            return Err(format!("duplicate member uid {uid}"));
        }
        member
            .get("login")
            .and_then(Value::as_str)
            .filter(|login| !login.trim().is_empty())
            .ok_or("member login must be a non-empty string")?;
        let weight = member
            .get("weight")
            .and_then(Value::as_u64)
            .filter(|weight| *weight > 0)
            .ok_or("member weight must be a positive integer")?;
        weight_sum = weight_sum
            .checked_add(weight as u128)
            .ok_or("member weight sum overflow")?;
    }
    if weight_sum > total as u128 {
        return Err(format!(
            "member weight sum {weight_sum} exceeds total {total}"
        ));
    }
    if let Some(expected) = expected {
        if desk != expected.desk
            || gap != expected.gap
            || submission_id != expected.submission_id
            || run_id != expected.run_id
            || version != expected.version
            || total != expected.total
        {
            return Err(format!(
                "batch identity drift: got desk={desk} gap={gap} submission_id={submission_id} \
                 run_id={run_id} version={version} total={total}, expected {expected:?}"
            ));
        }
    }
    Ok(())
}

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
