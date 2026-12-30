use super::*;

/// Contract validation for `POST /api/internal/proofmesh/distributions`.
///
/// This deliberately hardcodes the published contract (`contract_version = 1`)
/// instead of importing `REPORT_CONTRACT_VERSION`, so a constant/builder drift
/// makes the mock reject the request and fails the e2e test.
pub(super) fn validate_distribution_request(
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
