//! #507 / #949 Goldbach distributions payload building, HMAC-SHA256 signing,
//! response parsing, and atomic SQLite settlement/reversal application.
//!
//! Ported faithfully from `ProofMesh` `pm-data::goldbach_report`.

pub mod settlement;

pub use settlement::apply_report_result;

use crate::cutover_store::StoreError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const DISTRIBUTIONS_PATH: &str = "/api/internal/proofmesh/distributions";
pub const HEARTBEAT_PATH: &str = "/api/internal/proofmesh/heartbeat";
/// Contribution unit scale: amounts ship as integers of 1e-6 points.
pub const UNIT_SCALE: f64 = 1_000_000.;
/// Version tag of the distributions request/response contract (A1).
pub const REPORT_CONTRACT_VERSION: u32 = 1;
const HMAC_BLOCK: usize = 64;

/// One member row of a `/api/internal/proofmesh/distributions` payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributionMember {
    pub uid: u64,
    pub login: String,
    /// Share of the batch in contribution units (1e-6 points).
    pub weight: u64,
}

/// A `/api/internal/proofmesh/distributions` request body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributionPayload {
    pub contract_version: u32,
    pub desk: String,
    pub gap: String,
    pub submission_id: String,
    pub run_id: u64,
    pub version: u64,
    /// Batch total (full denominator) in contribution units. Unbound members'
    /// shares remain reserved here so `sum(members[].weight) <= total`.
    pub total: u64,
    pub members: Vec<DistributionMember>,
}

/// `member_id -> (GitHub uid, login)`.
pub type Roster = BTreeMap<String, (u64, String)>;

/// The batch identity of one distributions request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchIdentity {
    pub desk: String,
    pub gap: String,
    pub submission_id: String,
    pub run_id: u64,
    pub version: u64,
}

/// Build the distributions payload from a frozen share vector.
///
/// Invalid or non-positive totals yield an empty member list; zero shares are
/// dropped; positive shares round to whole units with a floor of 1, then the
/// largest weights are trimmed in bulk so `sum(weight) <= total` (conservation).
pub fn build_distribution_payload(
    identity: &BatchIdentity,
    total_points: f64,
    shares: &BTreeMap<String, f64>,
    roster: &Roster,
) -> DistributionPayload {
    let mut members: Vec<DistributionMember> = Vec::new();
    let mut total: u64 = 0;
    if total_points.is_finite() && total_points > 0. {
        let scaled = (total_points * UNIT_SCALE).round();
        if scaled.is_finite() && scaled >= 0. && scaled <= i64::MAX as f64 {
            let total_units = scaled as u64;
            let mut candidates: Vec<DistributionMember> = Vec::new();
            let mut shares_valid = true;
            for (member_id, share) in shares {
                if !share.is_finite() || *share < 0. || *share > 1.0 {
                    shares_valid = false;
                    break;
                }
                if *share == 0. {
                    continue;
                }
                let Some((uid, login)) = roster.get(member_id) else {
                    continue;
                };
                let exact = *share * total_units as f64;
                if !exact.is_finite() || exact < 0. {
                    shares_valid = false;
                    break;
                }
                let units = (exact.round() as u64).max(1);
                candidates.push(DistributionMember {
                    uid: *uid,
                    login: login.clone(),
                    weight: units,
                });
            }
            let mut kept = shares_valid;
            if kept {
                let weight_sum: u128 = candidates.iter().map(|m| m.weight as u128).sum();
                let total_u = total_units as u128;
                if weight_sum > total_u {
                    let mut excess = weight_sum - total_u;
                    let mut order: Vec<usize> = (0..candidates.len()).collect();
                    order.sort_by(|a, b| candidates[*b].weight.cmp(&candidates[*a].weight));
                    for idx in order {
                        if excess == 0 {
                            break;
                        }
                        let take = ((candidates[idx].weight - 1) as u128).min(excess);
                        candidates[idx].weight -= take as u64;
                        excess -= take;
                    }
                    if excess > 0 {
                        kept = false;
                    }
                }
            }
            if kept {
                candidates.sort_by_key(|member| member.uid);
                if !candidates.is_empty() {
                    total = total_units;
                    members = candidates;
                }
            }
        }
    }
    DistributionPayload {
        contract_version: REPORT_CONTRACT_VERSION,
        desk: identity.desk.clone(),
        gap: identity.gap.clone(),
        submission_id: identity.submission_id.clone(),
        run_id: identity.run_id,
        version: identity.version,
        total,
        members,
    }
}

/// HMAC-SHA256 over `message`, hex-encoded (RFC 4231 verified).
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    let mut key_bytes: Vec<u8> = if key.len() > HMAC_BLOCK {
        Sha256::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    key_bytes.resize(HMAC_BLOCK, 0);
    let inner_key: Vec<u8> = key_bytes.iter().map(|byte| byte ^ 0x36).collect();
    let outer_key: Vec<u8> = key_bytes.iter().map(|byte| byte ^ 0x5c).collect();
    let mut inner = Sha256::new();
    inner.update(&inner_key);
    inner.update(message);
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(&outer_key);
    outer.update(inner_hash);
    outer
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `X-PM-Time` and `X-PM-Signature` header values for `method\npath\ntime\nbody`.
pub fn sign_headers(
    secret: &[u8],
    method: &str,
    path: &str,
    unix_time: u64,
    body: &str,
) -> (String, String) {
    let message = format!("{method}\n{path}\n{unix_time}\n{body}");
    (
        unix_time.to_string(),
        hmac_sha256_hex(secret, message.as_bytes()),
    )
}

/// The main site's verdict for one distributions batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReportOutcome {
    Pending,
    NoCredit,
    Posted { awards: Vec<(u64, u64)> },
    Reversed,
}

/// Result of applying one distributions verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    NotApplied,
}

/// Parse a distributions response body. Missing/unknown/non-integer fields are errors.
pub fn parse_report_response(body: &Value) -> Result<ReportOutcome, StoreError> {
    let status = body
        .get("status")
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::Decode("missing report status".into()))?;
    match status {
        "pending" => Ok(ReportOutcome::Pending),
        "no_credit" => {
            if let Some(awards) = body.get("awards") {
                match awards {
                    Value::Array(items) if items.is_empty() => {}
                    _ => {
                        return Err(StoreError::Decode(
                            "no_credit response carries awards".into(),
                        ))
                    }
                }
            }
            Ok(ReportOutcome::NoCredit)
        }
        "posted" => {
            let awards = body
                .get("awards")
                .and_then(Value::as_array)
                .ok_or_else(|| StoreError::Decode("posted without awards".into()))?;
            let mut parsed = Vec::with_capacity(awards.len());
            for award in awards {
                let uid = award
                    .get("uid")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| StoreError::Decode("award without uid".into()))?;
                let points = award
                    .get("points")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| StoreError::Decode("award without integer points".into()))?;
                parsed.push((uid, points));
            }
            Ok(ReportOutcome::Posted { awards: parsed })
        }
        "reversed" => Ok(ReportOutcome::Reversed),
        other => Err(StoreError::Decode(format!("unknown report status {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SAMPLE_BODY: &str = "{\"desk\":\"D1\",\"gap\":\"G1\",\"submission_id\":\"S1\",\"run_id\":7,\"version\":1,\"total\":3,\"members\":[{\"uid\":101,\"login\":\"a\",\"weight\":2},{\"uid\":102,\"login\":\"b\",\"weight\":1}]}";

    #[test]
    fn hmac_matches_known_answers() {
        assert_eq!(
            hmac_sha256_hex(&[0x0b; 20], b"Hi There"),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        assert_eq!(
            hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        let (time, signature) = sign_headers(
            b"secret",
            "POST",
            DISTRIBUTIONS_PATH,
            1_765_756_800,
            SAMPLE_BODY,
        );
        assert_eq!(time, "1765756800");
        assert_eq!(
            signature,
            "ffa080c209b7f114d788e1011e30a988fb67b147a626c1ae550a2da8e00657dc"
        );
    }

    #[test]
    fn payload_refuses_overflow_and_trims_conservatively() {
        let roster: Roster = [
            ("m-a".to_string(), (101, "a".to_string())),
            ("m-b".to_string(), (102, "b".to_string())),
        ]
        .into_iter()
        .collect();
        let identity = BatchIdentity {
            desk: "D".into(),
            gap: "G".into(),
            submission_id: "S".into(),
            run_id: 1,
            version: 1,
        };
        let half: BTreeMap<String, f64> = [("m-a".to_string(), 0.5), ("m-b".to_string(), 0.5)]
            .into_iter()
            .collect();
        let huge =
            build_distribution_payload(&identity, (u64::MAX as f64) / UNIT_SCALE, &half, &roster);
        assert!(huge.members.is_empty());
        assert_eq!(huge.total, 0);

        let two: BTreeMap<String, f64> = [("m-a".to_string(), 0.4), ("m-b".to_string(), 0.6)]
            .into_iter()
            .collect();
        let tiny = build_distribution_payload(&identity, 0.000_001, &two, &roster);
        assert_eq!(tiny.total, 0);
        assert!(tiny.members.is_empty());

        let ok = build_distribution_payload(&identity, 10.0, &half, &roster);
        assert_eq!(ok.total, 10_000_000);
        assert!(ok.members.iter().map(|m| m.weight).sum::<u64>() <= ok.total);
    }

    #[test]
    fn parse_report_response_covers_all_verdicts_and_rejections() {
        assert_eq!(
            parse_report_response(&json!({"status": "pending"})).unwrap(),
            ReportOutcome::Pending
        );
        assert_eq!(
            parse_report_response(&json!({"status": "no_credit", "awards": []})).unwrap(),
            ReportOutcome::NoCredit
        );
        assert!(parse_report_response(
            &json!({"status": "no_credit", "awards": [{"uid": 101, "points": 5}]})
        )
        .is_err());
        assert_eq!(
            parse_report_response(
                &json!({"status": "posted", "awards": [{"uid": 101, "points": 5}]})
            )
            .unwrap(),
            ReportOutcome::Posted {
                awards: vec![(101, 5)]
            }
        );
        assert_eq!(
            parse_report_response(&json!({"status": "reversed"})).unwrap(),
            ReportOutcome::Reversed
        );
    }
}
