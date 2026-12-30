//! #507 / #949 Goldbach distributions payload building, HMAC-SHA256 signing,
//! response parsing, and atomic SQLite settlement/reversal application.
//!
//! Ported faithfully from `ProofMesh` `pm-data::goldbach_report`.

mod payload;
mod response;
pub mod settlement;
mod signing;

pub use payload::build_distribution_payload;
pub use response::parse_report_response;
pub use settlement::apply_report_result;
pub use signing::{hmac_sha256_hex, sign_headers};

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const DISTRIBUTIONS_PATH: &str = "/api/internal/proofmesh/distributions";
/// Contribution unit scale: amounts ship as integers of 1e-6 points.
pub const UNIT_SCALE: f64 = 1_000_000.;
/// Version tag of the distributions request/response contract (A1).
pub const REPORT_CONTRACT_VERSION: u32 = 1;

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
