use super::*;
use serde_json::json;

#[test]
fn parses_live_upstream_refutation_object_as_solved() {
    let raw = json!({
        "id": "L-goldbach-acant-energy-s08",
        "proved": false,
        "resolved": true,
        "claims_closed": false,
        "refutation": {
            "status": "verified",
            "pr": 0,
            "handle": "wutuo6"
        },
        "file": "lean/Conjectures/Goldbach/AcantEnergyS08.lean",
        "statement": "True"
    });
    assert_eq!(ExternalState::parse(&raw), Some(ExternalState::Solved));
    let detail = Detail::parse("L-goldbach-acant-energy-s08", &raw).unwrap();
    assert_eq!(detail.state, ExternalState::Solved);
    assert_eq!(detail.module, "Conjectures.Goldbach.AcantEnergyS08");

    // Verified refutation even without `resolved: true` still retires as Solved.
    let verified_only = json!({
        "proved": false,
        "refutation": {"status": "verified"}
    });
    assert_eq!(
        ExternalState::parse(&verified_only),
        Some(ExternalState::Solved)
    );

    // Non-verified refutation object is not Open (stays Unknown until confirmed).
    let pending = json!({
        "proved": false,
        "resolved": false,
        "refutation": {"status": "pending"}
    });
    assert_eq!(ExternalState::parse(&pending), Some(ExternalState::Unknown));

    // Non-bool, non-object refutation remains invalid.
    assert_eq!(
        ExternalState::parse(&json!({"proved": false, "refutation": 123})),
        None
    );
}
