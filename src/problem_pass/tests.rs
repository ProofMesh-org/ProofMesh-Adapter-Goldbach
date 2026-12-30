use super::{ratio_vector, uid_members_for_body};
use crate::goldbach_report::Roster;
use std::collections::BTreeMap;

#[test]
fn ratio_vector_ignores_negative_and_non_finite_balances() {
    let balances = BTreeMap::from([
        ("a".into(), 3.0),
        ("b".into(), 1.0),
        ("neg".into(), -5.0),
        ("nan".into(), f64::NAN),
    ]);
    let r = ratio_vector(&balances);
    assert_eq!(r.len(), 2);
    assert!((r["a"] - 0.75).abs() < 1e-12);
    assert!((r["b"] - 0.25).abs() < 1e-12);
}

#[test]
fn frozen_uid_members_require_every_body_uid_to_map() {
    let roster: Roster = [
        ("m-a".to_string(), (101, "alice".to_string())),
        ("m-b".to_string(), (102, "bob".to_string())),
    ]
    .into_iter()
    .collect();
    let both = r#"{"members":[{"uid":101},{"uid":102}]}"#;
    assert_eq!(
        uid_members_for_body(both, &roster),
        Some(vec![(101, "m-a".to_string()), (102, "m-b".to_string())])
    );
    let partial: Roster = [("m-a".to_string(), (101, "alice".to_string()))]
        .into_iter()
        .collect();
    assert_eq!(uid_members_for_body(both, &partial), None);
    assert_eq!(uid_members_for_body(r#"{"members":[]}"#, &roster), None);
}
