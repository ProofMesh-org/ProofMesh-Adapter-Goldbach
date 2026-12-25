use pm_goldbach_adapter::preview;
use serde_json::{json, Value};

#[test]
fn offline_filter_never_submits() {
    let input = include_bytes!("../examples/event.json");
    let first = preview(input).unwrap();
    assert_eq!(first["action"], "needs_recheck");
    assert_eq!(first["submitted"], false);
    assert_eq!(preview(input).unwrap(), first);
    for (key, val) in [
        ("root", json!(false)),
        ("merge_version", json!(0)),
        ("kind", json!("delivery.retracted")),
        ("evidence_level", json!("l1_verified")),
    ] {
        let mut event: Value = serde_json::from_slice(input).unwrap();
        event[key] = val;
        assert_eq!(
            preview(&serde_json::to_vec(&event).unwrap()).unwrap()["action"],
            "ignore"
        );
    }
    assert!(preview(b"{}").is_none());
}
