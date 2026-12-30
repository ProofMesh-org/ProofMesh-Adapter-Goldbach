use super::*;

fn retract() -> EventEnvelope {
    let mut event = accepted("e2", "demo", "d1", 1, &digest('a'));
    event.position = 2;
    event.event.kind = "delivery.retracted".into();
    event
}

fn sent() -> (Adapter, Writer, String) {
    let (mut a, w) = setup();
    let key = ready(
        &mut a,
        &w,
        accepted("e1", "demo", "d1", 1, &digest('a')),
        11,
    )
    .key;
    dispatch(&mut a, &w, &key, 13);
    (a, w, key)
}

fn official(key: &str) -> GatewayFact {
    GatewayFact::Receipt {
        key: key.into(),
        receipt_id: "receipt1".into(),
        source_sha256: digest('a'),
    }
}

// Keep each test directly in offline_adapter's recovery module.
include!("receipts.rs");
include!("checkpoints.rs");
include!("dispatch.rs");
include!("configuration.rs");
include!("persistence.rs");
