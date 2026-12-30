use pm_goldbach_adapter::*;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

mod authorization;
mod availability;
mod delivery_history;
mod persistence;
mod reconciliation;
#[path = "../regression/adapter_recovery.rs"]
mod recovery;
mod retries;

fn writer() -> Writer {
    Writer::new("offline-a", 1).unwrap()
}

fn digest(byte: char) -> String {
    std::iter::repeat_n(byte, 64).collect()
}

fn grant(project: &str, version: u64, authorized: bool) -> ProjectGrant {
    ProjectGrant {
        project_id: project.into(),
        authorization_version: version,
        authorized,
    }
}

#[allow(clippy::too_many_arguments)]
fn event(
    id: &str,
    project: &str,
    delivery: &str,
    kind: &str,
    root: bool,
    evidence: &str,
    merge_version: u64,
    source: &str,
    authorization_version: u64,
) -> GatewayEvent {
    GatewayEvent {
        schema_version: 1,
        event_id: id.into(),
        project_id: project.into(),
        delivery_id: delivery.into(),
        kind: kind.into(),
        root,
        evidence_level: evidence.into(),
        merge_version,
        source_sha256: source.into(),
        authorization_version,
    }
}

fn accepted(id: &str, project: &str, delivery: &str, version: u64, source: &str) -> EventEnvelope {
    EventEnvelope {
        position: 1,
        event: event(
            id,
            project,
            delivery,
            "delivery.accepted",
            true,
            "l2_merged",
            version,
            source,
            1,
        ),
    }
}

fn setup() -> (Adapter, Writer) {
    let actor = writer();
    let mut adapter = Adapter::new(&actor.id, actor.epoch).unwrap();
    adapter
        .authorize_project(&actor, grant("demo", 1, true), 10)
        .unwrap();
    (adapter, actor)
}

fn ready(adapter: &mut Adapter, actor: &Writer, envelope: EventEnvelope, now: u64) -> Submission {
    let receipt = adapter.ingest(actor, envelope, now).unwrap();
    let Disposition::NeedsRecheck { key } = receipt.disposition else {
        panic!("expected eligible event, got {:?}", receipt.disposition);
    };
    let sub = adapter.submissions[&key].clone();
    let effect = adapter
        .record_fact(
            actor,
            GatewayFact::RecheckConfirmed {
                key: key.clone(),
                delivery_id: sub.delivery_id.clone(),
                merge_version: sub.merge_version,
                source_sha256: sub.source_sha256.clone(),
            },
            now + 1,
        )
        .unwrap();
    assert_eq!(effect, Effect::GatewaySendReady { key });
    adapter.submissions[&sub.key].clone()
}

fn try_dispatch(
    adapter: &mut Adapter,
    actor: &Writer,
    key: &str,
    now: u64,
) -> Result<Effect, AdapterError> {
    adapter.record_fact(actor, GatewayFact::DispatchStarted { key: key.into() }, now)
}

fn dispatch(adapter: &mut Adapter, actor: &Writer, key: &str, now: u64) -> Effect {
    try_dispatch(adapter, actor, key, now).unwrap()
}

fn temp_state(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "pm-goldbach-{name}-{}-{nonce}.json",
        std::process::id()
    ))
}
