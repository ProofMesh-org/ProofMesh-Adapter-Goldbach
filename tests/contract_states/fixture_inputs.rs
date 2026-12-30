fn writer() -> Writer {
    Writer::new("contract-writer", 1).unwrap()
}

fn digest(ch: char) -> String {
    std::iter::repeat_n(ch, 64).collect()
}

fn grant(authorization_version: u64, authorized: bool) -> ProjectGrant {
    ProjectGrant {
        project_id: "proj".into(),
        authorization_version,
        authorized,
    }
}

fn accepted_envelope(
    position: u64,
    event_id: &str,
    delivery_id: &str,
    merge_version: u64,
    source_sha256: String,
    authorization_version: u64,
) -> EventEnvelope {
    EventEnvelope {
        position,
        event: GatewayEvent {
            schema_version: 1,
            event_id: event_id.into(),
            project_id: "proj".into(),
            delivery_id: delivery_id.into(),
            kind: "delivery.accepted".into(),
            root: true,
            evidence_level: "l2_merged".into(),
            merge_version,
            source_sha256,
            authorization_version,
        },
    }
}

fn retracted_envelope(
    position: u64,
    event_id: &str,
    delivery_id: &str,
    merge_version: u64,
    authorization_version: u64,
) -> EventEnvelope {
    EventEnvelope {
        position,
        event: GatewayEvent {
            schema_version: 1,
            event_id: event_id.into(),
            project_id: "proj".into(),
            delivery_id: delivery_id.into(),
            kind: "delivery.retracted".into(),
            root: true,
            evidence_level: "l2_merged".into(),
            merge_version,
            source_sha256: String::new(),
            authorization_version,
        },
    }
}
