use super::*;

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && value.bytes().any(|b| b != b'0')
}

impl Adapter {
    pub(super) fn validate_event_shape(
        &self,
        envelope: &EventEnvelope,
    ) -> Result<(), AdapterError> {
        if envelope.position == 0 {
            return Err(AdapterError::InvalidEvent(
                "position must be positive".into(),
            ));
        }
        let event = &envelope.event;
        if event.schema_version != 1
            || !valid_id(&event.event_id)
            || !valid_id(&event.project_id)
            || !valid_id(&event.delivery_id)
            || event.authorization_version == 0
            || event.kind.len() > 128
        {
            return Err(AdapterError::InvalidEvent("invalid envelope fields".into()));
        }
        if event.kind == "delivery.accepted" && !valid_digest(&event.source_sha256) {
            return Err(AdapterError::InvalidEvent(
                "source_sha256 must be 64 lowercase non-zero hex characters".into(),
            ));
        }
        Ok(())
    }
}
