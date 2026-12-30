mod classification;
mod validation;
mod withdrawal;

use super::*;

impl Adapter {
    pub fn ingest(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ingest_from_feed(actor, envelope, now_ms)
    }

    pub(crate) fn ingest_from_feed(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        self.validate_event_shape(&envelope)?;
        let fingerprint = sha256_hex(
            &serde_json::to_vec(&envelope)
                .map_err(|e| AdapterError::InvalidEvent(e.to_string()))?,
        );
        let event = &envelope.event;
        let ledger = store::Ledger::open(self.store.as_ref())?;
        let seen = match self.event_receipts.get(&event.event_id) {
            Some(previous) => Some(previous.clone()),
            None => ledger.receipt(&event.event_id)?,
        };
        if let Some(previous) = seen {
            if previous.fingerprint != fingerprint {
                return Err(AdapterError::EventIdConflict(event.event_id.clone()));
            }
            let mut receipt = previous.receipt.clone();
            receipt.deduplicated = true;
            return Ok(receipt);
        }
        if self.positions.contains_key(&envelope.position) || ledger.contains(envelope.position)? {
            return Err(AdapterError::PositionCollision(envelope.position));
        }
        // Finish all fallible reads before mutating the intent or the cursor.
        let mut cursor = self.contiguous_position;
        if cursor.checked_add(1) == Some(envelope.position) {
            cursor = envelope.position;
            while let Some(next) = cursor.checked_add(1) {
                if !self.positions.contains_key(&next) && !ledger.contains(next)? {
                    break;
                }
                cursor = next;
            }
        }
        let disposition = self.classify_event(event, envelope.position, now_ms)?;
        let receipt = EventReceipt {
            event_id: event.event_id.clone(),
            position: envelope.position,
            disposition,
            deduplicated: false,
        };
        self.event_receipts.insert(
            event.event_id.clone(),
            SeenEvent {
                fingerprint,
                receipt: receipt.clone(),
            },
        );
        self.positions
            .insert(envelope.position, event.event_id.clone());
        self.contiguous_position = cursor;
        self.updated_at_ms = now_ms;
        Ok(receipt)
    }
}
