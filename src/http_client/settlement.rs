//! Host project settlement acknowledgement and credential scope.
use super::{Method, ProofMeshHostClient, StatusCode, TransportError, Url};
use crate::config::{is_v4_project_path, RuntimeConfig};
use crate::cutover_store::ScoreLedgerEvent;
use crate::goldbach_report::Roster;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::borrow::Cow;

// Host ApiError has a top-level machine code and an optional free-form message.
// Never retain the message or turn an unreadable body into a different status.
pub(super) async fn host_error_code(response: reqwest::Response) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct HostError {
        error: String,
    }
    let bytes = super::read_body_capped(response, 4096).await.ok()?;
    let code = serde_json::from_slice::<HostError>(&bytes).ok()?.error;
    ((1..=64).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        .then_some(code)
}

impl TransportError {
    pub(crate) fn rejects_single_event(&self) -> bool {
        match self {
            Self::HttpStatus {
                status: 400 | 409 | 422,
                ..
            } => true,
            Self::HttpStatus {
                status: 403, code, ..
            } => code.as_deref() == Some("settlement_member_not_in_project"),
            _ => false,
        }
    }
}

// The ledger retains full generation keys for exact reversal and correction lookup.
fn wire_identity(value: &str) -> Cow<'_, str> {
    if value.len() <= 256 {
        Cow::Borrowed(value)
    } else {
        Cow::Owned(format!("sha256:{:x}", Sha256::digest(value.as_bytes())))
    }
}

impl ProofMeshHostClient {
    // Keep this client private. The optional Host admin credential is restricted
    // to roster reads and settlement writes for a single configured project.
    fn settlement_client(&self, config: &RuntimeConfig) -> Result<Self, TransportError> {
        config
            .validate_settlement_target()
            .map_err(|_| TransportError::InvalidUrl)?;
        if self.base_url != config.proofmesh_base_url {
            return Err(TransportError::InvalidUrl);
        }
        Ok(Self {
            base_url: self.base_url.clone(),
            token: config
                .settlement_token
                .as_ref()
                .or(self.token.as_ref())
                .cloned(),
            client: self.client.clone(),
        })
    }

    pub(crate) async fn configured_roster(
        &self,
        config: &RuntimeConfig,
    ) -> Result<Roster, TransportError> {
        self.settlement_client(config)?
            .get_project_roster(&config.project_id)
            .await
    }

    pub(crate) async fn push_configured_settlement(
        &self,
        config: &RuntimeConfig,
        event: &ScoreLedgerEvent,
    ) -> Result<Value, TransportError> {
        let url = config
            .settlement_sink_url
            .as_ref()
            .ok_or(TransportError::InvalidUrl)?;
        self.settlement_client(config)?
            .push_settlement_event(url, event)
            .await
    }

    /// Push one idempotent settled/reversed ledger event to an explicitly configured
    /// ProofMesh Host settlement sink endpoint (`PROOFMESH_SETTLEMENT_SINK_URL`).
    ///
    /// The canonical v4 endpoint must confirm this exact event, including replays.
    pub async fn push_settlement_event(
        &self,
        sink_url: &Url,
        event: &ScoreLedgerEvent,
    ) -> Result<Value, TransportError> {
        if sink_url.origin() != self.base_url.origin() {
            return Err(TransportError::InvalidUrl);
        }
        let key = wire_identity(&event.idempotency_key);
        let payload = json!({
            "event_id": event.event_id,
            "source": event.source,
            "member_id": event.member_id,
            "subject": wire_identity(&event.subject),
            "points": event.points,
            "reversal_of": event.reversal_of,
            "idempotency_key": key,
            "created_at": event.created_at,
        });
        let (status, ack) = self
            .send_json_with_status(Method::POST, sink_url.clone(), Some(&payload))
            .await?;
        if is_v4_project_path(sink_url)
            && (status != StatusCode::OK
                || ack["event_id"].as_str() != Some(&event.event_id)
                || ack["idempotency_key"].as_str() != Some(key.as_ref())
                || !ack["deduplicated"].is_boolean())
        {
            return Err(TransportError::SettlementAck);
        }
        Ok(ack)
    }
}
