use super::{
    build_client, header_retry_after_secs, now_secs, read_body_capped, GoldbachSiteClient,
    TransportError, MAX_API_RESPONSE_BYTES, MAX_REPORT_REQUEST_BYTES, MAX_REPORT_RESPONSE_BYTES,
};
use crate::goldbach_report::{
    parse_report_response, sign_headers, ReportOutcome, DISTRIBUTIONS_PATH,
};
use reqwest::{StatusCode, Url};
use serde_json::Value;

impl GoldbachSiteClient {
    pub fn new(base_url: Url, token: Option<String>) -> Result<Self, TransportError> {
        Ok(Self {
            base_url,
            token,
            client: build_client()?,
        })
    }

    /// `GET /api/task?lemma=<gap_id>` (exact upstream `pm-host::host_sync::PublicReader::detail`).
    pub async fn fetch_task_detail(&self, gap_id: &str) -> Result<Value, TransportError> {
        self.fetch_desk_task("goldbach", gap_id).await
    }

    pub async fn fetch_desk_task(
        &self,
        problem: &str,
        gap_id: &str,
    ) -> Result<Value, TransportError> {
        let path = match problem {
            "goldbach" => "/api/task".to_owned(),
            slug if !slug.is_empty()
                && slug
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') =>
            {
                format!("/problems/{slug}/api/task")
            }
            _ => return Err(TransportError::InvalidUrl),
        };
        let mut url = self
            .base_url
            .join(&path)
            .map_err(|_| TransportError::InvalidUrl)?;
        url.query_pairs_mut().append_pair("lemma", gap_id);
        let mut req = self.client.get(url);
        if let Some(tok) = &self.token {
            req = req.bearer_auth(tok);
        }
        let response = req.send().await.map_err(|_| TransportError::Network)?;
        let status = response.status();
        let now = now_secs();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let secs = header_retry_after_secs(&response, now).unwrap_or(60.0);
            return Err(TransportError::RateLimited {
                retry_after_secs: secs,
            });
        }
        if !status.is_success() {
            let retry_after_ms =
                header_retry_after_secs(&response, now).map(|s| (s * 1000.0).round() as u64);
            return Err(TransportError::HttpStatus {
                status: status.as_u16(),
                code: None,
                retry_after_ms,
            });
        }
        let bytes = read_body_capped(response, MAX_API_RESPONSE_BYTES).await?;
        serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)
    }

    /// `POST /api/internal/proofmesh/distributions` signed with `X-PM-Uid`,
    /// `X-PM-Time`, and `X-PM-Signature` (exact upstream `proofmesh_report.rs`).
    pub async fn post_distribution(
        &self,
        signer_uid: u64,
        secret: &[u8],
        sign_time: u64,
        frozen_body: &str,
    ) -> Result<ReportOutcome, TransportError> {
        if frozen_body.len() > MAX_REPORT_REQUEST_BYTES {
            return Err(TransportError::RequestTooLarge {
                limit: MAX_REPORT_REQUEST_BYTES,
            });
        }
        let url = self
            .base_url
            .join(DISTRIBUTIONS_PATH)
            .map_err(|_| TransportError::InvalidUrl)?;
        let (time_header, signature) =
            sign_headers(secret, "POST", DISTRIBUTIONS_PATH, sign_time, frozen_body);
        let response = self
            .client
            .post(url)
            .header("X-PM-Uid", signer_uid.to_string())
            .header("X-PM-Time", time_header)
            .header("X-PM-Signature", signature)
            .header("Content-Type", "application/json")
            .body(frozen_body.to_owned())
            .send()
            .await
            .map_err(|_| TransportError::Network)?;
        let status = response.status();
        let now = now_secs();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let secs = header_retry_after_secs(&response, now).unwrap_or(60.0);
            return Err(TransportError::RateLimited {
                retry_after_secs: secs,
            });
        }
        if !status.is_success() {
            let retry_after_ms =
                header_retry_after_secs(&response, now).map(|s| (s * 1000.0).round() as u64);
            return Err(TransportError::HttpStatus {
                status: status.as_u16(),
                code: None,
                retry_after_ms,
            });
        }
        let bytes = read_body_capped(response, MAX_REPORT_RESPONSE_BYTES).await?;
        let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)?;
        parse_report_response(&parsed).map_err(|_| TransportError::Decode)
    }
}
