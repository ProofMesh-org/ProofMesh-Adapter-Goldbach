use super::{
    build_client, header_retry_after_secs, now_secs, read_body_capped, settlement,
    DispatchGuardRequest, NewWorkRequest, ProofMeshHostClient, TransportError,
    MAX_API_RESPONSE_BYTES,
};
use crate::goldbach_report::Roster;
use reqwest::{Method, StatusCode, Url};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

impl ProofMeshHostClient {
    pub fn identity_digest(&self) -> String {
        let origin = self.base_url.origin().ascii_serialization();
        let prefix = self.base_url.path().trim_end_matches('/');
        format!(
            "{:x}",
            Sha256::digest(format!("{origin}{prefix}").as_bytes())
        )
    }
    pub fn new(base_url: Url, token: Option<String>) -> Result<Self, TransportError> {
        Ok(Self {
            base_url,
            token,
            client: build_client()?,
        })
    }

    fn endpoint(&self, path: &str) -> Result<Url, TransportError> {
        self.base_url
            .join(path)
            .map_err(|_| TransportError::InvalidUrl)
    }

    async fn send_json(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
    ) -> Result<Value, TransportError> {
        self.send_json_with_status(method, url, body)
            .await
            .map(|(_, value)| value)
    }

    pub(super) async fn send_json_with_status(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value), TransportError> {
        let limit = MAX_API_RESPONSE_BYTES;
        let mut req = self.client.request(method, url);
        if let Some(tok) = &self.token {
            req = req.bearer_auth(tok);
        }
        if let Some(payload) = body {
            req = req.header("Content-Type", "application/json").json(payload);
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
                code: settlement::host_error_code(response).await,
                retry_after_ms,
            });
        }
        let bytes = read_body_capped(response, limit).await?;
        serde_json::from_slice(&bytes)
            .map(|value| (status, value))
            .map_err(|_| TransportError::Decode)
    }

    /// `GET /api/v4/projects/{project}`
    pub async fn get_project(&self, project_id: &str) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}"))?;
        self.send_json(Method::GET, url, None).await
    }

    /// `GET /api/v4/projects/{project}/roster`
    pub async fn get_project_roster(&self, project_id: &str) -> Result<Roster, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}/roster"))?;
        let value = self.send_json(Method::GET, url, None).await?;
        let items = value
            .get("members")
            .or_else(|| value.get("items"))
            .and_then(Value::as_array)
            .ok_or(TransportError::Decode)?;
        let mut roster = Roster::new();
        for item in items {
            let Some(member_id) = item["member_id"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let Some(uid) = item["github_id"]
                .as_u64()
                .filter(|&uid| uid > 0 && uid <= i64::MAX as u64)
                .or_else(|| {
                    item["uid"]
                        .as_u64()
                        .filter(|&uid| uid > 0 && uid <= i64::MAX as u64)
                })
            else {
                continue;
            };
            let Some(login) = item["login"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            roster.insert(member_id.to_string(), (uid, login.to_string()));
        }
        Ok(roster)
    }

    /// `GET /api/v4/projects/{project}/work?limit=...[&after=...]`
    pub async fn list_work(
        &self,
        project_id: &str,
        after: Option<&str>,
        limit: u16,
    ) -> Result<Value, TransportError> {
        let mut url = self.endpoint(&format!("/api/v4/projects/{project_id}/work"))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("limit", &limit.clamp(1, 50).to_string());
            if let Some(cursor) = after {
                pairs.append_pair("after", cursor);
            }
        }
        self.send_json(Method::GET, url, None).await
    }

    /// `POST /api/v4/projects/{project}/work`
    pub async fn create_work(
        &self,
        project_id: &str,
        work: &NewWorkRequest,
    ) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}/work"))?;
        let payload = serde_json::to_value(work).map_err(|_| TransportError::Decode)?;
        self.send_json(Method::POST, url, Some(&payload)).await
    }

    /// `GET /api/v4/projects/{project}/work/{work}`
    pub async fn get_work(&self, project_id: &str, work_id: &str) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!("/api/v4/projects/{project_id}/work/{work_id}"))?;
        self.send_json(Method::GET, url, None).await
    }

    /// Atomically pin the exact Host work and delivery generation for one send.
    /// A malformed success response is treated as failure because the guard may
    /// nevertheless exist; callers must retain its ID and attempt release.
    pub async fn acquire_dispatch_guard(
        &self,
        project_id: &str,
        work_id: &str,
        request: &DispatchGuardRequest,
    ) -> Result<(), TransportError> {
        let url = self.endpoint(&format!(
            "/api/v4/projects/{project_id}/work/{work_id}/dispatch-guard"
        ))?;
        let payload = serde_json::to_value(request).map_err(|_| TransportError::Decode)?;
        let response = self.send_json(Method::POST, url, Some(&payload)).await?;
        if response["guard_id"].as_str() == Some(request.guard_id.as_str())
            && response["active"] == true
        {
            Ok(())
        } else {
            Err(TransportError::Decode)
        }
    }

    /// Idempotently release a known guard after submit outcome is durable.
    pub async fn release_dispatch_guard(
        &self,
        project_id: &str,
        work_id: &str,
        guard_id: &str,
    ) -> Result<(), TransportError> {
        let url = self.endpoint(&format!(
            "/api/v4/projects/{project_id}/work/{work_id}/dispatch-guard/release"
        ))?;
        let response = self
            .send_json(Method::POST, url, Some(&json!({"guard_id": guard_id})))
            .await?;
        if response["guard_id"].as_str() == Some(guard_id) && response["active"] == false {
            Ok(())
        } else {
            Err(TransportError::Decode)
        }
    }

    /// `GET /api/v4/projects/{project}/deliveries?limit=...[&after=...]`
    pub async fn list_deliveries(
        &self,
        project_id: &str,
        after: Option<&str>,
        limit: u16,
    ) -> Result<Value, TransportError> {
        let mut url = self.endpoint(&format!("/api/v4/projects/{project_id}/deliveries"))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("limit", &limit.clamp(1, 50).to_string());
            if let Some(cursor) = after {
                pairs.append_pair("after", cursor);
            }
        }
        self.send_json(Method::GET, url, None).await
    }

    /// `GET /api/v4/projects/{project}/deliveries/{delivery}` (authoritative recheck)
    pub async fn get_delivery(
        &self,
        project_id: &str,
        delivery_id: &str,
    ) -> Result<Value, TransportError> {
        let url = self.endpoint(&format!(
            "/api/v4/projects/{project_id}/deliveries/{delivery_id}"
        ))?;
        self.send_json(Method::GET, url, None).await
    }
}
