use super::TransportError;
use reqwest::Client;
use std::time::Duration;

const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn build_client() -> Result<Client, TransportError> {
    Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| TransportError::ClientInit)
}

/// Stream response bytes with a hard ceiling before buffering into RAM.
pub(super) async fn read_body_capped(
    mut response: reqwest::Response,
    limit: u64,
) -> Result<Vec<u8>, TransportError> {
    if response.content_length().is_some_and(|len| len > limit) {
        return Err(TransportError::ResponseTooLarge { limit });
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| TransportError::Network)?
    {
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err(TransportError::ResponseTooLarge { limit });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}
