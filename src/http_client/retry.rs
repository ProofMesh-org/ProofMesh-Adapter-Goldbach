use std::time::{SystemTime, UNIX_EPOCH};

const MAX_RETRY_AFTER_SECS: f64 = 3600.0;

fn parse_delay_seconds(raw: &str) -> Option<f64> {
    match raw.parse::<u64>() {
        Ok(seconds) => Some((seconds.max(1) as f64).min(MAX_RETRY_AFTER_SECS)),
        // A decimal delay can exceed u64. Check the entire token for trailing junk.
        Err(_) if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) => {
            Some(MAX_RETRY_AFTER_SECS)
        }
        Err(_) => None,
    }
}

/// Parse `Retry-After` (delta seconds or HTTP-date) clamped to `[1, 3600]` secs.
pub fn parse_retry_after_secs(raw: &str, now_secs: f64) -> f64 {
    let raw = raw.trim();
    if let Some(seconds) = parse_delay_seconds(raw) {
        return seconds;
    }
    httpdate::parse_http_date(raw)
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs_f64() - now_secs).clamp(1.0, MAX_RETRY_AFTER_SECS))
        .unwrap_or(60.0)
}

pub(super) fn header_retry_after_secs(response: &reqwest::Response, now_secs: f64) -> Option<f64> {
    let raw = response.headers().get("retry-after")?.to_str().ok()?;
    Some(parse_retry_after_secs(raw, now_secs))
}

pub(super) fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default()
}

/// Extract upstream retry window (seconds) from CLI stderr on a 429 exit.
pub fn parse_cli_rate_limit_hint(stderr: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(stderr).ok()?.to_ascii_lowercase();
    if !text.contains("429") {
        return None;
    }
    for token in ["retry-after", "retry_after", "retry after", "retry in"] {
        if let Some(at) = text.find(token) {
            let digits: String = text[at + token.len()..]
                .chars()
                .skip_while(|c| !c.is_ascii_digit())
                .take_while(|c| c.is_ascii_digit())
                .collect();
            return Some(parse_delay_seconds(&digits).unwrap_or(60.0));
        }
    }
    Some(60.0)
}
