use sha2::{Digest, Sha256};

const HMAC_BLOCK: usize = 64;

/// HMAC-SHA256 over `message`, hex-encoded (RFC 4231 verified).
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    let mut key_bytes: Vec<u8> = if key.len() > HMAC_BLOCK {
        Sha256::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    key_bytes.resize(HMAC_BLOCK, 0);
    let inner_key: Vec<u8> = key_bytes.iter().map(|byte| byte ^ 0x36).collect();
    let outer_key: Vec<u8> = key_bytes.iter().map(|byte| byte ^ 0x5c).collect();
    let mut inner = Sha256::new();
    inner.update(&inner_key);
    inner.update(message);
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(&outer_key);
    outer.update(inner_hash);
    outer
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `X-PM-Time` and `X-PM-Signature` header values for `method\npath\ntime\nbody`.
pub fn sign_headers(
    secret: &[u8],
    method: &str,
    path: &str,
    unix_time: u64,
    body: &str,
) -> (String, String) {
    let message = format!("{method}\n{path}\n{unix_time}\n{body}");
    (
        unix_time.to_string(),
        hmac_sha256_hex(secret, message.as_bytes()),
    )
}
