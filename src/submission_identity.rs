//! Deterministic local identity for a Goldbach submission. The remote receipt
//! has its own submission ID, assigned independently by the upstream service.

use crate::goldbach_receipt::submit_key;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::fmt::Write;

// goldbach_host.OUTBOX_NAMESPACE (7f3b8c9e-6c28-4d89-9f7e-2e5b3f8d1a4c) in network byte order.
const OUTBOX_NAMESPACE: [u8; 16] = 0x7f3b8c9e_6c284d89_9f7e2e5b_3f8d1a4c_u128.to_be_bytes();

/// Identifiers persisted together for one Goldbach outbox submission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmissionIdentity {
    pub artifact_sha256: String,
    pub idempotency_key: String,
    pub submission_uuid: String,
}

impl SubmissionIdentity {
    /// Derive the gateway's submit intent from already verified metadata.
    /// Returns None if receipt reconciliation would reject the task ID.
    pub fn derive(
        task_id: &str,
        head: &str,
        submit_format: &str,
        source_sha256: &str,
        kproof_sha256: Option<&str>,
    ) -> Option<Self> {
        let artifact_sha256 =
            submission_artifact_digest(head, submit_format, source_sha256, kproof_sha256);
        let idempotency_key = submit_key(task_id, &artifact_sha256)?;
        let submission_uuid = deterministic_submission_uuid(&idempotency_key)?;
        Some(Self {
            artifact_sha256,
            idempotency_key,
            submission_uuid,
        })
    }
}

/// Match goldbach_gateway._submission_artifact_digest, preserving each field
/// verbatim and encoding an absent certificate hash as the empty string.
pub fn submission_artifact_digest(
    head: &str,
    submit_format: &str,
    source_sha256: &str,
    kproof_sha256: Option<&str>,
) -> String {
    let payload = ascii_json(&[
        head,
        submit_format,
        source_sha256,
        kproof_sha256.unwrap_or(""),
    ]);
    format!("{:x}", Sha256::digest(payload.as_bytes()))
}

fn ascii_json(fields: &[&str]) -> String {
    let json = serde_json::to_string(fields).expect("string arrays are serializable");
    // Python's json.dumps defaults to ensure_ascii=True. It also escapes DEL
    // and emits a pair of lowercase UTF-16 escapes for non-BMP characters.
    if json.bytes().all(|b| b < 0x7f) {
        return json;
    }
    let mut escaped = String::with_capacity(json.len());
    for unit in json.encode_utf16() {
        if unit < 0x7f {
            escaped.push(char::from(unit as u8));
        } else {
            write!(escaped, "\\u{unit:04x}").expect("writing to a string cannot fail");
        }
    }
    escaped
}

/// Match goldbach_host.deterministic_submission_uuid for any nonempty key.
/// UUIDv5 uses the exact UTF-8 key bytes, including any surrounding whitespace.
pub fn deterministic_submission_uuid(idempotency_key: &str) -> Option<String> {
    if idempotency_key.is_empty() {
        return None;
    }
    let mut hash = Sha1::new()
        .chain_update(OUTBOX_NAMESPACE)
        .chain_update(idempotency_key.as_bytes())
        .finalize();
    hash[6] = (hash[6] & 0x0f) | 0x50; // Version 5
    hash[8] = (hash[8] & 0x3f) | 0x80; // RFC variant

    let mut uuid = String::with_capacity(36);
    for (index, byte) in hash[..16].iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            uuid.push('-');
        }
        write!(uuid, "{byte:02x}").expect("writing to a string cannot fail");
    }
    Some(uuid)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fixed outputs from the Python gateway and host helpers on synthetic metadata.
    #[test]
    fn legacy_source_and_kproof_vectors() {
        let head = "b".repeat(40);
        let source = "a".repeat(64);
        let proof = "c".repeat(64);
        for (format, certificate, artifact, key, uuid) in [
            (
                "source",
                None,
                "9334ebaf44fb551ff5b14ca48e1de4d667e639e3f140bc9a3c91318ec700558f",
                "submit:L-demo:e89a3b0dd43bf0bbcd424be3a0c3d07b",
                "29e1ad09-2c49-5114-a957-de57b6461217",
            ),
            (
                "kproof",
                Some(proof.as_str()),
                "d14d762bbef2510c7ef1ec0cb784ae1d27b2bed5654c9539bf54650aeeb006e7",
                "submit:L-demo:0eb632400ed6f6aad42398ac038357eb",
                "bbe19d0b-7680-5881-9b1e-afb036369e7b",
            ),
        ] {
            let identity =
                SubmissionIdentity::derive("L-demo", &head, format, &source, certificate).unwrap();
            assert_eq!(identity.artifact_sha256, artifact);
            assert_eq!(identity.idempotency_key, key);
            assert_eq!(identity.submission_uuid, uuid);
        }
    }

    #[test]
    fn missing_and_empty_certificate_hashes_match_within_the_same_task() {
        let head = "b".repeat(40);
        let source = "a".repeat(64);
        let derive =
            |task, proof| SubmissionIdentity::derive(task, &head, "source", &source, proof);
        let original = derive("L-demo", None).unwrap();
        assert_eq!(derive("L-demo", Some("")).unwrap(), original);
        let other = derive("L-other", None).unwrap();
        assert_eq!(other.artifact_sha256, original.artifact_sha256);
        assert_ne!(other.idempotency_key, original.idempotency_key);
        assert_ne!(other.submission_uuid, original.submission_uuid);
        assert!(derive("", None).is_none());
    }

    #[test]
    fn artifact_binds_each_field_independently() {
        let original = submission_artifact_digest("head", "kproof", "src", Some("cert"));
        for (head, format, source, proof) in [
            ("head2", "kproof", "src", "cert"),
            ("head", "source", "src", "cert"),
            ("head", "kproof", "src2", "cert"),
            ("head", "kproof", "src", "cert2"),
        ] {
            assert_ne!(
                submission_artifact_digest(head, format, source, Some(proof)),
                original
            );
        }
    }

    #[test]
    fn artifact_matches_python_json_escaping_without_normalization() {
        let head = "H\"\\/\u{08}\u{0c}\n\r\t\0\u{1f}\u{7f}雪😀";
        assert_eq!(
            submission_artifact_digest(head, "source", " Ab C ", None),
            "98a964d17e68b4c010969ec2d43f26a3a027aa8bdf3b7f96c3c458b0451ac020"
        );
    }

    #[test]
    fn legacy_receipt_fixture_reproduces_the_stored_uuid() {
        let key = submit_key("L-demo", &"a".repeat(64)).unwrap();
        assert_eq!(key, "submit:L-demo:5bd862ab97cb0133363a7c0568b26606");
        assert_eq!(
            deterministic_submission_uuid(&key).as_deref(),
            Some("07a90a3e-3e70-5bd5-b07f-8d821156c153")
        );
    }

    #[test]
    fn uuid_uses_the_unmodified_utf8_key_and_rejects_only_empty_input() {
        assert_eq!(deterministic_submission_uuid(""), None);
        assert_eq!(
            deterministic_submission_uuid(" ").as_deref(),
            Some("5219880e-647a-5987-a8d5-29b1212dab23")
        );
        assert_eq!(
            deterministic_submission_uuid(" submit:L-雪:😀 ").as_deref(),
            Some("4b389ec9-1d55-58b9-be9d-76d4e682ac2a")
        );
    }
}
