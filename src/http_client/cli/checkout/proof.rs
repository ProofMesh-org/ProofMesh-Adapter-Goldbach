use super::{lease_declared_proof_file, read_regular_bounded};
use crate::http_client::cli::sha256_hex;
use crate::http_client::{DispatchTarget, MAX_CATALOGUE_OUTPUT_BYTES};
use std::path::Path;

/// Hash the proof file actually present on disk in `checkout` (checking lease
/// `gap.file` first, then staged `proof.lean`).
pub(in crate::http_client::cli) fn hash_checkout_proof(checkout: &Path) -> Option<String> {
    let candidate =
        lease_declared_proof_file(checkout).unwrap_or_else(|| checkout.join("proof.lean"));
    let bytes = read_regular_bounded(checkout, &candidate, MAX_CATALOGUE_OUTPUT_BYTES)?;
    Some(sha256_hex(&bytes))
}

/// Verify or stage `target.content` inside `checkout` and return the verified
/// SHA-256 computed from the file on disk.
pub(in crate::http_client::cli) fn verify_or_stage_checkout_proof(
    checkout: &Path,
    target: &DispatchTarget,
) -> Result<String, &'static str> {
    let staged_path = if let Some(lease_file) = lease_declared_proof_file(checkout) {
        lease_file
    } else if target.binding.is_some() {
        return Err("lease_mismatch");
    } else {
        let staged_path = checkout.join("proof.lean");
        if let Ok(meta) = std::fs::symlink_metadata(&staged_path) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err("proof_verification_failed");
            }
        }
        let tmp_path = checkout.join(format!(".proof.lean.tmp.{}", std::process::id()));
        if std::fs::write(&tmp_path, target.content.as_bytes()).is_err() {
            let _ = std::fs::remove_file(&tmp_path);
            return Err("proof_stage_failed");
        }
        if std::fs::rename(&tmp_path, &staged_path).is_err() {
            let _ = std::fs::remove_file(&tmp_path);
            return Err("proof_stage_failed");
        }
        staged_path
    };
    read_regular_bounded(checkout, &staged_path, MAX_CATALOGUE_OUTPUT_BYTES)
        .map(|bytes| sha256_hex(&bytes))
        .filter(|sha| sha == &target.source_sha256)
        .ok_or("proof_verification_failed")
}
