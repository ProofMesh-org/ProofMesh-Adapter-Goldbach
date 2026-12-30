use super::{read_regular_bounded, verified_git_dir};
use crate::http_client::{DispatchTarget, MAX_API_RESPONSE_BYTES};
use serde_json::Value;
use std::path::{Component, Path, PathBuf};

/// Validate a relative path within `checkout` without traversal or symlink escape.
fn safe_checkout_subpath(checkout: &Path, rel: &str) -> Option<PathBuf> {
    if rel.is_empty() || rel.contains('\0') {
        return None;
    }
    let rel_path = Path::new(rel);
    if rel_path.is_absolute() {
        return None;
    }
    let mut joined = checkout.to_path_buf();
    for comp in rel_path.components() {
        match comp {
            Component::Normal(part) => joined.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if joined == checkout {
        return None;
    }
    Some(joined)
}

/// Inspect `.git/goldbach-lease.json` inside `checkout` for a declared `gap.file`.
fn checkout_lease(checkout: &Path) -> Option<Value> {
    let git_dir = verified_git_dir(checkout)?;
    let lease_bytes = read_regular_bounded(
        checkout,
        &git_dir.join("goldbach-lease.json"),
        MAX_API_RESPONSE_BYTES,
    )?;
    serde_json::from_slice(&lease_bytes).ok()
}

pub(in crate::http_client::cli) fn matches_lease(dir: &Path, target: &DispatchTarget) -> bool {
    let Some(lease) = checkout_lease(dir) else {
        // Single-desk checkouts may have no lease. An unreadable or invalid
        // lease is not proof that the checkout belongs to Goldbach.
        return target.binding.is_none()
            && dir
                .join(".git/goldbach-lease.json")
                .symlink_metadata()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
    };
    if lease["gap"]["id"] != target.task_id {
        return false;
    }
    let Some((problem, account)) = &target.binding else {
        return lease["problem"] == "goldbach";
    };
    lease["problem"] == *problem
        && !account.trim().is_empty()
        && lease["handle"]
            .as_str()
            .is_some_and(|v| !v.trim().is_empty() && v.eq_ignore_ascii_case(account.trim()))
        && lease_declared_proof_file(dir).is_some()
}

pub(in crate::http_client::cli) fn lease_declared_proof_file(checkout: &Path) -> Option<PathBuf> {
    let lease = checkout_lease(checkout)?;
    let rel = lease["gap"]["file"].as_str()?;
    safe_checkout_subpath(checkout, rel)
}
