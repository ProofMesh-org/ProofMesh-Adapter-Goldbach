use super::checkout::{git_head_sha, hash_checkout_proof, read_regular_bounded, verified_git_dir};
use super::{optional_str, DispatchAttempt};
use crate::http_client::{DispatchTarget, MAX_API_RESPONSE_BYTES};
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

static ATTEMPT_NONCE: AtomicU64 = AtomicU64::new(1);

pub(super) fn read_dispatch_attempt(checkout: &Path) -> Option<DispatchAttempt> {
    let git_dir = verified_git_dir(checkout)?;
    let bytes = read_regular_bounded(
        checkout,
        &git_dir.join("pm-dispatch-attempt.json"),
        MAX_API_RESPONSE_BYTES,
    )?;
    serde_json::from_slice(&bytes).ok()
}

pub(super) fn write_dispatch_attempt(checkout: &Path, attempt: &DispatchAttempt) -> Result<(), ()> {
    use std::io::Write;
    let git_dir = verified_git_dir(checkout).ok_or(())?;
    let target = git_dir.join("pm-dispatch-attempt.json");
    match std::fs::symlink_metadata(&target) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => return Err(()),
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(()),
    }
    let bytes = serde_json::to_vec(attempt).map_err(|_| ())?;
    let seq = ATTEMPT_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp = git_dir.join(format!(
        ".pm-dispatch-attempt.{}.{seq}.tmp",
        std::process::id()
    ));
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|_| ())?;
    if out.write_all(&bytes).is_err() || out.sync_all().is_err() {
        drop(out);
        let _ = std::fs::remove_file(&tmp);
        return Err(());
    }
    drop(out);
    match std::fs::symlink_metadata(&target) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => {
            let _ = std::fs::remove_file(&tmp);
            return Err(());
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(());
        }
    }
    if std::fs::rename(&tmp, &target).is_err() {
        let _ = std::fs::remove_file(&tmp);
        return Err(());
    }
    Ok(())
}

pub(super) fn read_goldbach_requested(checkout: &Path) -> Option<Value> {
    let git_dir = verified_git_dir(checkout)?;
    let bytes = read_regular_bounded(
        checkout,
        &git_dir.join("goldbach-requested.json"),
        MAX_API_RESPONSE_BYTES,
    )?;
    serde_json::from_slice(&bytes).ok()
}

pub(super) fn attempt_confirms_receipt(
    dir: &Path,
    target: &DispatchTarget,
    attempt: Option<&DispatchAttempt>,
    remote: &Value,
    id: &str,
) -> bool {
    let Some(attempt) = attempt else {
        return false;
    };
    if attempt.submission_key != target.submission_key
        || attempt.task_id != target.task_id
        || attempt.merge_version != target.merge_version
        || attempt.source_sha256 != target.source_sha256
        || attempt.head.is_empty()
    {
        return false;
    }
    if let Some((_, account)) = &target.binding {
        let acct = account.trim();
        let handle = attempt.handle.as_deref();
        if acct.is_empty() || handle.is_none_or(|h| !h.eq_ignore_ascii_case(acct)) {
            return false;
        }
    }
    if git_head_sha(dir).as_deref() != Some(attempt.head.as_str()) {
        return false;
    }
    if hash_checkout_proof(dir).as_deref() != Some(target.source_sha256.as_str()) {
        return false;
    }
    let Ok(remote_head) = optional_str(remote, "head") else {
        return false;
    };
    let Ok(remote_commit) = optional_str(remote, "commit") else {
        return false;
    };
    if remote_head.is_some_and(|h| !h.eq_ignore_ascii_case(&attempt.head))
        || remote_commit.is_some_and(|c| !c.eq_ignore_ascii_case(&attempt.head))
    {
        return false;
    }
    let reg_matches = attempt.registration_id.as_deref() == Some(id);
    let head = attempt.head.as_str();
    let requested_matches = read_goldbach_requested(dir).is_some_and(|req| {
        let req_head = req["head"].as_str();
        req["uploaded"] == true
            && req_head.is_some_and(|h| h.eq_ignore_ascii_case(head))
            && req["submission_id"].as_str().map(str::trim) == Some(id)
    });
    reg_matches || requested_matches
}
