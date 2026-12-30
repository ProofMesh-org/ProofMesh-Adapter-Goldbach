use super::sha256_hex;
use crate::http_client::{DispatchTarget, MAX_API_RESPONSE_BYTES, MAX_CATALOGUE_OUTPUT_BYTES};
use serde_json::Value;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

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

/// Read a bounded regular non-symlink file inside `checkout` and return its bytes.
pub(super) fn read_regular_bounded(checkout: &Path, path: &Path, limit: u64) -> Option<Vec<u8>> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > limit {
        return None;
    }
    let canon = path.canonicalize().ok()?;
    if !canon.starts_with(checkout) {
        return None;
    }
    let file = std::fs::File::open(&canon).ok()?;
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= limit).then_some(bytes)
}

/// Verify `.git` inside `checkout` is a real non-symlink directory contained in `checkout`.
pub(super) fn verified_git_dir(checkout: &Path) -> Option<PathBuf> {
    let git_dir = checkout.join(".git");
    let meta = std::fs::symlink_metadata(&git_dir).ok()?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return None;
    }
    let canon_checkout = checkout.canonicalize().ok()?;
    let canon_git = git_dir.canonicalize().ok()?;
    if canon_git.parent() != Some(canon_checkout.as_path()) || !canon_git.is_dir() {
        return None;
    }
    Some(canon_git)
}

pub(super) fn git_head_sha(checkout: &Path) -> Option<String> {
    verified_git_dir(checkout)?;
    let out = run_git(
        checkout,
        &[
            std::ffi::OsStr::new("rev-parse"),
            std::ffi::OsStr::new("HEAD"),
        ],
    )?;
    if !out.status.success() {
        return None;
    }
    let sha = std::str::from_utf8(&out.stdout).ok()?.trim();
    if sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(sha.to_ascii_lowercase())
    } else {
        None
    }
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

pub(super) fn matches_lease(dir: &Path, target: &DispatchTarget) -> bool {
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

pub(super) fn lease_declared_proof_file(checkout: &Path) -> Option<PathBuf> {
    let lease = checkout_lease(checkout)?;
    let rel = lease["gap"]["file"].as_str()?;
    safe_checkout_subpath(checkout, rel)
}

/// Hash the proof file actually present on disk in `checkout` (checking lease
/// `gap.file` first, then staged `proof.lean`).
pub(super) fn hash_checkout_proof(checkout: &Path) -> Option<String> {
    let candidate =
        lease_declared_proof_file(checkout).unwrap_or_else(|| checkout.join("proof.lean"));
    let bytes = read_regular_bounded(checkout, &candidate, MAX_CATALOGUE_OUTPUT_BYTES)?;
    Some(sha256_hex(&bytes))
}

/// Verify or stage `target.content` inside `checkout` and return the verified
/// SHA-256 computed from the file on disk.
pub(super) fn verify_or_stage_checkout_proof(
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

fn run_git(dir: &Path, args: &[&std::ffi::OsStr]) -> Option<std::process::Output> {
    let path = std::env::var_os("PATH")
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| std::ffi::OsString::from("/usr/local/bin:/usr/bin:/bin"));
    Command::new("git")
        .current_dir(dir)
        .env_clear()
        .env("PATH", path)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=ProofMesh",
            "-c",
            "user.email=proofmesh@localhost",
        ])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .ok()
}

fn git_path_status(dir: &Path, rel: &Path) -> Option<Vec<u8>> {
    let out = run_git(
        dir,
        &[
            std::ffi::OsStr::new("status"),
            std::ffi::OsStr::new("--porcelain"),
            std::ffi::OsStr::new("--ignored=matching"),
            std::ffi::OsStr::new("--"),
            rel.as_os_str(),
        ],
    )?;
    out.status.success().then_some(out.stdout)
}

/// Prepare the single assigned file in an operator-provisioned dedicated
/// checkout. Allows updating clean tracked stubs or prior committed merge
/// versions and completing interrupted commits, while never clobbering
/// uncommitted user edits, staging unrelated changes, or pushing Git.
pub(super) fn stage_task_file(dir: &Path, target: &DispatchTarget) -> bool {
    use std::io::Write;
    if target.content.is_empty() || sha256_hex(target.content.as_bytes()) != target.source_sha256 {
        return false;
    }
    let Some(file) = lease_declared_proof_file(dir) else {
        return false;
    };
    let Ok(rel) = file.strip_prefix(dir) else {
        return false;
    };
    if !rel.starts_with("lean")
        || rel.components().count() < 3
        || rel.extension().is_none_or(|ext| ext != "lean")
        || rel
            .components()
            .any(|c| c.as_os_str().to_str().is_none_or(|s| s.starts_with('.')))
    {
        return false;
    }
    let Some(parent) = file.parent() else {
        return false;
    };
    if parent.canonicalize().ok().as_deref() != Some(parent) || !parent.starts_with(dir) {
        return false;
    }
    let Some(status_before) = git_path_status(dir, rel) else {
        return false;
    };
    if status_before.starts_with(b"!!") {
        return false;
    }
    let dirty = !status_before.is_empty();

    enum StageWrite {
        Create,
        Replace,
        CommitOnly,
    }
    let write_mode = match file.symlink_metadata() {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return false;
            }
            let matches = hash_checkout_proof(dir).as_deref() == Some(&target.source_sha256);
            match (dirty, matches) {
                (false, true) => return true,
                (true, false) => return false,
                (true, true) => StageWrite::CommitOnly,
                (false, false) => StageWrite::Replace,
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && !dirty => StageWrite::Create,
        Err(_) => return false,
    };

    match write_mode {
        StageWrite::Replace => {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let tmp = parent.join(format!(".pm-stage-{}-{nonce}.tmp", std::process::id()));
            let Ok(mut out) = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
            else {
                return false;
            };
            if out.write_all(target.content.as_bytes()).is_err() || out.sync_all().is_err() {
                drop(out);
                let _ = std::fs::remove_file(&tmp);
                return false;
            }
            drop(out);
            if !file
                .symlink_metadata()
                .is_ok_and(|m| !m.file_type().is_symlink() && m.is_file())
                || std::fs::rename(&tmp, &file).is_err()
            {
                let _ = std::fs::remove_file(&tmp);
                return false;
            }
        }
        StageWrite::Create => {
            let Ok(mut out) = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&file)
            else {
                return false;
            };
            if out.write_all(target.content.as_bytes()).is_err() || out.sync_all().is_err() {
                drop(out);
                let _ = std::fs::remove_file(&file);
                return false;
            }
        }
        StageWrite::CommitOnly => {}
    }

    let add_ok = run_git(
        dir,
        &[
            std::ffi::OsStr::new("add"),
            std::ffi::OsStr::new("--"),
            rel.as_os_str(),
        ],
    )
    .is_some_and(|out| out.status.success());
    if !add_ok {
        return false;
    }
    let Some(status_after_add) = git_path_status(dir, rel) else {
        return false;
    };
    if !status_after_add.is_empty() {
        let commit_ok = run_git(
            dir,
            &[
                std::ffi::OsStr::new("commit"),
                std::ffi::OsStr::new("--only"),
                std::ffi::OsStr::new("-m"),
                std::ffi::OsStr::new("Submit verified Lean proof"),
                std::ffi::OsStr::new("--"),
                rel.as_os_str(),
            ],
        )
        .is_some_and(|out| out.status.success());
        if !commit_ok {
            return false;
        }
    }
    git_path_status(dir, rel).is_some_and(|s| s.is_empty())
        && hash_checkout_proof(dir).as_deref() == Some(&target.source_sha256)
}
