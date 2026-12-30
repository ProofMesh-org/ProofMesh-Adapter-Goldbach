mod lease;
mod proof;
mod stage;

pub(super) use lease::{lease_declared_proof_file, matches_lease};
pub(super) use proof::{hash_checkout_proof, verify_or_stage_checkout_proof};
pub(super) use stage::stage_task_file;

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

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
