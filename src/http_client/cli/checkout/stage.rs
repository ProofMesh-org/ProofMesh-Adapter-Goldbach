use super::{git_path_status, hash_checkout_proof, lease_declared_proof_file, run_git};
use crate::http_client::cli::sha256_hex;
use crate::http_client::DispatchTarget;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Prepare the single assigned file in an operator-provisioned dedicated
/// checkout. Allows updating clean tracked stubs or prior committed merge
/// versions and completing interrupted commits, while never clobbering
/// uncommitted user edits, staging unrelated changes, or pushing Git.
pub(in crate::http_client::cli) fn stage_task_file(dir: &Path, target: &DispatchTarget) -> bool {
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
