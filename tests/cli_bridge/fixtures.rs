use pm_goldbach_adapter::http_client::DispatchTarget;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn write_fake_cli(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    let script = format!("#!/usr/bin/env bash\nset -euo pipefail\n{body}\n");

    // Linux returns ETXTBSY when a process inherited a writable descriptor for
    // an executable during fork() and another thread immediately execs it.
    // Have a short-lived child create and chmod the script so the test parent
    // never owns a writable descriptor for the executable. This remains safe
    // when unrelated test threads spawn the production CLI concurrently.
    let mut writer = Command::new("/bin/sh")
        .args([
            "-c",
            "set -eu; cat > \"$1\"; chmod 755 \"$1\"",
            "write_fake_cli",
            path.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    writer
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let status = writer.wait().unwrap();
    assert!(status.success(), "fake CLI writer failed: {status}");

    // Keep this metadata check as a useful assertion that the child applied
    // executable permissions before the helper returns.
    let perms = fs::metadata(&path).unwrap().permissions();
    assert_eq!(perms.mode() & 0o777, 0o755);
    path
}

pub(super) fn make_target(task_id: &str, content: &str, source_sha256: &str) -> DispatchTarget {
    DispatchTarget {
        binding: None,
        previous_receipt_ids: BTreeSet::new(),
        submission_key: format!("submit:del-1:{task_id}"),
        task_id: task_id.to_string(),
        delivery_id: "del-1".to_string(),
        merge_version: 2,
        source_sha256: source_sha256.to_string(),
        content: content.to_string(),
        model: "gpt-test".to_string(),
        harness: "proofmesh-v4".to_string(),
    }
}

pub(super) fn write_staging_cli(
    bin_dir: &Path,
    env_dump: &Path,
    mode_file: &Path,
    good_sha: &str,
) -> PathBuf {
    write_fake_cli(
        bin_dir,
        "goldbach",
        &format!(
            r#"
env > "{env_dump}"
mode="$(cat "{mode_file}")"
case "$1" in
  submit)
    test -f proof.lean
    if [ "$mode" = "submitted_false" ]; then
      echo '{{"submitted":false,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2}}'
    elif [ "$mode" = "checking_id" ]; then
      echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"checking"}}'
    elif [ "$mode" = "id_only_accepted" ]; then
      echo '{{"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED"}}'
    elif [ "$mode" = "digest_mismatch" ]; then
      echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","source_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"}}'
    elif [ "$mode" = "version_mismatch" ]; then
      echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","version":3}}'
    elif [ "$mode" = "dual_digest_conflict" ]; then
      echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","content_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","version":2}}'
    elif [ "$mode" = "bad_optional_type" ]; then
      echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","version":"2"}}'
    elif [ "$mode" = "sync_metadata" ]; then
      echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2,"run_id":11,"points":5.0,"points_locked":99.0}}'
    elif [ "$mode" = "wrong_sha" ]; then
      echo '{{"gap":"L-demo-gap","version":2,"submission_id":"sub-1","run_id":11,"points":5.0,"source_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"}}'
    else
      echo '{{"submitted":true,"confidential":true,"gap":"L-demo-gap","submission_id":"sub-1","points_locked":5.0}}'
    fi
    ;;
  status)
    case "$mode" in
      submitted_false) echo '{{"submitted":false,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2}}' ;;
      checking_id) echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","verdict":"checking"}}' ;;
      id_only_accepted) echo '{{"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED"}}' ;;
      digest_mismatch) echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","source_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"}}' ;;
      version_mismatch) echo '{{"submitted":true,"gap":"L-demo-gap","submission_id":"sub-1","version":3}}' ;;
      dual_digest_conflict) echo '{{"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","content_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","version":2}}' ;;
      bad_optional_type) echo '{{"gap":"L-demo-gap","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":"2"}}' ;;
      working) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"working","submission_id":null}}' ;;
      checking) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"checking","submission_id":"sub-1","verdict":null}}' ;;
      rejected) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"done","submission_id":"sub-1","verdict":"REJECTED"}}' ;;
      not_found_claimed) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"claimed","submission_id":null}}' ;;
      not_found_expired) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"expired","submission_id":"sub-1"}}' ;;
      accepted) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"done","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2,"run_id":11,"points":5.0}}' ;;
      accepted_awarded) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"done","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2,"verification_run_id":19,"points_awarded":7.5}}' ;;
      accepted_locked) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"done","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2,"verification_run_id":23,"points_locked":12.0}}' ;;
    esac
    ;;
esac
"#,
            env_dump = env_dump.display(),
            mode_file = mode_file.display(),
            good_sha = good_sha
        ),
    )
}
