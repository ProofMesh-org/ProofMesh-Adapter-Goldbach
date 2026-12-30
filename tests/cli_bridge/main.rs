//! Dedicated unit & subprocess fixture tests for `GoldbachCliBridge`:
//! - Path traversal & symlink escape rejection
//! - 16 MiB `catalogue-status` stdout allowance & `Retry-After` 429 parsing
//! - Proof content hashing/staging & `SourceMismatch` protection (no blind echo)
//! - `query_status` `Unavailable` on missing checkout dir, `verdict == "ACCEPTED"` gating,
//!   and `version` fallback so `StagedProblemPass.reportable()` becomes true
//! - Environment secret isolation & Unix process-group kill on timeout

#![cfg(unix)]

mod catalogue;
mod checkout;
mod execution;

use pm_goldbach_adapter::http_client::{
    DispatchTarget, GatewayBridge, GoldbachCliBridge, QueryStatusOutcome, SubmitOutcome,
    TransportError,
};
use pm_goldbach_adapter::problem_pass::StagedProblemPass;
use reqwest::Url;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn write_fake_cli(dir: &Path, name: &str, body: &str) -> PathBuf {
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

fn make_target(task_id: &str, content: &str, source_sha256: &str) -> DispatchTarget {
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

// Keep this test at the crate root because it invokes itself by exact name.
#[tokio::test]
async fn cli_bridge_stages_and_hashes_proof_enforces_verdict_and_populates_version() {
    // Inject both credentials only in an isolated test process. Mutating this
    // process's environment would race other tests on the Rust test harness.
    if std::env::var("PM_CLI_ISOLATION_FIXTURE").as_deref() != Ok("1") {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cli_bridge_stages_and_hashes_proof_enforces_verdict_and_populates_version",
            ])
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("PM_CLI_ISOLATION_FIXTURE", "1")
            .env("PROOFMESH_TOKEN", "fixture-owner-only")
            .env("PROOFMESH_SETTLEMENT_TOKEN", "fixture-settlement-only")
            .output()
            .unwrap();
        assert!(child.status.success(), "{child:?}");
        assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
        return;
    }
    assert_eq!(
        std::env::var("PROOFMESH_TOKEN").unwrap(),
        "fixture-owner-only"
    );
    assert_eq!(
        std::env::var("PROOFMESH_SETTLEMENT_TOKEN").unwrap(),
        "fixture-settlement-only"
    );
    let tmp = tempfile::tempdir().unwrap();
    let bin_dir = tmp.path().join("bin");
    let state_dir = tmp.path().join("state");
    let gap_dir = state_dir.join("L-demo-gap");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&gap_dir).unwrap();
    let content = "theorem demo_gap : True := True.intro\n";
    let good_sha = sha256_hex(content.as_bytes());

    let mode_file = tmp.path().join("mode.txt");
    let env_dump = tmp.path().join("env.txt");
    let cli = write_fake_cli(
        &bin_dir,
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
    );
    let site = Url::parse("https://www.goldbach.tech").unwrap();
    let bridge = GoldbachCliBridge::new(cli, state_dir.clone(), site).unwrap();

    let wrong_sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    // 1. Tampered delivery content vs source_sha256 is refused BEFORE invoking CLI.
    fs::write(&mode_file, "ok").unwrap();
    let bad_target = make_target("L-demo-gap", content, wrong_sha);
    assert_eq!(
        bridge.submit(&bad_target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "content_digest_mismatch",
        }
    );

    // 2. Valid submit stages `proof.lean` and computes SHA from disk; env is scrubbed.
    let target = make_target("L-demo-gap", content, &good_sha);
    let out = bridge.submit(&target).await;
    assert_eq!(
        out,
        SubmitOutcome::Accepted {
            receipt_id: "sub-1".into(),
            source_sha256: good_sha.clone(),
            run_id: None,
            version: Some(2), // bound locally to the verified synchronous send
            total_points: None,
        }
    );
    fs::write(&mode_file, "sync_metadata").unwrap();
    assert_eq!(
        bridge.submit(&target).await,
        SubmitOutcome::Accepted {
            receipt_id: "sub-1".into(),
            source_sha256: good_sha.clone(),
            run_id: Some(11),
            version: Some(2),
            total_points: Some(5.0),
        }
    );
    assert_eq!(
        fs::read_to_string(gap_dir.join("proof.lean")).unwrap(),
        content
    );
    let env_text = fs::read_to_string(&env_dump).unwrap();
    assert!(env_text.contains("GOLDBACH_SITE=https://www.goldbach.tech"));
    assert!(!env_text.contains("PROOFMESH_TOKEN"));
    assert!(!env_text.contains("PROOFMESH_SETTLEMENT_TOKEN"));
    assert!(!env_text.contains("fixture-owner-only"));
    assert!(!env_text.contains("fixture-settlement-only"));

    // 3. A CLI receipt for another source is not accepted as this request's receipt.
    fs::write(&mode_file, "wrong_sha").unwrap();
    assert_eq!(bridge.submit(&target).await, SubmitOutcome::OutcomeUnknown);

    for mode in [
        "submitted_false",
        "checking_id",
        "id_only_accepted",
        "digest_mismatch",
        "version_mismatch",
        "dual_digest_conflict",
        "bad_optional_type",
    ] {
        fs::write(&mode_file, mode).unwrap();
        assert_eq!(
            bridge.submit(&target).await,
            SubmitOutcome::OutcomeUnknown,
            "{mode}"
        );
    }

    // 4. Status with no receipt is ambiguous while work may still be in flight.
    fs::write(&mode_file, "working").unwrap();
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Unavailable
    );

    fs::write(&mode_file, "checking").unwrap();
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Unavailable
    );

    // Ambiguous or contradictory receipt shapes never imply acceptance.
    for mode in [
        "submitted_false",
        "checking_id",
        "id_only_accepted",
        "digest_mismatch",
        "version_mismatch",
        "dual_digest_conflict",
        "bad_optional_type",
    ] {
        fs::write(&mode_file, mode).unwrap();
        assert_eq!(
            bridge.query_status(&target).await,
            QueryStatusOutcome::Unavailable,
            "{mode}"
        );
    }

    fs::write(&mode_file, "rejected").unwrap();
    assert!(matches!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Rejected { ref reason } if reason == "REJECTED"
    ));

    for not_found_mode in ["not_found_claimed", "not_found_expired"] {
        fs::write(&mode_file, not_found_mode).unwrap();
        assert_eq!(
            bridge.query_status(&target).await,
            QueryStatusOutcome::NotFound,
            "{not_found_mode}"
        );
    }

    fs::write(&mode_file, "accepted").unwrap();
    let found = bridge.query_status(&target).await;
    assert_eq!(
        found,
        QueryStatusOutcome::Found {
            receipt_id: "sub-1".into(),
            source_sha256: good_sha.clone(),
            run_id: Some(11),
            version: Some(2),
            total_points: Some(5.0),
        }
    );
    // Confirm the recovered metadata produces a `reportable()` StagedProblemPass!
    if let QueryStatusOutcome::Found {
        receipt_id,
        run_id,
        version,
        total_points,
        ..
    } = found
    {
        let pass = StagedProblemPass {
            receipt_key: receipt_id,
            task_id: "L-demo-gap".into(),
            desk: Some("D1".into()),
            ratio_vector: BTreeMap::from([("alice".into(), 1.0)]),
            captured_at: 100.0,
            gap: Some("L-demo-gap".into()),
            run_id,
            version,
            total_points,
            ..Default::default()
        };
        assert!(pass.reportable());
    }

    // Confirmed ACCEPTED status also accepts verification_run_id / points_awarded / points_locked.
    fs::write(&mode_file, "accepted_awarded").unwrap();
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Found {
            receipt_id: "sub-1".into(),
            source_sha256: good_sha.clone(),
            run_id: Some(19),
            version: Some(2),
            total_points: Some(7.5),
        }
    );
    fs::write(&mode_file, "accepted_locked").unwrap();
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Found {
            receipt_id: "sub-1".into(),
            source_sha256: good_sha.clone(),
            run_id: Some(23),
            version: Some(2),
            total_points: Some(12.0),
        }
    );

    // 5. Local checkout bytes cannot stand in for missing remote digest evidence.
    fs::write(&mode_file, "accepted").unwrap();
    fs::write(
        gap_dir.join("proof.lean"),
        "theorem tampered : False := sorry\n",
    )
    .unwrap();
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Found {
            receipt_id: "sub-1".into(),
            source_sha256: good_sha.clone(),
            run_id: Some(11),
            version: Some(2),
            total_points: Some(5.0),
        }
    );
}
