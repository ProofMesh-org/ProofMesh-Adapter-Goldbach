//! Dedicated unit & subprocess fixture tests for `GoldbachCliBridge`:
//! - Path traversal & symlink escape rejection
//! - 16 MiB `catalogue-status` stdout allowance & `Retry-After` 429 parsing
//! - Proof content hashing/staging & `SourceMismatch` protection (no blind echo)
//! - `query_status` `Unavailable` on missing checkout dir, `verdict == "ACCEPTED"` gating,
//!   and `version` fallback so `StagedProblemPass.reportable()` becomes true
//! - Environment secret isolation & Unix process-group kill on timeout

#![cfg(unix)]

use pm_goldbach_adapter::http_client::{
    DispatchTarget, GatewayBridge, GoldbachCliBridge, QueryStatusOutcome, SubmitOutcome,
    TransportError,
};
use pm_goldbach_adapter::problem_pass::StagedProblemPass;
use reqwest::Url;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn write_fake_cli(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    fs::write(
        &path,
        format!("#!/usr/bin/env bash\nset -euo pipefail\n{body}\n"),
    )
    .unwrap();
    let mut perms = fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&path, perms).unwrap();
    path
}

fn make_target(task_id: &str, content: &str, source_sha256: &str) -> DispatchTarget {
    DispatchTarget {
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

#[tokio::test]
async fn cli_bridge_blocks_path_traversal_symlink_escape_and_cli_inside_state_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let bin_dir = tmp.path().join("bin");
    let state_dir = tmp.path().join("state");
    let outside_dir = tmp.path().join("outside");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&outside_dir).unwrap();

    // CLI inside state_dir must be rejected.
    let bad_cli = write_fake_cli(&state_dir, "goldbach", "echo '{}'");
    let site = Url::parse("https://www.goldbach.tech").unwrap();
    assert!(GoldbachCliBridge::new(bad_cli, state_dir.clone(), site.clone()).is_err());

    let cli = write_fake_cli(
        &bin_dir,
        "goldbach",
        "echo '{\"submission_id\":\"sub-evil\",\"verdict\":\"ACCEPTED\"}'",
    );
    let bridge = GoldbachCliBridge::new(cli, state_dir.clone(), site).unwrap();

    let content = "theorem ok : True := trivial";
    let sha = sha256_hex(content.as_bytes());

    // Traversal task_id rejected for both submit and query_status (Unavailable, NEVER NotFound!).
    for evil in ["../outside", "L-a/../outside", "/etc", "not-a-gap"] {
        let target = make_target(evil, content, &sha);
        assert!(matches!(
            bridge.submit(&target).await,
            SubmitOutcome::ConfirmedAbsent {
                http_status: 400,
                ..
            }
        ));
        assert_eq!(
            bridge.query_status(&target).await,
            QueryStatusOutcome::Unavailable
        );
    }

    // Symlink inside state_dir escaping to outside_dir must also be rejected!
    symlink(&outside_dir, state_dir.join("L-symlink-escape")).unwrap();
    let sym_target = make_target("L-symlink-escape", content, &sha);
    assert!(matches!(
        bridge.submit(&sym_target).await,
        SubmitOutcome::ConfirmedAbsent {
            http_status: 400,
            ..
        }
    ));
    assert_eq!(
        bridge.query_status(&sym_target).await,
        QueryStatusOutcome::Unavailable
    );

    // Missing (unmounted) checkout dir MUST return Unavailable on query_status (never NotFound).
    let missing_target = make_target("L-unmounted-gap", content, &sha);
    assert_eq!(
        bridge.query_status(&missing_target).await,
        QueryStatusOutcome::Unavailable
    );
}

#[tokio::test]
async fn cli_bridge_stages_and_hashes_proof_enforces_verdict_and_populates_version() {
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
      accepted) echo '{{"gap":"L-demo-gap","kind":"prove","handle":"team","state":"done","submission_id":"sub-1","verdict":"ACCEPTED","source_sha256":"{good_sha}","version":2,"run_id":11,"points":5.0}}' ;;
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
    assert!(matches!(
        bridge.submit(&bad_target).await,
        SubmitOutcome::ConfirmedAbsent {
            http_status: 422,
            ..
        }
    ));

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
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Unavailable
    );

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

    // 5. Local checkout bytes cannot stand in for missing remote digest evidence.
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

#[tokio::test]
async fn cli_bridge_allows_16mib_catalogue_parses_429_retry_after_and_kills_process_group_on_timeout(
) {
    let tmp = tempfile::tempdir().unwrap();
    let bin_dir = tmp.path().join("bin");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    // 1. Catalogue output > 1 MiB (approx 1.3 MiB) succeeds under 16 MiB cap.
    let cli_big = write_fake_cli(
        &bin_dir,
        "goldbach-big",
        r#"
printf '{"catalogue_revision":"0123456789abcdef0123456789abcdef01234567","padding":"'
head -c 1300000 /dev/zero | tr '\0' 'a'
printf '","gaps":[{"id":"L-big-cat","status":"open","points":2}]}\n'
"#,
    );
    let site = Url::parse("https://www.goldbach.tech").unwrap();
    let bridge_big = GoldbachCliBridge::new(cli_big, state_dir.clone(), site.clone()).unwrap();
    let (_, _, active) = bridge_big.read_catalogue("goldbach").await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0]["id"], "L-big-cat");

    // 2. 429 stderr with Retry-After parses the retry window instead of hardcoding 60s.
    let cli_429 = write_fake_cli(
        &bin_dir,
        "goldbach-429",
        "echo 'HTTP 429 Too Many Requests; Retry-After: 45' >&2; exit 1",
    );
    let bridge_429 = GoldbachCliBridge::new(cli_429, state_dir.clone(), site.clone()).unwrap();
    let err = bridge_429.read_catalogue("goldbach").await.unwrap_err();
    assert!(matches!(
        err,
        TransportError::RateLimited { retry_after_secs } if (retry_after_secs - 45.0).abs() < 1e-6
    ));

    // 3. Timeout kills both leader and background descendant holding stdout open promptly!
    let cli_hang = write_fake_cli(&bin_dir, "goldbach-hang", "sleep 30 & wait");
    let bridge_hang = GoldbachCliBridge::new(cli_hang, state_dir, site)
        .unwrap()
        .with_timeouts(
            Duration::from_millis(200),
            Duration::from_millis(200),
            Duration::from_millis(200),
        );
    let start = Instant::now();
    let err = bridge_hang.read_catalogue("goldbach").await.unwrap_err();
    assert!(matches!(err, TransportError::Command("timed out")));
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "timeout must kill process group promptly instead of waiting 30s on descendant pipe"
    );
}
