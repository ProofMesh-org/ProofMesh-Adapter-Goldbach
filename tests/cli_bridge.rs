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
use std::collections::{BTreeMap, BTreeSet};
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
        binding: None,
        allow_claim: false,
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
        assert_eq!(
            bridge.submit(&target).await,
            SubmitOutcome::LocalPreconditionFailed {
                reason: "invalid_checkout",
            }
        );
        assert_eq!(
            bridge.query_status(&target).await,
            QueryStatusOutcome::Unavailable
        );
    }

    // Symlink inside state_dir escaping to outside_dir must also be rejected!
    symlink(&outside_dir, state_dir.join("L-symlink-escape")).unwrap();
    let sym_target = make_target("L-symlink-escape", content, &sha);
    assert_eq!(
        bridge.submit(&sym_target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "invalid_checkout",
        }
    );
    assert_eq!(
        bridge.query_status(&sym_target).await,
        QueryStatusOutcome::Unavailable
    );

    // Missing (unmounted) checkout dir MUST return Unavailable on query_status (never NotFound),
    // and a distinct local deferral on submit for a valid gap ID.
    let missing_target = make_target("L-unmounted-gap", content, &sha);
    assert_eq!(
        bridge.submit(&missing_target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "checkout_unmounted",
        }
    );
    assert_eq!(
        bridge.query_status(&missing_target).await,
        QueryStatusOutcome::Unavailable
    );
}

#[tokio::test]
async fn cli_that_cannot_start_is_distinct_from_a_failed_command() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    fs::create_dir_all(state.join("L-no-spawn")).unwrap();
    let cli = write_fake_cli(tmp.path(), "offline-cli", "exit 1");
    let bridge = GoldbachCliBridge::new(
        cli.clone(),
        state,
        Url::parse("http://127.0.0.1:1").unwrap(),
    )
    .unwrap();
    let content = "theorem local : True := trivial";
    let target = make_target("L-no-spawn", content, &sha256_hex(content.as_bytes()));
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        bridge.submit(&target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "cli_spawn_failed"
        }
    );
    fs::set_permissions(&cli, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(bridge.submit(&target).await, SubmitOutcome::OutcomeUnknown);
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

#[tokio::test]
async fn desk_claim_stages_only_its_lean_file_and_waits_for_acceptance() {
    let temp = tempfile::tempdir().unwrap();
    let state = temp.path().join("state");
    let repo = state.join("L-erdos-test");
    fs::create_dir_all(repo.join("lean/Conjectures/Erdos")).unwrap();
    assert!(std::process::Command::new("git")
        .args(["init", "-q"])
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());
    let cli = write_fake_cli(
        temp.path(),
        "desk",
        r#"
case "$1" in
claim)
    test "$2" = "L-erdos-test"
    test "$3" = "--problem"
    test "$4" = "erdos"
    echo '{"problem":"erdos","handle":"team","gap":{"id":"L-erdos-test","file":"lean/Conjectures/Erdos/Test.lean"}}' > .git/goldbach-lease.json
    ;;
submit)
    test "$#" -eq 5
    test "$2" = "--model"
    test "$4" = "--harness"
    test "$(git ls-tree --name-only -r HEAD)" = "lean/Conjectures/Erdos/Test.lean"
    echo '{"submitted":true,"gap":"L-erdos-test","submission_id":"registration"}'
    ;;
status)
    git rev-parse HEAD >/dev/null
    echo '{"submission_id":"registration","gap":"L-erdos-test","state":"accepted"}'
    ;;
esac"#,
    );
    let bridge =
        GoldbachCliBridge::new(cli, state, Url::parse("https://www.goldbach.tech").unwrap())
            .unwrap();
    assert!(!bridge.checkout_ready("L-unmounted"));
    assert!(bridge.checkout_ready("L-erdos-test"));
    let body = "theorem Conjectures.Erdos.Test : True := by trivial";
    let mut target = make_target("L-erdos-test", body, &sha256_hex(body.as_bytes()));
    target.binding = Some(("erdos".into(), "team".into()));
    target.allow_claim = true;
    assert_eq!(bridge.submit(&target).await, SubmitOutcome::OutcomeUnknown);
    assert!(matches!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Found { .. }
    ));
    target.binding = Some(("goldbach".into(), "team".into()));
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Unavailable
    );
}

fn run_git_checked(repo: &Path, args: &[&str]) {
    let status = std::process::Command::new("git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@localhost",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?} failed");
}

#[tokio::test]
async fn stage_task_file_handles_stubs_version_upgrades_dirty_edits_crash_recovery_and_paths() {
    let temp = tempfile::tempdir().unwrap();
    let state = temp.path().join("state");
    let repo = state.join("L-goldbach-stub");
    fs::create_dir_all(repo.join("lean/Goldbach")).unwrap();
    run_git_checked(&repo, &["init", "-q"]);

    // 1. Seed a clean tracked `sorry` skeleton stub in `lean/Goldbach/Stub.lean`.
    let rel = "lean/Goldbach/Stub.lean";
    let stub = "theorem Goldbach.Stub : True := by sorry\n";
    fs::write(repo.join(rel), stub).unwrap();
    run_git_checked(&repo, &["add", rel]);
    run_git_checked(&repo, &["commit", "-m", "seed sorry stub"]);

    // Write lease pointing to `lean/Goldbach/Stub.lean`.
    fs::write(
        repo.join(".git/goldbach-lease.json"),
        r#"{"problem":"goldbach","handle":"team","gap":{"id":"L-goldbach-stub","file":"lean/Goldbach/Stub.lean"}}"#,
    )
    .unwrap();

    let cli = write_fake_cli(
        temp.path(),
        "goldbach-stage",
        r#"
case "$1" in
submit)
    test -z "$(git status --porcelain -- lean/Goldbach/Stub.lean)"
    echo '{"submission_id":"sub-stage","gap":"L-goldbach-stub","verdict":"ACCEPTED"}'
    ;;
esac"#,
    );
    let bridge = GoldbachCliBridge::new(
        cli.clone(),
        state.clone(),
        Url::parse("https://www.goldbach.tech").unwrap(),
    )
    .unwrap();

    // Clean tracked stub MUST be overwritten & committed cleanly (NOT 409!).
    let v1 = "theorem Goldbach.Stub : True := by trivial\n";
    let mut target_v1 = make_target("L-goldbach-stub", v1, &sha256_hex(v1.as_bytes()));
    target_v1.merge_version = 1;
    target_v1.binding = Some(("goldbach".into(), "team".into()));
    assert!(matches!(
        bridge.submit(&target_v1).await,
        SubmitOutcome::Accepted { .. }
    ));
    assert_eq!(fs::read_to_string(repo.join(rel)).unwrap(), v1);

    // 2. Subsequent `merge_version = 2` on the same clean checkout MUST overwrite & commit cleanly.
    let v2 = "theorem Goldbach.Stub : True := True.intro\n";
    let mut target_v2 = make_target("L-goldbach-stub", v2, &sha256_hex(v2.as_bytes()));
    target_v2.merge_version = 2;
    target_v2.binding = Some(("goldbach".into(), "team".into()));
    assert!(matches!(
        bridge.submit(&target_v2).await,
        SubmitOutcome::Accepted { .. }
    ));
    assert_eq!(fs::read_to_string(repo.join(rel)).unwrap(), v2);

    // 3. Uncommitted dirty user edit with DIFFERENT content MUST defer locally and NOT overwrite!
    let user_wip = "theorem Goldbach.Stub : True := by -- local wip\n  sorry\n";
    fs::write(repo.join(rel), user_wip).unwrap();
    let v3 = "theorem Goldbach.Stub : True := by exact True.intro\n";
    let mut target_v3 = make_target("L-goldbach-stub", v3, &sha256_hex(v3.as_bytes()));
    target_v3.merge_version = 3;
    target_v3.binding = Some(("goldbach".into(), "team".into()));
    assert_eq!(
        bridge.submit(&target_v3).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "proof_stage_failed",
        }
    );
    assert_eq!(fs::read_to_string(repo.join(rel)).unwrap(), user_wip);

    // 4. Crash recovery: if disk already has exact `v3` bytes uncommitted (simulated crash between
    //    write and `git commit`), retry MUST stage & commit cleanly so `git status` is empty!
    fs::write(repo.join(rel), v3).unwrap();
    assert!(matches!(
        bridge.submit(&target_v3).await,
        SubmitOutcome::Accepted { .. }
    ));
    let git_status = std::process::Command::new("git")
        .current_dir(&repo)
        .args(["status", "--porcelain", "--", rel])
        .output()
        .unwrap();
    assert!(
        git_status.stdout.is_empty(),
        "retry must commit previously written uncommitted target file"
    );

    // 5. Reject unsafe paths (`lean/lakefile.lean`, `lean/.lake/Foo.lean`, `lakefile.lean`).
    for bad_rel in ["lean/lakefile.lean", "lean/.lake/Foo.lean", "lakefile.lean"] {
        if let Some(parent) = repo.join(bad_rel).parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(
            repo.join(".git/goldbach-lease.json"),
            format!(
                r#"{{"problem":"goldbach","handle":"team","gap":{{"id":"L-goldbach-stub","file":"{bad_rel}"}}}}"#
            ),
        )
        .unwrap();
        assert!(
            matches!(
                bridge.submit(&target_v3).await,
                SubmitOutcome::LocalPreconditionFailed {
                    reason: "proof_stage_failed",
                }
            ),
            "unsafe path {bad_rel} must be rejected"
        );
    }
}

#[tokio::test]
async fn read_catalogue_enforces_strict_desk_matching() {
    let tmp = tempfile::tempdir().unwrap();
    let bin_dir = tmp.path().join("bin");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    let payload_file = tmp.path().join("catalogue.json");
    let cli = write_fake_cli(
        &bin_dir,
        "goldbach-desk",
        &format!("cat \"{}\"", payload_file.display()),
    );
    let site = Url::parse("https://www.goldbach.tech").unwrap();
    let legacy_bridge =
        GoldbachCliBridge::new(cli.clone(), state_dir.clone(), site.clone()).unwrap();
    let strict_bridge = GoldbachCliBridge::new(cli, state_dir, site)
        .unwrap()
        .with_strict_desk(true);

    let rev = "0123456789abcdef0123456789abcdef01234567";

    // Missing `desk`: allowed only for legacy single-desk `goldbach`, rejected for `erdos` and strict mode!
    fs::write(
        &payload_file,
        format!(r#"{{"catalogue_revision":"{rev}","gaps":[]}}"#),
    )
    .unwrap();
    assert!(legacy_bridge.read_catalogue("goldbach").await.is_ok());
    assert!(matches!(
        legacy_bridge.read_catalogue("erdos").await,
        Err(TransportError::Decode)
    ));
    assert!(matches!(
        strict_bridge.read_catalogue("goldbach").await,
        Err(TransportError::Decode)
    ));

    // Wrong desk, wrong case, non-string/non-object desk, and malformed desk objects are ALWAYS rejected.
    for bad in [
        format!(r#"{{"desk":"goldbach","catalogue_revision":"{rev}","gaps":[]}}"#),
        format!(r#"{{"desk":"Erdos","catalogue_revision":"{rev}","gaps":[]}}"#),
        format!(r#"{{"desk":123,"catalogue_revision":"{rev}","gaps":[]}}"#),
        format!(r#"{{"desk":null,"catalogue_revision":"{rev}","gaps":[]}}"#),
        format!(r#"{{"desk":{{}},"catalogue_revision":"{rev}","gaps":[]}}"#),
        format!(
            r#"{{"desk":{{"assignments":{{}},"problem":"goldbach"}},"catalogue_revision":"{rev}","gaps":[]}}"#
        ),
    ] {
        fs::write(&payload_file, &bad).unwrap();
        assert!(
            matches!(
                legacy_bridge.read_catalogue("erdos").await,
                Err(TransportError::Decode)
            ),
            "bad manifest must fail decode: {bad}"
        );
    }

    // Matching string desk AND live goldbach-proofs-cli object desk succeed in both modes.
    for good in [
        format!(r#"{{"desk":"erdos","catalogue_revision":"{rev}","gaps":[]}}"#),
        format!(r#"{{"desk":{{"assignments":{{}}}},"catalogue_revision":"{rev}","gaps":[]}}"#),
    ] {
        fs::write(&payload_file, &good).unwrap();
        assert!(
            legacy_bridge.read_catalogue("erdos").await.is_ok(),
            "{good}"
        );
        assert!(
            strict_bridge.read_catalogue("erdos").await.is_ok(),
            "{good}"
        );
    }
}

#[tokio::test]
async fn query_status_blocks_stale_prior_receipts_mutated_head_empty_handle_and_git_symlink() {
    let temp = tempfile::tempdir().unwrap();
    let state = temp.path().join("state");
    let repo = state.join("L-erdos-stale");
    fs::create_dir_all(repo.join("lean/Conjectures/Erdos")).unwrap();
    run_git_checked(&repo, &["init", "-q"]);
    let rel = "lean/Conjectures/Erdos/Stale.lean";
    let v1 = "theorem Conjectures.Erdos.Stale : True := by sorry\n";
    fs::write(repo.join(rel), v1).unwrap();
    run_git_checked(&repo, &["add", rel]);
    run_git_checked(&repo, &["commit", "-m", "seed v1"]);
    fs::write(
        repo.join(".git/goldbach-lease.json"),
        r#"{"problem":"erdos","handle":"team","gap":{"id":"L-erdos-stale","file":"lean/Conjectures/Erdos/Stale.lean"}}"#,
    )
    .unwrap();

    let status_file = temp.path().join("status.json");
    let cli = write_fake_cli(
        temp.path(),
        "goldbach-stale",
        &format!(
            r#"
case "$1" in
submit)
    echo '{{"submitted":true,"gap":"L-erdos-stale","submission_id":"sub-v2"}}'
    ;;
status)
    cat "{}"
    ;;
esac"#,
            status_file.display()
        ),
    );
    let bridge = GoldbachCliBridge::new(
        cli,
        state.clone(),
        Url::parse("https://www.goldbach.tech").unwrap(),
    )
    .unwrap();

    let v2 = "theorem Conjectures.Erdos.Stale : True := by trivial\n";
    let mut target = make_target("L-erdos-stale", v2, &sha256_hex(v2.as_bytes()));
    target.merge_version = 2;
    target.binding = Some(("erdos".into(), "team".into()));
    target.previous_receipt_ids.insert("sub-v1".into());

    // Empty account must never bypass matches_lease.
    let mut empty_acct = target.clone();
    empty_acct.binding = Some(("erdos".into(), String::new()));
    assert_eq!(
        bridge.submit(&empty_acct).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "lease_mismatch",
        }
    );
    assert_eq!(
        bridge.query_status(&empty_acct).await,
        QueryStatusOutcome::Unavailable
    );

    // Submit v2 records `.git/pm-dispatch-attempt.json` with registration_id="sub-v2".
    assert_eq!(bridge.submit(&target).await, SubmitOutcome::OutcomeUnknown);
    assert!(repo.join(".git/pm-dispatch-attempt.json").is_file());

    // Stale v1 receipt (accepted, rejected, OR released) MUST remain Unavailable!
    for stale_payload in [
        r#"{"submission_id":"sub-v1","gap":"L-erdos-stale","state":"accepted"}"#,
        r#"{"submission_id":"sub-v1","gap":"L-erdos-stale","state":"done","verdict":"REJECTED"}"#,
        r#"{"submission_id":"sub-v1","gap":"L-erdos-stale","state":"released"}"#,
        r#"{"submission_id":"sub-other","gap":"L-erdos-stale","state":"accepted"}"#,
    ] {
        fs::write(&status_file, stale_payload).unwrap();
        assert_eq!(
            bridge.query_status(&target).await,
            QueryStatusOutcome::Unavailable,
            "stale payload must not match: {stale_payload}"
        );
    }

    // Matching registration_id with intact Git HEAD succeeds.
    fs::write(
        &status_file,
        r#"{"submission_id":"sub-v2","gap":"L-erdos-stale","handle":"team","state":"accepted"}"#,
    )
    .unwrap();
    assert!(matches!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Found { ref receipt_id, .. } if receipt_id == "sub-v2"
    ));

    // Mutating Git HEAD invalidates the local attempt fallback.
    fs::write(repo.join("unrelated.txt"), "bump\n").unwrap();
    run_git_checked(&repo, &["add", "unrelated.txt"]);
    run_git_checked(&repo, &["commit", "-m", "mutate head"]);
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Unavailable
    );

    // `.git` symlink is rejected fail-closed.
    let outside_git = temp.path().join("outside-git");
    fs::create_dir_all(&outside_git).unwrap();
    let sym_repo = state.join("L-erdos-symgit");
    fs::create_dir_all(&sym_repo).unwrap();
    symlink(&outside_git, sym_repo.join(".git")).unwrap();
    let mut sym_target = make_target("L-erdos-symgit", v2, &sha256_hex(v2.as_bytes()));
    sym_target.binding = Some(("erdos".into(), "team".into()));
    assert_eq!(
        bridge.submit(&sym_target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "lease_mismatch",
        }
    );
    assert_eq!(
        bridge.query_status(&sym_target).await,
        QueryStatusOutcome::Unavailable
    );
}

#[tokio::test]
async fn default_v4_leased_checkout_stages_clean_stub_without_invoking_claim() {
    let temp = tempfile::tempdir().unwrap();
    let state = temp.path().join("state");
    let repo = state.join("L-v4-stub");
    fs::create_dir_all(repo.join("lean/Goldbach")).unwrap();
    run_git_checked(&repo, &["init", "-q"]);
    let rel = "lean/Goldbach/V4Stub.lean";
    fs::write(repo.join(rel), "theorem V4Stub : True := by sorry\n").unwrap();
    run_git_checked(&repo, &["add", rel]);
    run_git_checked(&repo, &["commit", "-m", "seed stub"]);
    fs::write(
        repo.join(".git/goldbach-lease.json"),
        r#"{"problem":"goldbach","handle":"team","gap":{"id":"L-v4-stub","file":"lean/Goldbach/V4Stub.lean"}}"#,
    )
    .unwrap();

    let cli = write_fake_cli(
        temp.path(),
        "goldbach-v4-noclaim",
        r#"
case "$1" in
claim)
    echo "claim must not be called in v4 mode" >&2
    exit 99
    ;;
submit)
    test -z "$(git status --porcelain -- lean/Goldbach/V4Stub.lean)"
    echo '{"submitted":true,"gap":"L-v4-stub","submission_id":"sub-v4-1","verdict":"ACCEPTED"}'
    ;;
esac"#,
    );
    let bridge =
        GoldbachCliBridge::new(cli, state, Url::parse("https://www.goldbach.tech").unwrap())
            .unwrap();
    let proof = "theorem V4Stub : True := by trivial\n";
    let target = make_target("L-v4-stub", proof, &sha256_hex(proof.as_bytes()));
    assert!(!target.allow_claim);
    assert!(matches!(
        bridge.submit(&target).await,
        SubmitOutcome::Accepted { ref receipt_id, .. } if receipt_id == "sub-v4-1"
    ));
    assert_eq!(fs::read_to_string(repo.join(rel)).unwrap(), proof);

    // Dirty uncommitted edits must block the submit without a gateway result.
    fs::write(
        repo.join(rel),
        "theorem V4Stub : True := by -- dirty\n  sorry\n",
    )
    .unwrap();
    let v3 = "theorem V4Stub : True := True.intro\n";
    let mut dirty_target = make_target("L-v4-stub", v3, &sha256_hex(v3.as_bytes()));
    dirty_target.merge_version = 3;
    assert_eq!(
        bridge.submit(&dirty_target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "proof_stage_failed",
        }
    );
}
