use super::*;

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
async fn bound_desk_waits_for_lease_then_stages_only_its_lean_file() {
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
echo "$1" >> .git/cli-calls
case "$1" in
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
    assert_eq!(bridge.check_checkout(&target), Err("lease_mismatch"));
    assert_eq!(
        bridge.submit(&target).await,
        SubmitOutcome::LocalPreconditionFailed {
            reason: "lease_mismatch"
        }
    );
    assert!(!repo.join(".git/cli-calls").exists());

    fs::write(
        repo.join(".git/goldbach-lease.json"),
        r#"{"problem":"erdos","handle":"team","gap":{"id":"L-erdos-test","file":"lean/Conjectures/Erdos/Test.lean"}}"#,
    ).unwrap();
    assert_eq!(bridge.check_checkout(&target), Ok(()));
    assert_eq!(bridge.submit(&target).await, SubmitOutcome::OutcomeUnknown);
    assert!(matches!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Found { .. }
    ));
    assert_eq!(
        fs::read_to_string(repo.join(".git/cli-calls")).unwrap(),
        "submit\nstatus\n"
    );
    target.binding = Some(("goldbach".into(), "team".into()));
    assert_eq!(
        bridge.query_status(&target).await,
        QueryStatusOutcome::Unavailable
    );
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
