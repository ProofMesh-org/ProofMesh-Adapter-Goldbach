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
