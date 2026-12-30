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
