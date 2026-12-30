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
