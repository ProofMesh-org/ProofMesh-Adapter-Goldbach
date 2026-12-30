use super::*;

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
