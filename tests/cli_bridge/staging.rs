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
    let cli = write_staging_cli(&bin_dir, &env_dump, &mode_file, &good_sha);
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
