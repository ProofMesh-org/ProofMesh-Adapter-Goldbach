use super::*;
use std::time::{Duration, Instant};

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
