use super::*;

#[test]
fn origin_validation_blocks_ssrf_spoofing_credentials_and_plaintext() {
    assert!(validate_origin("https://www.goldbach.tech").is_some());
    assert!(validate_origin("http://127.0.0.1:8080").is_some());
    assert!(validate_origin("http://[::1]:8080").is_some());
    assert!(validate_origin("http://localhost:8080").is_some());

    assert!(validate_origin("http://127.evil.example").is_none());
    assert!(validate_origin("http://goldbach.tech").is_none());
    assert!(validate_origin("https://user:pass@goldbach.tech").is_none());
    assert!(validate_origin("https://goldbach.tech/api").is_none());
    assert!(validate_origin("https://goldbach.tech?a=1").is_none());
    assert!(validate_origin("https://goldbach.tech#frag").is_none());
}

#[test]
fn debug_redacts_all_credentials() {
    let cfg = RuntimeConfig {
        db_path: PathBuf::from("/tmp/test.sqlite3"),
        proofmesh_base_url: Url::parse("https://pm.example").unwrap(),
        proofmesh_token: Some("pmt_super_secret_host_token".into()),
        settlement_token: Some("test-settlement-only".into()),
        settlement_sink_url: None,
        goldbach_site: Url::parse("https://www.goldbach.tech").unwrap(),
        goldbach_token: Some("gb_super_secret_site_token".into()),
        goldbach_cli: None,
        gateway_state_dir: None,
        report_secret: Some(b"hmac_super_secret".to_vec()),
        report_signer_uid: Some(42),
        project_id: "goldbach".into(),
        bench_id: "lean4".into(),
        manifest_version: "0.1.0".into(),
        work_kind: "theorem".into(),
        desk: "goldbach".into(),
        desks: vec![],
        goldbach_account: None,
        max_list_pages: DEFAULT_MAX_LIST_PAGES,
        writer_id: "w1".into(),
        writer_epoch: 1,
        full_sync_interval_secs: 300.,
        priority_sync_interval_secs: 15.,
        v4_static_mirror: false,
        import_max: 25,
        import_min_points: 0,
        daemon_interval_secs: 15,
        congestion_threshold_secs: 7200.,
        breaker_false_threshold: 10,
        breaker_lease_threshold: 5,
        breaker_auto_pause: false,
    };
    let rendered = format!("{cfg:?}");
    assert!(!rendered.contains("pmt_super_secret_host_token"));
    assert!(!rendered.contains("test-settlement-only"));
    assert!(!rendered.contains("gb_super_secret_site_token"));
    assert!(!rendered.contains("hmac_super_secret"));
    assert!(rendered.contains("[redacted]"));
}

#[test]
fn settlement_sink_rejects_cross_origin_url() {
    let mut cfg = RuntimeConfig {
        db_path: PathBuf::from("/tmp/test.sqlite3"),
        proofmesh_base_url: Url::parse("https://pm.example").unwrap(),
        proofmesh_token: Some("pmt_secret".into()),
        settlement_token: None,
        settlement_sink_url: Some(
            Url::parse("https://evil.example/api/v4/projects/goldbach/settlements").unwrap(),
        ),
        goldbach_site: Url::parse("https://www.goldbach.tech").unwrap(),
        goldbach_token: None,
        goldbach_cli: None,
        gateway_state_dir: None,
        report_secret: None,
        report_signer_uid: None,
        project_id: "goldbach".into(),
        bench_id: "lean4".into(),
        manifest_version: "0.1.0".into(),
        work_kind: "theorem".into(),
        desk: "goldbach".into(),
        desks: vec![],
        goldbach_account: None,
        max_list_pages: DEFAULT_MAX_LIST_PAGES,
        writer_id: "w1".into(),
        writer_epoch: 1,
        full_sync_interval_secs: 300.,
        priority_sync_interval_secs: 15.,
        v4_static_mirror: false,
        import_max: 25,
        import_min_points: 0,
        daemon_interval_secs: 15,
        congestion_threshold_secs: 7200.,
        breaker_false_threshold: 10,
        breaker_lease_threshold: 5,
        breaker_auto_pause: false,
    };
    assert_eq!(
        cfg.validate(),
        Err(ConfigError::Invalid(
            "PROOFMESH_SETTLEMENT_SINK_URL",
            "must share origin with PROOFMESH_BASE_URL to prevent token leakage",
        ))
    );
    cfg.settlement_sink_url =
        Some(Url::parse("https://pm.example/api/v4/projects/goldbach/settlements").unwrap());
    assert!(cfg.validate().is_ok());
    cfg.settlement_token = Some("settle-only".into());
    assert!(cfg.validate().is_ok());
    for bad in [
        "https://other.example/api/v4/projects/goldbach/settlements",
        "https://pm.example/api/v4/projects/elsewhere/settlements",
        "https://pm.example/api/v4/projects/goldbach/work",
        "https://pm.example/api/v4/projects/goldbach/settlements?extra=1",
        "https://pm.example/api/v4/projects/goldbach/settlements#fragment",
        "https://user@pm.example/api/v4/projects/goldbach/settlements",
        "https://pm.example/custom-sink",
    ] {
        let mut invalid = cfg.clone();
        invalid.settlement_sink_url = Some(Url::parse(bad).unwrap());
        assert!(invalid.validate().is_err(), "{bad}");
    }
    for bad in ["", " ", "contains a space", "a\nb"] {
        let mut invalid = cfg.clone();
        invalid.settlement_token = Some(bad.into());
        assert!(invalid.validate().is_err());
    }
    cfg.settlement_sink_url = None;
    assert!(cfg.validate().is_err());
    cfg.settlement_token = None;
    cfg.settlement_sink_url = Some(Url::parse("https://pm.example/custom-sink").unwrap());
    assert!(cfg.validate().is_ok());
}

#[test]
fn validates_multi_desk_account_and_max_list_pages() {
    let mut cfg = RuntimeConfig {
        db_path: PathBuf::from("/tmp/test.sqlite3"),
        proofmesh_base_url: Url::parse("https://pm.example").unwrap(),
        proofmesh_token: Some("pmt_secret".into()),
        settlement_token: None,
        settlement_sink_url: None,
        goldbach_site: Url::parse("https://www.goldbach.tech").unwrap(),
        goldbach_token: None,
        goldbach_cli: None,
        gateway_state_dir: None,
        report_secret: None,
        report_signer_uid: None,
        project_id: "goldbach".into(),
        bench_id: "lean4".into(),
        manifest_version: "0.1.0".into(),
        work_kind: "theorem".into(),
        desk: "goldbach".into(),
        desks: vec!["goldbach".into(), "erdos".into()],
        goldbach_account: None,
        max_list_pages: DEFAULT_MAX_LIST_PAGES,
        writer_id: "w1".into(),
        writer_epoch: 1,
        full_sync_interval_secs: 300.,
        priority_sync_interval_secs: 15.,
        v4_static_mirror: false,
        import_max: 25,
        import_min_points: 0,
        daemon_interval_secs: 15,
        congestion_threshold_secs: 7200.,
        breaker_false_threshold: 10,
        breaker_lease_threshold: 5,
        breaker_auto_pause: false,
    };
    assert_eq!(
        cfg.validate(),
        Err(ConfigError::Invalid(
            "PROOFMESH_GOLDBACH_ACCOUNT",
            "required in multi-desk mode to bind lease handles",
        ))
    );
    cfg.goldbach_account = Some("   ".into());
    assert_eq!(
        cfg.validate(),
        Err(ConfigError::Invalid(
            "PROOFMESH_GOLDBACH_ACCOUNT",
            "must not be blank when set",
        ))
    );
    cfg.goldbach_account = Some("team".into());
    assert!(cfg.validate().is_ok());

    cfg.max_list_pages = 0;
    assert_eq!(
        cfg.validate(),
        Err(ConfigError::Invalid(
            "PROOFMESH_ADAPTER_MAX_LIST_PAGES",
            "must be >= 1",
        ))
    );
}
