#[tokio::test]
async fn separate_credential_only_for_roster_and_settlements_never_falls_back_on_rejection() {
    let host = Arc::new(Mutex::new(MockHostState::default()));
    let (url, _h) = spawn_router(mock_host_router(host.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("auth.sqlite3");
    let store = seed_bound_events(&db, &url);
    let mut cfg = test_config(db, &url, "http://127.0.0.1:1");
    cfg.settlement_token = Some("settle-only".into());
    let mut rt = AdapterRuntime::open(cfg).unwrap();
    // The mock initially accepts only the owner token. A fallback would hide the error.
    let rejected = rt.settle_tick(&[], 100.0).await.unwrap();
    assert_eq!(rejected["host_push_errors"], 1);
    assert_eq!(rejected["host_events_pushed"], 0);
    assert_eq!(host.lock().unwrap().settlement_attempts, 1);
    assert_eq!(store.unpushed_ledger_events().unwrap().len(), 2);
    {
        let mut h = host.lock().unwrap();
        h.settlement_token = Some("settle-only");
        h.saw_bad_auth = false;
    }
    let recovered = rt.settle_tick(&[], 200.0).await.unwrap();
    assert_eq!(recovered["host_events_pushed"], 2);
    assert_eq!(recovered["host_push_errors"], 0);
    rt.host.get_project("goldbach").await.unwrap();
    assert!(!host.lock().unwrap().saw_bad_auth);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
}

#[tokio::test]
async fn settle_cli_reads_dedicated_token_and_rejects_blank_without_contacting_host() {
    let state = Arc::new(Mutex::new(MockHostState {
        settlement_token: Some("settle-only"),
        ..Default::default()
    }));
    let (url, _h) = spawn_router(mock_host_router(state.clone())).await;
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("cli.sqlite3");
    let store = seed_bound_events(&db, &url);
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    cmd.env_clear()
        .env("PROOFMESH_BASE_URL", &url)
        .env("PROOFMESH_WRITER_ID", "adapter-1")
        .env("PROOFMESH_PROJECT_ID", "goldbach")
        .env("PROOFMESH_TOKEN", HOST_TOKEN)
        .env(
            "PROOFMESH_SETTLEMENT_SINK_URL",
            format!("{url}/api/v4/projects/goldbach/settlements"),
        )
        .env("PROOFMESH_ADAPTER_DB_PATH", &db)
        .env("PROOFMESH_SETTLEMENT_TOKEN", "")
        .arg("settle");
    // Winsock needs the Windows system directory even for the loopback mock.
    #[cfg(windows)]
    cmd.env("SystemRoot", std::env::var_os("SystemRoot").unwrap());
    let (mut cmd, invalid) = tokio::task::spawn_blocking(move || {
        let out = cmd.output().unwrap();
        (cmd, out)
    })
    .await
    .unwrap();
    assert!(!invalid.status.success());
    assert_eq!(state.lock().unwrap().requests, 0);
    let output = tokio::task::spawn_blocking(move || {
        cmd.env("PROOFMESH_SETTLEMENT_TOKEN", "settle-only")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("settle-only"));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("settle-only"));
    let ack: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(ack["host_events_pushed"], 2);
    assert_eq!(ack["host_push_errors"], 0);
    assert!(store.unpushed_ledger_events().unwrap().is_empty());
    assert!(!state.lock().unwrap().saw_bad_auth);
}
