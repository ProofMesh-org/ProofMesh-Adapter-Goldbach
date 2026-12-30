#[test]
fn scenario_and_try_with_config_reject_invalid_and_unknown_config() {
    let w = writer();
    let base = AdapterConfig::default();
    for bad in [
        AdapterConfig {
            max_attempts: 0,
            ..base.clone()
        },
        AdapterConfig {
            backoff_base_ms: 0,
            ..base.clone()
        },
        AdapterConfig {
            backoff_base_ms: 5_000,
            backoff_max_ms: 1_000,
            ..base.clone()
        },
        AdapterConfig {
            circuit_failure_threshold: 0,
            ..base.clone()
        },
        AdapterConfig {
            circuit_cooldown_ms: 0,
            ..base.clone()
        },
    ] {
        assert!(matches!(
            Adapter::new(&w.id, w.epoch)
                .unwrap()
                .try_with_config(bad.clone()),
            Err(AdapterError::InvalidInput(_))
        ));
        let scenario = Scenario {
            writer: w.clone(),
            config: Some(bad),
            steps: Vec::new(),
        };
        assert!(matches!(
            run_scenario(scenario),
            Err(AdapterError::InvalidInput(_))
        ));
    }

    let unknown_field = r#"{
        "max_attempts": 5,
        "backoff_base_ms": 2000,
        "backoff_max_ms": 300000,
        "circuit_failure_threshold": 3,
        "circuit_cooldown_ms": 30000,
        "extra_flag": true
    }"#;
    assert!(serde_json::from_str::<AdapterConfig>(unknown_field).is_err());
}
