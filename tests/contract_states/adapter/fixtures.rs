/// One representative fact per (family, subcase). Subcase disambiguates facts
/// of the same family that drive different transitions.
fn adapter_facts(key: &str, source_sha256: &str) -> Vec<(&'static str, GatewayFact)> {
    vec![
        (
            "",
            GatewayFact::RecheckConfirmed {
                key: key.to_string(),
                delivery_id: "delivery-1".into(),
                merge_version: 1,
                source_sha256: source_sha256.to_string(),
            },
        ),
        (
            "",
            GatewayFact::DispatchStarted {
                key: key.to_string(),
            },
        ),
        (
            "",
            GatewayFact::OutcomeUnknown {
                key: key.to_string(),
                attempt: 1,
            },
        ),
        (
            "terminal",
            GatewayFact::ConfirmedAbsent {
                key: key.to_string(),
                attempt: 1,
                http_status: 400,
                retry_after_ms: None,
            },
        ),
        (
            "retryable",
            GatewayFact::ConfirmedAbsent {
                key: key.to_string(),
                attempt: 1,
                http_status: 500,
                retry_after_ms: None,
            },
        ),
        (
            "",
            GatewayFact::StatusNotFound {
                key: key.to_string(),
                attempt: 1,
            },
        ),
        (
            "",
            GatewayFact::StatusRejected {
                key: key.to_string(),
                attempt: 1,
                reason: "rejected".into(),
            },
        ),
        (
            "same",
            GatewayFact::Receipt {
                key: key.to_string(),
                receipt_id: "R-same".into(),
                source_sha256: source_sha256.to_string(),
            },
        ),
        (
            "other",
            GatewayFact::Receipt {
                key: key.to_string(),
                receipt_id: "R-other".into(),
                source_sha256: source_sha256.to_string(),
            },
        ),
        ("", GatewayFact::GatewayOffline { until_ms: 2_000 }),
        ("", GatewayFact::GatewayOnline),
    ]
}

/// Build an authorized Adapter with one submission in a representative state.
fn adapter_with_status(status: SubmissionStatus) -> (Adapter, Writer, String, String) {
    let writer = Writer::new("contract-writer", 1).unwrap();
    let mut adapter = Adapter::new("contract-writer", 1).unwrap();
    let key = submission_key("track-1", "delivery-1", 1);
    let source_sha256 = "a".repeat(64);
    adapter
        .authorize_project(
            &writer,
            ProjectGrant {
                project_id: "track-1".into(),
                authorization_version: 1,
                authorized: true,
            },
            10,
        )
        .unwrap();
    // Representative invariants for each state (exhaustive match: a new
    // variant fails compilation here).
    let (withdrawn, superseded_by_version, official_receipt, next_retry_at_ms) = match status {
        SubmissionStatus::AwaitingRecheck => (false, None, None, None),
        SubmissionStatus::Pending => (false, None, None, None),
        SubmissionStatus::Dispatching => (false, None, None, None),
        SubmissionStatus::RetryScheduled => (false, None, None, Some(50)),
        SubmissionStatus::UncertainAwaitingQuery => (false, None, None, None),
        SubmissionStatus::Paused => (false, None, None, None),
        SubmissionStatus::Reconciled => (
            false,
            None,
            Some(OfficialReceipt {
                desk: String::new(),
                receipt_id: "R-same".into(),
                source_sha256: source_sha256.clone(),
                observed_at_ms: 5,
            }),
            None,
        ),
        SubmissionStatus::FailedTerminal => (false, None, None, None),
        SubmissionStatus::Superseded => (false, Some(2), None, None),
        SubmissionStatus::Withdrawn => (true, None, None, None),
    };
    let submission = Submission {
        key: key.clone(),
        project_id: "track-1".into(),
        delivery_id: "delivery-1".into(),
        merge_version: 1,
        source_sha256: source_sha256.clone(),
        authorization_version: 1,
        origin_event_id: "ev-1".into(),
        status,
        attempts: 1,
        next_retry_at_ms,
        last_error: None,
        official_receipt,
        dispatch_guard_id: None,
        dispatch_guard_work_id: None,
        dispatch_guard_project_id: None,
        dispatch_guard_host_digest: None,
        dispatch_guard_phase: None,
        dispatch_prior_status: None,
        dispatch_prior_attempts: None,
        dispatch_prior_next_retry_at_ms: None,
        dispatch_account: None,
        dispatch_binding: None,
        dispatch_conflicted: false,
        withdrawn,
        superseded_by_version,
        created_at_ms: 1,
        updated_at_ms: 10,
    };
    adapter.submissions.insert(key.clone(), submission);
    adapter.updated_at_ms = 10;
    (adapter, writer, key, source_sha256)
}
