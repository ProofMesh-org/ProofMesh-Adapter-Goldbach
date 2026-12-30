use super::*;
use pm_goldbach_adapter::adapter::{submission_key, OfficialReceipt, Submission};

/// Canonical contract name for every `SubmissionStatus` variant. Exhaustive by
/// construction: a new variant breaks compilation here.
fn submission_state_name(status: SubmissionStatus) -> &'static str {
    use SubmissionStatus::*;
    match status {
        AwaitingRecheck => "AWAITING_RECHECK",
        Pending => "PENDING",
        Dispatching => "DISPATCHING",
        RetryScheduled => "RETRY_SCHEDULED",
        UncertainAwaitingQuery => "UNCERTAIN_AWAITING_QUERY",
        Paused => "PAUSED",
        Reconciled => "RECONCILED",
        FailedTerminal => "FAILED_TERMINAL",
        Superseded => "SUPERSEDED",
        Withdrawn => "WITHDRAWN",
    }
}

/// All `SubmissionStatus` variants. Adding a variant must also extend this
/// list, but the exhaustive `match` above fails compilation first.
fn submission_states() -> Vec<SubmissionStatus> {
    use SubmissionStatus::*;
    vec![
        AwaitingRecheck,
        Pending,
        Dispatching,
        RetryScheduled,
        UncertainAwaitingQuery,
        Paused,
        Reconciled,
        FailedTerminal,
        Superseded,
        Withdrawn,
    ]
}

/// Family name for every `GatewayFact` variant. Exhaustive by construction: a
/// new fact breaks compilation here until a representative is added below.
fn fact_family(fact: &GatewayFact) -> &'static str {
    match fact {
        GatewayFact::RecheckConfirmed { .. } => "recheck_confirmed",
        GatewayFact::DispatchStarted { .. } => "dispatch_started",
        GatewayFact::OutcomeUnknown { .. } => "outcome_unknown",
        GatewayFact::ConfirmedAbsent { .. } => "confirmed_absent",
        GatewayFact::StatusNotFound { .. } => "status_not_found",
        GatewayFact::StatusRejected { .. } => "status_rejected",
        GatewayFact::Receipt { .. } => "receipt",
        GatewayFact::GatewayOffline { .. } => "gateway_offline",
        GatewayFact::GatewayOnline => "gateway_online",
    }
}

fn effect_kind(effect: &Effect) -> &'static str {
    match effect {
        Effect::None => "none",
        Effect::GatewaySendReady { .. } => "gateway_send_ready",
        Effect::DispatchRecorded { .. } => "dispatch_recorded",
        Effect::QueryGateway { .. } => "query_gateway",
        Effect::RetryScheduled { .. } => "retry_scheduled",
        Effect::Deferred { .. } => "deferred",
        Effect::BlockedByAuthorization { .. } => "blocked_by_authorization",
        Effect::Reconciled { .. } => "reconciled",
        Effect::DeadLettered { .. } => "dead_lettered",
        Effect::Superseded { .. } => "superseded",
        Effect::Withdrawn { .. } => "withdrawn",
        Effect::GatewayOffline { .. } => "gateway_offline",
    }
}

fn error_label(error: &AdapterError) -> String {
    match error {
        AdapterError::Fenced => "fenced".into(),
        AdapterError::InvalidInput(reason) => format!("invalid_input:{reason}"),
        AdapterError::InvalidEvent(_) => "invalid_event".into(),
        AdapterError::ClockRegression => "clock_regression".into(),
        AdapterError::UnknownSubmission(_) => "unknown_submission".into(),
        AdapterError::InvalidTransition { .. } => "invalid_transition".into(),
        AdapterError::SourceMismatch(_) => "source_mismatch".into(),
        AdapterError::ReceiptConflict(_) => "receipt_conflict".into(),
        AdapterError::EventIdConflict(_) => "event_id_conflict".into(),
        AdapterError::PositionCollision(_) => "position_collision".into(),
        AdapterError::Persistence(_) => "persistence".into(),
    }
}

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

fn fact_label(family: &str, subcase: &str) -> String {
    if subcase.is_empty() {
        family.to_string()
    } else {
        format!("{family}:{subcase}")
    }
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

/// `SubmissionStatus x GatewayFact` matrix. Outcome labels encode
/// `ok:<effect_kind>:<resulting_status>` or `err:<error_label>`; dynamic
/// timestamps/attempt counters are intentionally excluded.
pub(super) fn adapter_matrix() -> BTreeMap<String, BTreeMap<String, String>> {
    let mut matrix = BTreeMap::new();
    for status in submission_states() {
        let (adapter, writer, key, source_sha256) = adapter_with_status(status);
        let facts = adapter_facts(&key, &source_sha256);
        let mut row = BTreeMap::new();
        for (subcase, fact) in facts {
            let family = fact_family(&fact);
            let label = fact_label(family, subcase);
            let mut next = adapter.clone();
            let result = next.record_fact(&writer, fact, 11);
            let outcome = match &result {
                Ok(effect) => format!(
                    "ok:{}:{}",
                    effect_kind(effect),
                    submission_state_name(next.submissions[&key].status)
                ),
                Err(error) => format!("err:{}", error_label(error)),
            };
            assert!(
                row.insert(label, outcome).is_none(),
                "duplicate adapter fact column"
            );
        }
        assert!(
            matrix
                .insert(submission_state_name(status).to_string(), row)
                .is_none(),
            "duplicate adapter state row"
        );
    }
    matrix
}

#[test]
fn adapter_state_names_match_serialized_contract() {
    for status in submission_states() {
        assert_eq!(
            serde_json::to_value(status).unwrap(),
            json!(submission_state_name(status)),
            "contract state name drifted from SubmissionStatus serde name"
        );
    }
}

#[test]
fn adapter_matrix_covers_every_status_and_fact() {
    let matrix = adapter_matrix();
    let states = submission_states();
    let fact_count = adapter_facts("k", &"a".repeat(64)).len();
    assert_eq!(matrix.len(), states.len());
    for state in states {
        let name = submission_state_name(state);
        let row = matrix
            .get(name)
            .unwrap_or_else(|| panic!("missing row {name}"));
        assert_eq!(row.len(), fact_count, "row {name} lost a fact column");
        assert_eq!(row.len(), 11, "expected eleven representative facts");
    }
}

#[test]
fn adapter_unknown_outcome_and_absence_only_apply_while_dispatching() {
    let matrix = adapter_matrix();
    for status in submission_states() {
        let name = submission_state_name(status);
        let row = &matrix[name];
        if status == SubmissionStatus::Dispatching {
            assert_eq!(
                row["outcome_unknown"],
                "ok:query_gateway:UNCERTAIN_AWAITING_QUERY"
            );
            assert_eq!(
                row["confirmed_absent:terminal"],
                "ok:dead_lettered:FAILED_TERMINAL"
            );
            assert_eq!(
                row["confirmed_absent:retryable"],
                "ok:retry_scheduled:RETRY_SCHEDULED"
            );
        } else {
            for fact in [
                "outcome_unknown",
                "confirmed_absent:terminal",
                "confirmed_absent:retryable",
            ] {
                assert_eq!(
                    row[fact], "err:invalid_transition",
                    "{name} accepted {fact}"
                );
            }
        }
    }
}
