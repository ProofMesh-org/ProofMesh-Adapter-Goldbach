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

fn fact_label(family: &str, subcase: &str) -> String {
    if subcase.is_empty() {
        family.to_string()
    } else {
        format!("{family}:{subcase}")
    }
}
