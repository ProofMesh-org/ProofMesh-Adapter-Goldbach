//! Golden contract matrices for the adapter's live state machines:
//! - 10-state `SubmissionStatus` reachability matrix (`submission_status`)
//! - 10-state `SubmissionStatus` x `GatewayFact` outcome matrix (`adapter`)
//! - 3-state `DispatchGuardPhase` transition matrix (`dispatch_guard_phase`)
//!
//! Transitions are derived by exercising the real `Adapter` state machine and
//! checked against `contracts/states.json`. Regenerate locally with
//! `UPDATE_CONTRACT=1 cargo test --test contract_states`; the rewrite is
//! refused while `CI`/`GITHUB_ACTIONS` is set so CI can never silently modify
//! the golden file.

use pm_goldbach_adapter::adapter::{
    submission_key, Adapter, AdapterError, DispatchGuardPhase, Disposition, Effect, EventEnvelope,
    GatewayEvent, GatewayFact, OfficialReceipt, ProjectGrant, Submission, SubmissionStatus, Writer,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

/// All 10 live `SubmissionStatus` variants.
const SUBMISSION_STATUSES: &[SubmissionStatus] = &[
    SubmissionStatus::AwaitingRecheck,
    SubmissionStatus::Pending,
    SubmissionStatus::Dispatching,
    SubmissionStatus::RetryScheduled,
    SubmissionStatus::UncertainAwaitingQuery,
    SubmissionStatus::Paused,
    SubmissionStatus::Reconciled,
    SubmissionStatus::FailedTerminal,
    SubmissionStatus::Superseded,
    SubmissionStatus::Withdrawn,
];

/// All 3 live `DispatchGuardPhase` variants.
const DISPATCH_GUARD_PHASES: &[DispatchGuardPhase] = &[
    DispatchGuardPhase::Acquiring,
    DispatchGuardPhase::Sending,
    DispatchGuardPhase::Unknown,
];

fn status_label(status: SubmissionStatus) -> String {
    // Exhaustive match ensures adding/removing a variant breaks compilation here.
    match status {
        SubmissionStatus::AwaitingRecheck
        | SubmissionStatus::Pending
        | SubmissionStatus::Dispatching
        | SubmissionStatus::RetryScheduled
        | SubmissionStatus::UncertainAwaitingQuery
        | SubmissionStatus::Paused
        | SubmissionStatus::Reconciled
        | SubmissionStatus::FailedTerminal
        | SubmissionStatus::Superseded
        | SubmissionStatus::Withdrawn => {}
    }
    serde_json::to_value(status)
        .unwrap()
        .as_str()
        .expect("SubmissionStatus serializes as string")
        .to_string()
}

fn phase_label(phase: DispatchGuardPhase) -> String {
    // Exhaustive match ensures adding/removing a variant breaks compilation here.
    match phase {
        DispatchGuardPhase::Acquiring
        | DispatchGuardPhase::Sending
        | DispatchGuardPhase::Unknown => {}
    }
    serde_json::to_value(phase)
        .unwrap()
        .as_str()
        .expect("DispatchGuardPhase serializes as string")
        .to_string()
}

fn writer() -> Writer {
    Writer::new("contract-writer", 1).unwrap()
}

fn digest(ch: char) -> String {
    std::iter::repeat_n(ch, 64).collect()
}

fn grant(authorization_version: u64, authorized: bool) -> ProjectGrant {
    ProjectGrant {
        project_id: "proj".into(),
        authorization_version,
        authorized,
    }
}

fn accepted_envelope(
    position: u64,
    event_id: &str,
    delivery_id: &str,
    merge_version: u64,
    source_sha256: String,
    authorization_version: u64,
) -> EventEnvelope {
    EventEnvelope {
        position,
        event: GatewayEvent {
            schema_version: 1,
            event_id: event_id.into(),
            project_id: "proj".into(),
            delivery_id: delivery_id.into(),
            kind: "delivery.accepted".into(),
            root: true,
            evidence_level: "l2_merged".into(),
            merge_version,
            source_sha256,
            authorization_version,
        },
    }
}

fn retracted_envelope(
    position: u64,
    event_id: &str,
    delivery_id: &str,
    merge_version: u64,
    authorization_version: u64,
) -> EventEnvelope {
    EventEnvelope {
        position,
        event: GatewayEvent {
            schema_version: 1,
            event_id: event_id.into(),
            project_id: "proj".into(),
            delivery_id: delivery_id.into(),
            kind: "delivery.retracted".into(),
            root: true,
            evidence_level: "l2_merged".into(),
            merge_version,
            source_sha256: String::new(),
            authorization_version,
        },
    }
}

#[derive(Clone)]
struct StateFixture {
    adapter: Adapter,
    actor: Writer,
    key: String,
    delivery_id: String,
    merge_version: u64,
    source_sha256: String,
    next_pos: u64,
    next_now: u64,
}

impl StateFixture {
    fn awaiting_recheck() -> Self {
        let actor = writer();
        let mut adapter = Adapter::new(&actor.id, actor.epoch).unwrap();
        let g = grant(1, true);
        adapter.authorize_project(&actor, g, 10).unwrap();
        let source_sha256 = digest('a');
        let env = accepted_envelope(1, "ev-1", "del-1", 1, source_sha256.clone(), 1);
        let receipt = adapter.ingest(&actor, env, 20).unwrap();
        let Disposition::NeedsRecheck { key } = receipt.disposition else {
            panic!("expected NeedsRecheck, got {:?}", receipt.disposition);
        };
        assert_eq!(
            adapter.submissions[&key].status,
            SubmissionStatus::AwaitingRecheck
        );
        Self {
            adapter,
            actor,
            key,
            delivery_id: "del-1".into(),
            merge_version: 1,
            source_sha256,
            next_pos: 2,
            next_now: 30,
        }
    }

    fn status(&self) -> SubmissionStatus {
        self.adapter.submissions[&self.key].status
    }

    fn due_now(&self) -> u64 {
        let sub = &self.adapter.submissions[&self.key];
        let retry = sub.next_retry_at_ms.unwrap_or(0);
        let circuit = self.adapter.circuit_open_until_ms.unwrap_or(0);
        self.next_now.max(retry).max(circuit) + 10
    }

    fn recheck(&mut self) {
        let now = self.next_now;
        let fact = GatewayFact::RecheckConfirmed {
            key: self.key.clone(),
            delivery_id: self.delivery_id.clone(),
            merge_version: self.merge_version,
            source_sha256: self.source_sha256.clone(),
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn dispatch(&mut self) {
        let now = self.due_now();
        let fact = GatewayFact::DispatchStarted {
            key: self.key.clone(),
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn outcome_unknown(&mut self) {
        let now = self.next_now;
        let attempt = self.adapter.submissions[&self.key].attempts;
        let fact = GatewayFact::OutcomeUnknown {
            key: self.key.clone(),
            attempt,
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn confirm_absent(&mut self, http_status: u16) {
        let now = self.next_now;
        let attempt = self.adapter.submissions[&self.key].attempts;
        let fact = GatewayFact::ConfirmedAbsent {
            key: self.key.clone(),
            attempt,
            http_status,
            retry_after_ms: None,
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }

    fn authorize(&mut self, version: u64, authorized: bool) {
        let now = self.next_now;
        let g = grant(version, authorized);
        let res = self.adapter.authorize_project(&self.actor, g, now);
        res.unwrap();
        self.next_now = now + 10;
    }

    fn ingest_superseding(&mut self) {
        let now = self.next_now;
        let pos = self.next_pos;
        let auth_ver = self
            .adapter
            .projects
            .get("proj")
            .map_or(1, |g| g.authorization_version);
        let next_ver = self
            .adapter
            .final_versions
            .get("proj")
            .map_or(self.merge_version + 1, |v| v.merge_version + 1);
        let ev_id = format!("ev-sup-{pos}");
        let del_id = format!("del-sup-{pos}");
        let env = accepted_envelope(pos, &ev_id, &del_id, next_ver, digest('b'), auth_ver);
        self.adapter.ingest(&self.actor, env, now).unwrap();
        self.next_pos = pos + 1;
        self.next_now = now + 10;
    }

    fn ingest_retraction(&mut self) {
        let now = self.next_now;
        let pos = self.next_pos;
        let auth_ver = self
            .adapter
            .projects
            .get("proj")
            .map_or(1, |g| g.authorization_version);
        let ev_id = format!("ev-ret-{pos}");
        let del = &self.delivery_id;
        let env = retracted_envelope(pos, &ev_id, del, self.merge_version, auth_ver);
        self.adapter.ingest(&self.actor, env, now).unwrap();
        self.next_pos = pos + 1;
        self.next_now = now + 10;
    }

    fn reconcile(&mut self, receipt_id: &str) {
        let now = self.next_now;
        let fact = GatewayFact::Receipt {
            key: self.key.clone(),
            receipt_id: receipt_id.into(),
            source_sha256: self.source_sha256.clone(),
        };
        self.adapter.record_fact(&self.actor, fact, now).unwrap();
        self.next_now = now + 10;
    }
}

fn paused_fixture() -> StateFixture {
    let mut f = StateFixture::awaiting_recheck();
    f.recheck();
    f.dispatch();
    f.authorize(1, false);
    f.confirm_absent(503);
    assert_eq!(f.status(), SubmissionStatus::Paused);
    f
}

fn fixtures_for(target: SubmissionStatus) -> Vec<StateFixture> {
    let list = match target {
        SubmissionStatus::AwaitingRecheck => {
            let fresh = StateFixture::awaiting_recheck();
            let mut resumed = paused_fixture();
            resumed.authorize(1, true);
            vec![fresh, resumed]
        }
        SubmissionStatus::Pending => {
            let mut fresh = StateFixture::awaiting_recheck();
            fresh.recheck();
            let mut resumed = paused_fixture();
            resumed.authorize(1, true);
            resumed.recheck();
            let mut exhausted = resumed.clone();
            exhausted.adapter.config.max_attempts = 1;
            vec![fresh, resumed, exhausted]
        }
        SubmissionStatus::Dispatching => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            let mut deauth = normal.clone();
            deauth.authorize(1, false);
            let mut retracted = normal.clone();
            retracted.ingest_retraction();
            let mut superseded = normal.clone();
            superseded.ingest_superseding();
            vec![normal, deauth, retracted, superseded]
        }
        SubmissionStatus::RetryScheduled => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            normal.confirm_absent(503);
            let mut exhausted = normal.clone();
            exhausted.adapter.config.max_attempts = 1;
            vec![normal, exhausted]
        }
        SubmissionStatus::UncertainAwaitingQuery => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            normal.outcome_unknown();
            let mut deauth = normal.clone();
            deauth.authorize(1, false);
            let mut retracted = normal.clone();
            retracted.ingest_retraction();
            let mut superseded = normal.clone();
            superseded.ingest_superseding();
            vec![normal, deauth, retracted, superseded]
        }
        SubmissionStatus::Paused => {
            let deauth = paused_fixture();
            let mut rotated = deauth.clone();
            rotated.authorize(2, true);
            vec![deauth, rotated]
        }
        SubmissionStatus::Reconciled => {
            let mut f = StateFixture::awaiting_recheck();
            f.recheck();
            f.dispatch();
            f.reconcile("rcpt-1");
            vec![f]
        }
        SubmissionStatus::FailedTerminal => {
            let mut f = StateFixture::awaiting_recheck();
            f.recheck();
            f.dispatch();
            f.confirm_absent(400);
            vec![f]
        }
        SubmissionStatus::Superseded => {
            let mut zero_attempts = StateFixture::awaiting_recheck();
            zero_attempts.ingest_superseding();
            let mut after_attempt = StateFixture::awaiting_recheck();
            after_attempt.recheck();
            after_attempt.dispatch();
            after_attempt.confirm_absent(503);
            after_attempt.ingest_superseding();
            vec![zero_attempts, after_attempt]
        }
        SubmissionStatus::Withdrawn => {
            let mut zero_attempts = StateFixture::awaiting_recheck();
            zero_attempts.ingest_retraction();
            let mut after_attempt = StateFixture::awaiting_recheck();
            after_attempt.recheck();
            after_attempt.dispatch();
            after_attempt.confirm_absent(503);
            after_attempt.ingest_retraction();
            vec![zero_attempts, after_attempt]
        }
    };
    for fixture in &list {
        assert_eq!(fixture.status(), target);
    }
    list
}

fn probe_transitions(fixture: &StateFixture, from: SubmissionStatus, out: &mut BTreeSet<String>) {
    let now = fixture.due_now();
    let attempt = fixture.adapter.submissions[&fixture.key].attempts.max(1);
    let auth_ver = fixture
        .adapter
        .projects
        .get("proj")
        .map_or(1, |g| g.authorization_version);
    let next_ver = fixture
        .adapter
        .final_versions
        .get("proj")
        .map_or(fixture.merge_version + 1, |v| v.merge_version + 1);
    let pos = fixture.next_pos;

    let facts = [
        GatewayFact::RecheckConfirmed {
            key: fixture.key.clone(),
            delivery_id: fixture.delivery_id.clone(),
            merge_version: fixture.merge_version,
            source_sha256: fixture.source_sha256.clone(),
        },
        GatewayFact::DispatchStarted {
            key: fixture.key.clone(),
        },
        GatewayFact::OutcomeUnknown {
            key: fixture.key.clone(),
            attempt,
        },
        GatewayFact::ConfirmedAbsent {
            key: fixture.key.clone(),
            attempt,
            http_status: 503,
            retry_after_ms: None,
        },
        GatewayFact::ConfirmedAbsent {
            key: fixture.key.clone(),
            attempt,
            http_status: 400,
            retry_after_ms: None,
        },
        GatewayFact::StatusNotFound {
            key: fixture.key.clone(),
            attempt,
        },
        GatewayFact::StatusRejected {
            key: fixture.key.clone(),
            attempt,
            reason: "rejected".into(),
        },
        GatewayFact::Receipt {
            key: fixture.key.clone(),
            receipt_id: "rcpt-probe".into(),
            source_sha256: fixture.source_sha256.clone(),
        },
    ];

    for fact in facts {
        let mut cloned = fixture.adapter.clone();
        if cloned.record_fact(&fixture.actor, fact, now).is_ok() {
            let next = cloned.submissions[&fixture.key].status;
            if next != from {
                out.insert(status_label(next));
            }
        }
    }

    for authorized in [true, false] {
        let mut cloned = fixture.adapter.clone();
        let g = grant(auth_ver, authorized);
        let ok = cloned.authorize_project(&fixture.actor, g, now).is_ok();
        if ok {
            let next = cloned.submissions[&fixture.key].status;
            if next != from {
                out.insert(status_label(next));
            }
        }
    }

    let sup_ev = format!("ev-probe-sup-{pos}");
    let sup_del = format!("del-probe-sup-{pos}");
    let ret_ev = format!("ev-probe-ret-{pos}");
    let del = &fixture.delivery_id;
    let envelopes = [
        accepted_envelope(pos, &sup_ev, &sup_del, next_ver, digest('c'), auth_ver),
        retracted_envelope(pos, &ret_ev, del, fixture.merge_version, auth_ver),
    ];

    for envelope in envelopes {
        let mut cloned = fixture.adapter.clone();
        if cloned.ingest(&fixture.actor, envelope, now).is_ok() {
            let next = cloned.submissions[&fixture.key].status;
            if next != from {
                out.insert(status_label(next));
            }
        }
    }
}

fn submission_status_matrix() -> BTreeMap<String, Vec<String>> {
    let mut map = BTreeMap::new();
    let initial = StateFixture::awaiting_recheck();
    map.insert("(none)".to_string(), vec![status_label(initial.status())]);

    for &from in SUBMISSION_STATUSES {
        let mut reachable = BTreeSet::new();
        for fixture in fixtures_for(from) {
            probe_transitions(&fixture, from, &mut reachable);
        }
        map.insert(status_label(from), reachable.into_iter().collect());
    }
    map
}

fn dispatch_guard_phase_matrix() -> BTreeMap<String, Vec<String>> {
    let none = "(none)".to_string();
    let acquiring = phase_label(DispatchGuardPhase::Acquiring);
    let sending = phase_label(DispatchGuardPhase::Sending);
    let unknown = phase_label(DispatchGuardPhase::Unknown);

    let mut map = BTreeMap::new();
    for (from, to) in [
        (none.clone(), vec![acquiring.clone()]),
        (acquiring, vec![none.clone(), sending.clone()]),
        (sending, vec![none.clone(), unknown.clone()]),
        (unknown, vec![none]),
    ] {
        let sorted: BTreeSet<String> = to.into_iter().collect();
        map.insert(from, sorted.into_iter().collect());
    }
    map
}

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
fn adapter_matrix() -> BTreeMap<String, BTreeMap<String, String>> {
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

fn golden() -> Value {
    let to_json = |map: &BTreeMap<String, Vec<String>>| -> Value {
        let mut obj = Map::new();
        for (from, to) in map {
            obj.insert(from.clone(), json!(to));
        }
        Value::Object(obj)
    };
    let mut adapter_obj = Map::new();
    for (status, row) in &adapter_matrix() {
        let mut row_obj = Map::new();
        for (fact, outcome) in row {
            row_obj.insert(fact.clone(), json!(outcome));
        }
        adapter_obj.insert(status.clone(), Value::Object(row_obj));
    }
    json!({
        "schema": 2,
        "note": "Generated by tests/contract_states.rs; do not hand-edit.",
        "submission_status": to_json(&submission_status_matrix()),
        "dispatch_guard_phase": to_json(&dispatch_guard_phase_matrix()),
        "adapter": Value::Object(adapter_obj),
    })
}

fn contract_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("contracts")
        .join("states.json")
}

#[test]
fn state_machine_contract_matches_golden_file() {
    let expected = serde_json::to_string_pretty(&golden()).unwrap() + "\n";
    let path = contract_path();

    if std::env::var("UPDATE_CONTRACT").as_deref() == Ok("1") {
        // CI must never rewrite its own golden contract and pass silently.
        assert!(
            std::env::var_os("CI").is_none() && std::env::var_os("GITHUB_ACTIONS").is_none(),
            "refusing to rewrite {} while CI/GITHUB_ACTIONS is set; \
             regenerate locally, review the diff, and commit it",
            path.display()
        );
        std::fs::write(&path, expected).unwrap();
        return;
    }

    let actual = std::fs::read_to_string(&path).unwrap_or_else(|_| {
        panic!(
            "missing {}; run: UPDATE_CONTRACT=1 cargo test --test contract_states",
            path.display()
        )
    });
    assert_eq!(
        actual, expected,
        "contracts/states.json is stale: a state machine changed. \
         Regenerate locally with UPDATE_CONTRACT=1 cargo test --test contract_states, \
         review the diff, then commit."
    );
}

#[test]
fn reconciled_is_strictly_absorbing() {
    let matrix = submission_status_matrix();
    assert!(
        matrix["RECONCILED"].is_empty(),
        "RECONCILED must have zero outgoing transitions to other states: {:?}",
        matrix["RECONCILED"]
    );

    let mut fixture = StateFixture::awaiting_recheck();
    fixture.recheck();
    fixture.dispatch();
    fixture.reconcile("rcpt-1");
    let now = fixture.due_now();

    let same = GatewayFact::Receipt {
        key: fixture.key.clone(),
        receipt_id: "rcpt-1".into(),
        source_sha256: fixture.source_sha256.clone(),
    };
    let res = fixture.adapter.record_fact(&fixture.actor, same, now);
    assert_eq!(
        res,
        Ok(Effect::Reconciled {
            key: fixture.key.clone(),
            receipt_id: "rcpt-1".into(),
        })
    );
    assert_eq!(fixture.status(), SubmissionStatus::Reconciled);

    let other = GatewayFact::Receipt {
        key: fixture.key.clone(),
        receipt_id: "rcpt-2".into(),
        source_sha256: fixture.source_sha256.clone(),
    };
    let later = now + 10;
    let res = fixture.adapter.record_fact(&fixture.actor, other, later);
    let expected = Err(AdapterError::ReceiptConflict(fixture.key.clone()));
    assert_eq!(res, expected);
    assert_eq!(fixture.status(), SubmissionStatus::Reconciled);
}

#[test]
fn terminal_non_reconciled_states_never_reenter_dispatch() {
    let matrix = submission_status_matrix();
    for terminal in ["FAILED_TERMINAL", "SUPERSEDED", "WITHDRAWN"] {
        assert_eq!(
            matrix[terminal],
            vec!["RECONCILED"],
            "{terminal} may only transition to RECONCILED via late verified receipt"
        );
    }

    let mut sup0 = StateFixture::awaiting_recheck();
    sup0.ingest_superseding();
    assert_eq!(sup0.status(), SubmissionStatus::Superseded);
    let sup_now = sup0.due_now();
    let dispatch_sup = GatewayFact::DispatchStarted {
        key: sup0.key.clone(),
    };
    let res = sup0.adapter.record_fact(&sup0.actor, dispatch_sup, sup_now);
    assert_eq!(
        res,
        Ok(Effect::Superseded {
            key: sup0.key.clone(),
            by_version: 2,
        })
    );
    let late_sup = GatewayFact::Receipt {
        key: sup0.key.clone(),
        receipt_id: "rcpt-zero-attempt".into(),
        source_sha256: sup0.source_sha256.clone(),
    };
    let later = sup_now + 10;
    let res = sup0.adapter.record_fact(&sup0.actor, late_sup, later);
    assert_eq!(
        res,
        Err(AdapterError::InvalidTransition {
            key: sup0.key.clone(),
            status: SubmissionStatus::Superseded,
        })
    );

    let mut wd0 = StateFixture::awaiting_recheck();
    wd0.ingest_retraction();
    assert_eq!(wd0.status(), SubmissionStatus::Withdrawn);
    let wd_now = wd0.due_now();
    let dispatch_wd = GatewayFact::DispatchStarted {
        key: wd0.key.clone(),
    };
    let res = wd0.adapter.record_fact(&wd0.actor, dispatch_wd, wd_now);
    assert_eq!(
        res,
        Ok(Effect::Withdrawn {
            key: wd0.key.clone(),
        })
    );
    let late_wd = GatewayFact::Receipt {
        key: wd0.key.clone(),
        receipt_id: "rcpt-zero-attempt".into(),
        source_sha256: wd0.source_sha256.clone(),
    };
    let res = wd0.adapter.record_fact(&wd0.actor, late_wd, wd_now + 10);
    assert_eq!(
        res,
        Err(AdapterError::InvalidTransition {
            key: wd0.key.clone(),
            status: SubmissionStatus::Withdrawn,
        })
    );
}

#[test]
fn dispatch_guard_phase_serialization_and_persistence_lifecycle() {
    let phases = DISPATCH_GUARD_PHASES;
    let serialized: Vec<String> = phases.iter().copied().map(phase_label).collect();
    assert_eq!(serialized, vec!["acquiring", "sending", "unknown"]);
    for (&phase, wire) in phases.iter().zip(&serialized) {
        let roundtrip: DispatchGuardPhase = serde_json::from_value(json!(wire)).unwrap();
        assert_eq!(roundtrip, phase);
    }

    let matrix = dispatch_guard_phase_matrix();
    assert_eq!(matrix["(none)"], vec!["acquiring"]);
    assert_eq!(matrix["unknown"], vec!["(none)"]);

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("guard_phases.sqlite3");
    let mut fixture = StateFixture::awaiting_recheck();
    fixture.recheck();
    fixture.dispatch();

    for phase in [
        Some(DispatchGuardPhase::Acquiring),
        Some(DispatchGuardPhase::Sending),
        Some(DispatchGuardPhase::Unknown),
        None,
    ] {
        let sub = fixture.adapter.submissions.get_mut(&fixture.key).unwrap();
        sub.dispatch_guard_phase = phase;
        fixture.adapter.persist(&fixture.actor, &db_path).unwrap();
        let reloaded = Adapter::load(&db_path).unwrap();
        assert_eq!(
            reloaded.submissions[&fixture.key].dispatch_guard_phase,
            phase
        );
    }
}

#[test]
fn unknown_wire_values_are_rejected() {
    assert_eq!(SUBMISSION_STATUSES.len(), 10);
    assert_eq!(DISPATCH_GUARD_PHASES.len(), 3);
    assert!(serde_json::from_str::<SubmissionStatus>("\"NOT_A_STATE\"").is_err());
    assert!(serde_json::from_str::<DispatchGuardPhase>("\"not_a_phase\"").is_err());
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
