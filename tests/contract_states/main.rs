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

mod adapter;
mod dispatch_guard;
mod submission_status;

use adapter::adapter_matrix;
use dispatch_guard::dispatch_guard_phase_matrix;
use pm_goldbach_adapter::adapter::{
    Adapter, AdapterError, DispatchGuardPhase, Disposition, Effect, EventEnvelope, GatewayEvent,
    GatewayFact, ProjectGrant, SubmissionStatus, Writer,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use submission_status::submission_status_matrix;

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
fn unknown_wire_values_are_rejected() {
    assert_eq!(SUBMISSION_STATUSES.len(), 10);
    assert_eq!(DISPATCH_GUARD_PHASES.len(), 3);
    assert!(serde_json::from_str::<SubmissionStatus>("\"NOT_A_STATE\"").is_err());
    assert!(serde_json::from_str::<DispatchGuardPhase>("\"not_a_phase\"").is_err());
}
