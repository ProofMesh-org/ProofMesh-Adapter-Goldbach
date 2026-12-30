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
