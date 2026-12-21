//! Failure accounting for legacy v1 submit records. No network calls or automatic redispatch.
use crate::goldbach_receipt::submit_key;
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    pub base_seconds: f64,
    pub max_seconds: f64,
    pub jitter_ratio: f64,
}
impl Default for Backoff {
    fn default() -> Self {
        Self {
            base_seconds: 2.,
            max_seconds: 300.,
            jitter_ratio: 0.25,
        }
    }
}
impl Backoff {
    /// `sample` is supplied by the caller so scheduled deadlines can be tested exactly.
    pub fn delay(self, attempt: u64, sample: f64) -> Option<f64> {
        if !self.base_seconds.is_finite()
            || self.base_seconds < 0.
            || !self.max_seconds.is_finite()
            || self.max_seconds < 0.
            || !(0.0..=1.0).contains(&self.jitter_ratio)
            || !(0.0..=1.0).contains(&sample)
        {
            return None;
        }
        let mut delay = self.base_seconds.min(self.max_seconds);
        if delay == 0. {
            return Some(0.);
        }
        for _ in 1..attempt {
            if delay >= self.max_seconds {
                break;
            }
            delay = (delay * 2.).min(self.max_seconds);
        }
        Some((delay * (1. + self.jitter_ratio * (2. * sample - 1.))).min(self.max_seconds))
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Retryable,
    Terminal,
}

/// Classification alone never proves that an upload is absent.
pub fn classify_http_error(status: u16) -> Option<ErrorClass> {
    match status {
        408 | 429 | 500..=599 => Some(ErrorClass::Retryable),
        400..=499 => Some(ErrorClass::Terminal),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Failure {
    /// No reliable response. Neither time nor an exhausted budget proves rejection.
    Ambiguous,
    /// Only after independent evidence establishes that the upload was not registered.
    ConfirmedAbsent {
        status: u16,
        retry_after: Option<f64>,
    },
}
#[derive(Debug, PartialEq)]
pub enum Decision {
    AwaitEvidence,
    DeferUntil(f64),
    DeadLetter,
}

/// Caller must separately fence the document version in the database. Never
/// turn an unknown receipt into a retryable operation based on HTTP status alone.
pub fn record_failure(
    doc: &mut Value,
    key: &str,
    now: f64,
    failure: Failure,
    policy: Backoff,
    sample: f64,
) -> Option<Decision> {
    let entry = doc["entries"].get(key)?;
    if doc["schema_version"] != 1
        || !now.is_finite()
        || now < 0.
        || now < entry["updated_at"].as_f64()?
        || entry["state"] != "DISPATCHING"
        || entry["action"] != "submit"
        || entry["remote_ref"] != ""
        || entry["idempotency_key"] != key
        || submit_key(
            entry["task_id"].as_str()?,
            entry["artifact_sha256"].as_str()?,
        )? != key
    {
        return None;
    }
    let Failure::ConfirmedAbsent {
        status,
        retry_after,
    } = failure
    else {
        return Some(Decision::AwaitEvidence);
    };
    let retryable = classify_http_error(status)? == ErrorClass::Retryable;
    let attempts = entry["attempts"].as_u64()?;
    let max = entry["max_attempts"].as_u64()?;
    if attempts == 0 || max == 0 || !entry["history"].is_array() {
        return None;
    }

    let (state, reason, counter, deadline) = if !retryable {
        (
            "FAILED_TERMINAL",
            "terminal_rejection",
            "dead_lettered",
            None,
        )
    } else if attempts >= max {
        (
            "FAILED_TERMINAL",
            "retry_budget_exhausted",
            "dead_lettered",
            None,
        )
    } else {
        let floor = retry_after.unwrap_or(0.);
        let until = now + policy.delay(attempts, sample)?;
        if !floor.is_finite() || !until.is_finite() {
            return None;
        }
        (
            "FAILED_RETRYABLE",
            "retryable_failure",
            "retried",
            Some(until.max(floor)),
        )
    };
    let count = doc["stats"][counter].as_u64()?.checked_add(1)?;
    let entry = &mut doc["entries"][key];
    entry["state"] = json!(state);
    entry["error_class"] = json!(if retryable { "retryable" } else { "terminal" });
    entry["last_error"] = json!(format!("HTTP {status}"));
    entry["updated_at"] = json!(now);
    entry["next_retry_at"] = json!(deadline.unwrap_or(0.));
    let history = entry["history"].as_array_mut()?;
    history.push(json!({"state":state,"at":now,"reason":reason,"confirmed_absent":true}));
    history.drain(..history.len().saturating_sub(16));
    doc["stats"][counter] = json!(count);
    Some(deadline.map_or(Decision::DeadLetter, Decision::DeferUntil))
}

/// Explicit operator action on a v1 submit record. The caller fences the version.
/// Resolve uncertain receipts first. Resetting attempts to zero prevents
/// observation-based reconciliation. Reopening never authorizes a send.
/// Some(false) means no change. None rejects inconsistent input.
pub fn reopen_for_manual_retry(doc: &mut Value, key: &str, now: f64) -> Option<bool> {
    if doc["schema_version"] != 1 || !now.is_finite() || now < 0. {
        return None;
    }
    let entry = doc.get_mut("entries")?.get_mut(key)?;
    let task = entry["task_id"].as_str()?;
    let uuid = crate::submission_identity::deterministic_submission_uuid(key)?;
    if entry["action"] != "submit"
        || entry["idempotency_key"] != key
        || submit_key(task, entry["artifact_sha256"].as_str()?)? != key
        || entry["submission_uuid"] != uuid
        || !(0.0..=now).contains(&entry["updated_at"].as_f64()?)
    {
        return None;
    }
    match entry["state"].as_str()? {
        "FAILED_TERMINAL" => {}
        "PENDING" | "DISPATCHING" | "FAILED_RETRYABLE" | "REMOTE_ACCEPTED" | "RECONCILED" => {
            return Some(false);
        }
        _ => return None,
    }
    if entry["remote_ref"] != ""
        || entry["attempts"].as_u64()? == 0
        || entry["max_attempts"].as_u64()? == 0
    {
        return None;
    }
    // Legacy terminal reasons alone do not rule out an in-flight receipt.
    let terminal = entry["history"].as_array()?.last()?;
    if terminal["state"] != "FAILED_TERMINAL"
        || terminal["confirmed_absent"] != true
        || terminal["at"].as_f64()? != entry["updated_at"].as_f64()?
    {
        return None;
    }
    match terminal["reason"].as_str()? {
        "terminal_rejection" if entry["error_class"] == "terminal" => {}
        "retry_budget_exhausted"
            if entry["error_class"] == "retryable"
                && entry["attempts"].as_u64()? >= entry["max_attempts"].as_u64()? => {}
        _ => return None,
    }
    let history = entry["history"].as_array_mut()?;
    history.push(json!({"state":"FAILED_RETRYABLE","at":now,"reason":"manual_retry","confirmed_absent":true}));
    history.drain(..history.len().saturating_sub(16));
    entry["state"] = json!("FAILED_RETRYABLE");
    entry["attempts"] = json!(0);
    entry["next_retry_at"] = json!(0.0);
    entry["last_error"] = json!("");
    entry["error_class"] = json!("");
    entry["updated_at"] = json!(now);
    Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn intent(attempts: u64) -> (String, Value) {
        let artifact = "a".repeat(64);
        let key = submit_key("L-demo", &artifact).unwrap();
        let doc = json!({"schema_version":1,"entries":{(key.clone()):{"task_id":"L-demo","artifact_sha256":artifact,"idempotency_key":key,"state":"DISPATCHING","remote_ref":"","action":"submit","max_attempts":3,"attempts":attempts,"updated_at":90.,"history":[]}},"stats":{"retried":0,"dead_lettered":0}});
        (key, doc)
    }

    fn dead_letter(attempts: u64, status: u16) -> (String, Value) {
        let (key, mut doc) = intent(attempts);
        let entry = &mut doc["entries"][&key];
        entry["submission_uuid"] = json!("07a90a3e-3e70-5bd5-b07f-8d821156c153");
        entry["history"] = json!(vec![json!({"state":"DISPATCHING","at":90.}); 15]);
        let failure = Failure::ConfirmedAbsent {
            status,
            retry_after: None,
        };
        assert_eq!(
            record_failure(&mut doc, &key, 100., failure, Backoff::default(), 0.5),
            Some(Decision::DeadLetter)
        );
        (key, doc)
    }

    #[test]
    fn manual_retry_resets_only_the_local_budget_once() {
        for (attempts, status) in [(1, 403), (3, 503)] {
            let (key, mut doc) = dead_letter(attempts, status);
            doc["entries"][&key]["next_retry_at"] = json!(200.);
            let mut expected = doc.clone();
            let entry = &mut expected["entries"][&key];
            entry["state"] = json!("FAILED_RETRYABLE");
            entry["attempts"] = json!(0);
            entry["next_retry_at"] = json!(0.0);
            entry["last_error"] = json!("");
            entry["error_class"] = json!("");
            entry["updated_at"] = json!(101.);
            let history = entry["history"].as_array_mut().unwrap();
            history.remove(0);
            history.push(json!({"state":"FAILED_RETRYABLE","at":101.,"reason":"manual_retry","confirmed_absent":true}));

            assert_eq!(reopen_for_manual_retry(&mut doc, &key, 101.), Some(true));
            assert_eq!(doc, expected);
            assert_eq!(reopen_for_manual_retry(&mut doc, &key, 102.), Some(false));
            assert_eq!(doc, expected);
        }
    }

    #[test]
    fn manual_retry_preserves_receipts_and_rejects_invalid_records_atomically() {
        let (key, mut doc) = dead_letter(3, 503);
        for now in [99., f64::NAN, f64::INFINITY] {
            let before = doc.clone();
            assert_eq!(reopen_for_manual_retry(&mut doc, &key, now), None);
            assert_eq!(doc, before);
        }
        for (field, bad) in [
            ("action", json!("claim")),
            ("artifact_sha256", json!("b".repeat(64))),
            ("submission_uuid", json!("wrong")),
            ("remote_ref", json!("receipt")),
            ("max_attempts", json!(0)),
            ("attempts", json!(1)),
            ("updated_at", json!(99.)),
            (
                "history",
                json!([{"state":"FAILED_TERMINAL","reason":"retry_budget_exhausted","at":100.}]),
            ),
            ("history", Value::Null),
            ("history", json!([{"state":"DISPATCHING"}])),
        ] {
            let mut invalid = doc.clone();
            invalid["entries"][&key][field] = bad;
            let before = invalid.clone();
            assert_eq!(reopen_for_manual_retry(&mut invalid, &key, 101.), None);
            assert_eq!(invalid, before);
        }
        for state in ["REMOTE_ACCEPTED", "RECONCILED"] {
            doc["entries"][&key]["state"] = json!(state);
            doc["entries"][&key]["remote_ref"] = json!("receipt");
            let before = doc.clone();
            assert_eq!(reopen_for_manual_retry(&mut doc, &key, 101.), Some(false));
            assert_eq!(doc, before);
        }
    }

    #[test]
    fn confirmed_policy_rejections_are_counted_only_once() {
        for status in [400, 403, 404, 409, 422] {
            let (key, mut doc) = dead_letter(1, status);
            let entry = &doc["entries"][&key];
            assert_eq!(entry["state"], "FAILED_TERMINAL");
            assert_eq!(entry["error_class"], "terminal");
            assert_eq!(entry["attempts"], 1);
            assert_eq!(entry["next_retry_at"], 0.0);
            assert_eq!(doc["stats"]["dead_lettered"], 1);
            assert_eq!(doc["stats"]["retried"], 0);
            let saved = doc.clone();
            let failure = Failure::ConfirmedAbsent {
                status,
                retry_after: None,
            };
            assert_eq!(
                record_failure(&mut doc, &key, 999., failure, Backoff::default(), 0.5),
                None
            );
            assert_eq!(doc, saved);
        }
    }

    #[test]
    fn bounded_jitter_and_exhaustion_match_legacy_cases() {
        let jitter = Backoff {
            max_seconds: 10.,
            ..Backoff::default()
        };
        for (attempt, low, high) in [
            (1, 1.5, 2.5),
            (2, 3., 5.),
            (3, 6., 10.),
            (4, 7.5, 10.),
            (10, 7.5, 10.),
        ] {
            assert_eq!(jitter.delay(attempt, 0.), Some(low));
            assert_eq!(jitter.delay(attempt, 1.), Some(high));
        }
        let policy = Backoff {
            base_seconds: 4.,
            max_seconds: 16.,
            jitter_ratio: 0.,
        };
        let absent = Failure::ConfirmedAbsent {
            status: 503,
            retry_after: None,
        };
        for (attempt, now, expected) in [
            (1, 100., Decision::DeferUntil(104.)),
            (2, 104., Decision::DeferUntil(112.)),
            (3, 112., Decision::DeadLetter),
        ] {
            let (key, mut doc) = intent(attempt);
            assert_eq!(
                record_failure(&mut doc, &key, now, absent, policy, 0.5),
                Some(expected)
            );
            let before = doc.clone();
            assert_eq!(
                record_failure(&mut doc, &key, now, absent, policy, 0.5),
                None
            );
            assert_eq!(doc, before);
            assert_eq!(doc["entries"][&key]["attempts"], attempt);
        }
        let p = Backoff::default();
        assert_eq!(p.delay(1, 0.), Some(1.5));
        assert_eq!(p.delay(1, 1.), Some(2.5));
        assert_eq!(p.delay(u64::MAX, 1.), Some(300.));
        assert_eq!(p.delay(1, f64::NAN), None);
    }
    #[test]
    fn ambiguous_uploads_never_become_retries_even_after_exhaustion() {
        for attempt in [1, 3] {
            let (key, mut doc) = intent(attempt);
            let before = doc.clone();
            assert_eq!(
                record_failure(
                    &mut doc,
                    &key,
                    100.,
                    Failure::Ambiguous,
                    Backoff::default(),
                    0.5
                ),
                Some(Decision::AwaitEvidence)
            );
            assert_eq!(doc, before);
        }
        for status in [400, 401, 403, 404, 408, 409, 429, 500, 503, 599] {
            let (key, mut doc) = intent(1);
            let expected = if matches!(status, 408 | 429 | 500..=599) {
                Decision::DeferUntil(500.)
            } else {
                Decision::DeadLetter
            };
            assert_eq!(
                record_failure(
                    &mut doc,
                    &key,
                    100.,
                    Failure::ConfirmedAbsent {
                        status,
                        retry_after: Some(500.)
                    },
                    Backoff::default(),
                    0.5
                ),
                Some(expected)
            );
        }
    }
}
