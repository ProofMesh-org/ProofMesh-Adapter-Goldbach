//! Local upload receipt reconciliation. No state here authorizes another upload.
use crate::goldbach_outbox::{gateway_transition, outbox_transition};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Debug, PartialEq, Eq)]
pub enum Recovery {
    Unconfirmed,
    DeadLetter,
    AlreadyRecorded,
    Recorded,
}

/// Only the canonical `submit` form used by the legacy gateway.
pub fn submit_key(task: &str, artifact: &str) -> Option<String> {
    if task.len() > 200
        || !crate::is_goldbach_gap_id(task)
        || artifact.len() != 64
        || !artifact
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let digest = Sha256::digest(json!(["submit", task, artifact]).to_string().as_bytes());
    Some(format!("submit:{task}:{}", &format!("{digest:x}")[..32]))
}

/// Both documents must be private transaction-local copies. On invalid evidence
/// discard the copies. `submitted` only means upload registered, never proof accepted.
pub fn recover(outbox: &mut Value, jobs: &mut Value, key: &str, now: f64) -> Option<Recovery> {
    if !now.is_finite() || now < 0. || outbox["schema_version"].as_u64() != Some(1) {
        return None;
    }
    let entry = outbox["entries"].get(key)?;
    let task = entry["task_id"].as_str()?;
    if entry["action"] != "submit"
        || entry["idempotency_key"] != key
        || submit_key(task, entry["artifact_sha256"].as_str()?)? != key
    {
        return None;
    }
    let state = entry["state"].as_str()?;
    match state {
        "PENDING" | "DISPATCHING" | "FAILED_RETRYABLE" => return Some(Recovery::Unconfirmed),
        "FAILED_TERMINAL" => return Some(Recovery::DeadLetter),
        "RECONCILED" => return Some(Recovery::AlreadyRecorded),
        "REMOTE_ACCEPTED" => {}
        _ => return None,
    }
    let reconciled = outbox_transition(state, "RECONCILED")?;
    let receipt = entry["remote_ref"].as_str()?;
    let job = jobs["jobs"].get(task)?;
    let payload = &entry["payload"];
    if receipt.is_empty()
        || receipt.len() > 200
        || receipt.chars().any(|c| c.is_control() || c.is_whitespace())
        || job["previous_id"] == receipt
        || job["outbox_key"] != key
        || job["outbox_uuid"] != entry["submission_uuid"]
        || entry["submission_uuid"].as_str()?.trim().is_empty()
        || payload["head"].as_str()?.trim().is_empty()
        || payload["head"] != job["head"]
        || payload["version"].as_u64().is_none()
        || payload["version"] != job["version"]
        || !matches!(payload["submit_format"].as_str()?, "source" | "kproof")
        || payload["submit_format"] != job["submit_format"]
        || now < entry["updated_at"].as_f64()?
        || now < job["updated"].as_f64()?
    {
        return None;
    }
    let update_job = match job["state"].as_str()? {
        "submitting" if job["submission_id"] == "" => true,
        "blocked"
            if job["resume_state"] == "submitting"
                && job["submission_id"] == ""
                && entry["attempts"].as_u64()? > 0
                && entry["submission_uuid"]
                    == crate::submission_identity::deterministic_submission_uuid(key)? =>
        {
            true
        }
        "submitted" | "checking" | "kernel_verified" | "accepted" | "rejected"
            if job["submission_id"] == receipt =>
        {
            false
        }
        _ => return None,
    };
    let counters = ["reconciled", "reconciled_from_recovery"];
    let mut counts = [0; 2];
    for (i, name) in counters.iter().enumerate() {
        counts[i] = outbox["stats"][*name].as_u64()?.checked_add(1)?;
    }
    if !entry["history"].is_array() {
        return None;
    }
    if update_job {
        let submitted = gateway_transition(job["state"].as_str(), "submitted")?;
        let job = &mut jobs["jobs"][task];
        if job["state"] == "blocked" {
            job.as_object_mut()?.remove("resume_state");
            job["diagnostic"] = json!("");
        }
        job["submission_id"] = json!(receipt);
        job["state"] = json!(submitted);
        job["failures"] = json!(0);
        job["updated"] = json!(now);
    }
    let entry = &mut outbox["entries"][key];
    entry["state"] = json!(reconciled);
    entry["updated_at"] = json!(now);
    entry["last_error"] = json!("");
    entry["error_class"] = json!("");
    entry["next_retry_at"] = json!(0.0);
    let history = entry["history"].as_array_mut()?;
    history.push(json!({"state":"RECONCILED","at":now,"reason":"recovered_local_commit"}));
    history.drain(..history.len().saturating_sub(16));
    for (name, count) in counters.into_iter().zip(counts) {
        outbox["stats"][name] = json!(count);
    }
    Some(Recovery::Recorded)
}

/// Read-only evidence from a completed `status --json` and the checkout's
/// requested-upload record. Never persist raw CLI output or lease secrets.
pub struct Observation<'a> {
    pub status: &'a Value,
    pub requested: &'a Value,
}

/// A status response alone may describe a different upload by the same account.
/// Require the matching local upload marker as well. Even a positive match is
/// evidence only of registration. Further verdict processing stays separate.
pub fn reconcile_observation(
    outbox: &mut Value,
    jobs: &mut Value,
    key: &str,
    now: f64,
    observation: Observation<'_>,
) -> Option<Recovery> {
    let entry = outbox["entries"].get(key)?;
    let state = entry["state"].as_str()?;
    if !matches!(
        state,
        "DISPATCHING" | "FAILED_RETRYABLE" | "FAILED_TERMINAL"
    ) {
        return recover(outbox, jobs, key, now);
    }
    let task = entry["task_id"].as_str()?;
    let job = jobs["jobs"].get(task)?;
    let blocked = state == "FAILED_TERMINAL";
    if blocked {
        // A late receipt may arrive after the legacy gateway has blocked an
        // upload. Only an explicit submitting resume point can be reconciled.
        if job["state"] != "blocked" || job["resume_state"] != "submitting" {
            return recover(outbox, jobs, key, now);
        }
        if entry["submission_uuid"]
            != crate::submission_identity::deterministic_submission_uuid(key)?
            || job["submission_id"] != ""
        {
            return None;
        }
    }
    let Observation { status, requested } = observation;
    let account = job["account"].as_str()?;
    if status["gap"] != task
        || status["kind"] != "prove"
        || account.trim().is_empty()
        || !status["handle"].as_str()?.eq_ignore_ascii_case(account)
        || (!blocked && job["state"] != "submitting")
        || entry["remote_ref"] != ""
        || entry["attempts"].as_u64()? == 0
        || now < entry["updated_at"].as_f64()?
    {
        return None;
    }
    if !matches!(
        status["state"].as_str(),
        Some("submitted" | "checking" | "kernel_verified" | "accepted" | "rejected")
    ) || requested["uploaded"] != true
        || requested["head"] != job["head"]
        || requested["submission_id"] != status["submission_id"]
        || status["submission_id"].as_str().is_none_or(str::is_empty)
        || job["previous_id"] == status["submission_id"]
    {
        return Some(Recovery::Unconfirmed);
    }
    let mut candidate = outbox.clone();
    let entry = &mut candidate["entries"][key];
    entry["state"] = json!("REMOTE_ACCEPTED");
    entry["remote_ref"] = status["submission_id"].clone();
    entry["history"]
        .as_array_mut()?
        .push(json!({"state":"REMOTE_ACCEPTED","at":now,"reason":"status_and_upload_confirmed"}));
    let result = recover(&mut candidate, jobs, key, now)?;
    *outbox = candidate;
    Some(result)
}
