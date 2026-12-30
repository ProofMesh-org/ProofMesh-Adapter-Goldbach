use super::attempt::{read_dispatch_attempt, read_goldbach_requested, write_dispatch_attempt};
use super::checkout::{
    git_head_sha, lease_declared_proof_file, matches_lease, stage_task_file, verified_git_dir,
    verify_or_stage_checkout_proof,
};
use super::{optional_bool, optional_str, optional_u64, sha256_hex, DispatchAttempt};
use crate::http_client::{
    DispatchTarget, GoldbachCliBridge, SubmitOutcome, TransportError, MAX_API_RESPONSE_BYTES,
};
use serde_json::Value;

impl GoldbachCliBridge {
    pub(super) fn submit_blocking(
        &self,
        target: &DispatchTarget,
        lock: Option<&std::fs::File>,
    ) -> SubmitOutcome {
        use SubmitOutcome::LocalPreconditionFailed;

        // Revalidate even after preflight. The mount and lease can change while
        // the runtime acquires its Host guard.
        let dir = match self.resolve_checkout_dir(&target.task_id) {
            Ok(dir) => dir,
            Err(reason) => return LocalPreconditionFailed { reason },
        };
        if target.content.is_empty()
            || sha256_hex(target.content.as_bytes()) != target.source_sha256
        {
            return LocalPreconditionFailed {
                reason: "content_digest_mismatch",
            };
        }
        if !matches_lease(&dir, target) {
            return LocalPreconditionFailed {
                reason: "lease_mismatch",
            };
        }
        if lease_declared_proof_file(&dir).is_some() && !stage_task_file(&dir, target) {
            return LocalPreconditionFailed {
                reason: "proof_stage_failed",
            };
        }
        let disk_sha = match verify_or_stage_checkout_proof(&dir, target) {
            Ok(sha) => sha,
            Err(reason) => return LocalPreconditionFailed { reason },
        };

        // Persist attempt provenance (submission key, version, SHA, Git HEAD,
        // handle, and prior submission ID) atomically before invoking `submit`.
        let mut active_attempt = if verified_git_dir(&dir).is_some() {
            if let Some(head) = git_head_sha(&dir) {
                let prior = read_dispatch_attempt(&dir);
                let mut previous_id = match prior {
                    Some(prev)
                        if prev.submission_key == target.submission_key
                            && prev.task_id == target.task_id
                            && prev.merge_version == target.merge_version
                            && prev.source_sha256 == target.source_sha256 =>
                    {
                        prev.previous_id
                    }
                    Some(prev) => prev.registration_id.or(prev.previous_id),
                    None => None,
                };
                if previous_id.is_none() {
                    if let Some(req) = read_goldbach_requested(&dir) {
                        let req_head = req["head"].as_str().unwrap_or("");
                        if !req_head.is_empty() && !req_head.eq_ignore_ascii_case(&head) {
                            previous_id = req["submission_id"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string);
                        }
                    }
                }
                let attempt = DispatchAttempt {
                    submission_key: target.submission_key.clone(),
                    task_id: target.task_id.clone(),
                    merge_version: target.merge_version,
                    source_sha256: target.source_sha256.clone(),
                    head,
                    handle: target.binding.as_ref().map(|(_, a)| a.trim().to_string()),
                    previous_id,
                    registration_id: None,
                };
                if write_dispatch_attempt(&dir, &attempt).is_err() {
                    return LocalPreconditionFailed {
                        reason: "attempt_write_failed",
                    };
                }
                Some(attempt)
            } else {
                None
            }
        } else {
            None
        };

        let args = [
            "submit",
            "--model",
            &target.model,
            "--harness",
            &target.harness,
        ];
        match self.run_cli_blocking(
            &dir,
            &args,
            self.submit_timeout,
            MAX_API_RESPONSE_BYTES,
            lock,
        ) {
            Ok(bytes) => {
                let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
                    return SubmitOutcome::OutcomeUnknown;
                };
                let (Ok(submitted), Ok(verdict), Ok(version), Ok(source_sha), Ok(content_sha)) = (
                    optional_bool(&v, "submitted"),
                    optional_str(&v, "verdict"),
                    optional_u64(&v, "version"),
                    optional_str(&v, "source_sha256"),
                    optional_str(&v, "content_sha256"),
                ) else {
                    return SubmitOutcome::OutcomeUnknown;
                };
                if version.is_some_and(|n| n == 0 || n != target.merge_version)
                    || source_sha.is_some_and(|s| s != target.source_sha256)
                    || content_sha.is_some_and(|s| s != target.source_sha256)
                    || (submitted == Some(true) && verdict.is_some_and(|v| v != "ACCEPTED"))
                {
                    return SubmitOutcome::OutcomeUnknown;
                }
                if v["verdict"].as_str() == Some("REJECTED")
                    || v["submitted"] == false
                    || v["conflict"] == true
                    || v["rejected"] == true
                {
                    return SubmitOutcome::OutcomeUnknown;
                }
                let submission_id = v["submission_id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if target.binding.is_some() {
                    // Official desk submit normally returns a registration, not a verdict.
                    // Record fresh registration ID atomically, then stay query-only until
                    // an ACCEPTED verdict names the exact task.
                    if verdict != Some("ACCEPTED")
                        || v["gap"].as_str() != Some(target.task_id.as_str())
                    {
                        if let (Some(id), Some(attempt)) = (submission_id, active_attempt.as_mut())
                        {
                            if v["gap"].as_str() == Some(target.task_id.as_str())
                                && !target.previous_receipt_ids.contains(id)
                                && attempt.previous_id.as_deref() != Some(id)
                            {
                                attempt.registration_id = Some(id.to_string());
                                let _ = write_dispatch_attempt(&dir, attempt);
                            }
                        }
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    let Some(id) = submission_id else {
                        return SubmitOutcome::OutcomeUnknown;
                    };
                    if target.previous_receipt_ids.contains(id) {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    let reported_sha = source_sha
                        .or(content_sha)
                        .map(str::to_string)
                        .unwrap_or(disk_sha);
                    let resolved_version = version
                        .filter(|&ver| ver > 0)
                        .or_else(|| (target.merge_version > 0).then_some(target.merge_version));
                    if reported_sha != target.source_sha256
                        || resolved_version != Some(target.merge_version)
                    {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    return SubmitOutcome::Accepted {
                        receipt_id: id.to_string(),
                        source_sha256: reported_sha,
                        run_id: v["run_id"].as_u64().filter(|&r| r > 0),
                        version: resolved_version,
                        total_points: v["points"].as_f64().filter(|p| p.is_finite() && *p > 0.0),
                    };
                }
                if v["submitted"] == true
                    && v["verdict"]
                        .as_str()
                        .is_none_or(|verdict| verdict == "ACCEPTED")
                    && v["gap"].as_str() == Some(target.task_id.as_str())
                    && v["verdict"].as_str() != Some("REJECTED")
                    && version.is_none_or(|ver| ver == target.merge_version)
                {
                    if let Some(id) = submission_id {
                        if target.previous_receipt_ids.contains(id) {
                            return SubmitOutcome::OutcomeUnknown;
                        }
                        return SubmitOutcome::Accepted {
                            receipt_id: id.to_string(),
                            source_sha256: target.source_sha256.clone(),
                            run_id: v["run_id"].as_u64().filter(|&r| r > 0),
                            version: (target.merge_version > 0).then_some(target.merge_version),
                            total_points: v["points"]
                                .as_f64()
                                .filter(|p| p.is_finite() && *p > 0.0),
                        };
                    }
                }
                if let Some(id) = submission_id {
                    if target.previous_receipt_ids.contains(id) {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    if v["verdict"].as_str() != Some("ACCEPTED") {
                        if let Some(attempt) = active_attempt.as_mut() {
                            if v["gap"].as_str() == Some(target.task_id.as_str())
                                && attempt.previous_id.as_deref() != Some(id)
                            {
                                attempt.registration_id = Some(id.to_string());
                                let _ = write_dispatch_attempt(&dir, attempt);
                            }
                        }
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    let Some(reported_sha) = v["source_sha256"]
                        .as_str()
                        .or_else(|| v["content_sha256"].as_str())
                    else {
                        return SubmitOutcome::OutcomeUnknown;
                    };
                    let Some(version) = v["version"].as_u64().filter(|&ver| ver > 0) else {
                        return SubmitOutcome::OutcomeUnknown;
                    };
                    if v["gap"].as_str() != Some(target.task_id.as_str())
                        || reported_sha != target.source_sha256
                        || source_sha.is_some_and(|sha| sha != target.source_sha256)
                        || content_sha.is_some_and(|sha| sha != target.source_sha256)
                        || version != target.merge_version
                    {
                        return SubmitOutcome::OutcomeUnknown;
                    }
                    SubmitOutcome::Accepted {
                        receipt_id: id.to_string(),
                        source_sha256: reported_sha.to_string(),
                        run_id: v["run_id"].as_u64().filter(|&r| r > 0),
                        version: Some(version),
                        total_points: v["points"].as_f64().filter(|p| p.is_finite() && *p > 0.0),
                    }
                } else {
                    SubmitOutcome::OutcomeUnknown
                }
            }
            Err(TransportError::CommandNotStarted) => LocalPreconditionFailed {
                reason: "cli_spawn_failed",
            },
            Err(_) => SubmitOutcome::OutcomeUnknown,
        }
    }
}
