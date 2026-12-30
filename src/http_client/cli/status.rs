use super::attempt::{attempt_confirms_receipt, read_dispatch_attempt};
use super::checkout::matches_lease;
use super::{optional_bool, optional_str, optional_u64};
use crate::http_client::{
    DispatchTarget, GoldbachCliBridge, QueryStatusOutcome, MAX_API_RESPONSE_BYTES,
};
use serde_json::Value;

impl GoldbachCliBridge {
    pub(super) fn query_status_blocking(&self, target: &DispatchTarget) -> QueryStatusOutcome {
        let Ok(dir) = self.resolve_checkout_dir(&target.task_id) else {
            // Unmounted / missing / invalid checkout directory MUST NOT return
            // `NotFound`, which would authorize a duplicate submission retry.
            return QueryStatusOutcome::Unavailable;
        };
        if !matches_lease(&dir, target) {
            return QueryStatusOutcome::Unavailable;
        }
        let Ok(bytes) = self.run_cli_blocking(
            &dir,
            &["status", "--json"],
            self.status_timeout,
            MAX_API_RESPONSE_BYTES,
            None,
        ) else {
            return QueryStatusOutcome::Unavailable;
        };
        let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
            return QueryStatusOutcome::Unavailable;
        };
        let (
            Ok(submitted),
            Ok(verdict),
            Ok(state),
            Ok(version_field),
            Ok(source_sha),
            Ok(content_sha),
            Ok(gap_field),
            Ok(remote_handle),
            Ok(explicit_conflict),
            Ok(explicit_rejected),
        ) = (
            optional_bool(&v, "submitted"),
            optional_str(&v, "verdict"),
            optional_str(&v, "state"),
            optional_u64(&v, "version"),
            optional_str(&v, "source_sha256"),
            optional_str(&v, "content_sha256"),
            optional_str(&v, "gap"),
            optional_str(&v, "handle"),
            optional_bool(&v, "conflict"),
            optional_bool(&v, "rejected"),
        )
        else {
            return QueryStatusOutcome::Unavailable;
        };
        if gap_field.is_some_and(|gap| gap != target.task_id) {
            return QueryStatusOutcome::Unavailable;
        }
        if let (Some((_, account)), Some(handle)) = (&target.binding, remote_handle) {
            if account.trim().is_empty() || !handle.eq_ignore_ascii_case(account.trim()) {
                return QueryStatusOutcome::Unavailable;
            }
        }
        let attempt = read_dispatch_attempt(&dir);
        let submission_id = v["submission_id"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match submission_id {
            Some(id) => {
                // Reject stale prior-version receipts BEFORE classifying as
                // Found, Rejected, or NotFound.
                let (prev_id, reg_id) = match attempt.as_ref() {
                    Some(a) => (a.previous_id.as_deref(), a.registration_id.as_deref()),
                    None => (None, None),
                };
                if target.previous_receipt_ids.contains(id)
                    || prev_id == Some(id)
                    || reg_id.is_some_and(|reg| reg != id)
                {
                    return QueryStatusOutcome::Unavailable;
                }
                // Live `goldbach-proofs-cli status --json` reports `state: "accepted"`
                // (sometimes without an uppercase `verdict` field); honor either an
                // explicit `ACCEPTED` verdict or an unambiguous `state: "accepted"`
                // with no contradictory verdict.
                let accepted = match verdict {
                    Some(v_str) => v_str.eq_ignore_ascii_case("ACCEPTED"),
                    None => state.is_some_and(|s| s.eq_ignore_ascii_case("accepted")),
                };
                let verdict_rejected =
                    verdict.is_some_and(|v_str| v_str.eq_ignore_ascii_case("REJECTED"));
                let state_lower = state.map(str::to_ascii_lowercase);
                let state_rejected = state_lower.as_deref() == Some("rejected");
                let state_not_found = matches!(
                    state_lower.as_deref(),
                    Some("released" | "expired" | "error")
                );
                let in_flight_state = matches!(
                    state_lower.as_deref(),
                    Some(
                        "working"
                            | "submitting"
                            | "submitted"
                            | "checking"
                            | "kernel_verified"
                            | "pending"
                            | "claiming"
                            | "claimed"
                    )
                );
                let in_flight_verdict = verdict.is_some_and(|v_str| {
                    matches!(
                        v_str.to_ascii_lowercase().as_str(),
                        "working" | "submitting" | "submitted" | "checking" | "pending"
                    )
                });
                let is_rejected = verdict_rejected
                    || state_rejected
                    || explicit_conflict == Some(true)
                    || explicit_rejected == Some(true);

                if accepted
                    && (submitted == Some(false)
                        || is_rejected
                        || state_not_found
                        || in_flight_state)
                {
                    return QueryStatusOutcome::Unavailable;
                }
                if is_rejected {
                    if source_sha.is_some_and(|sha| sha != target.source_sha256)
                        || content_sha.is_some_and(|sha| sha != target.source_sha256)
                        || version_field.is_some_and(|ver| ver != target.merge_version)
                    {
                        return QueryStatusOutcome::Unavailable;
                    }
                    let reason = optional_str(&v, "reason")
                        .ok()
                        .flatten()
                        .or_else(|| optional_str(&v, "error").ok().flatten())
                        .or(verdict)
                        .or(state)
                        .unwrap_or(if explicit_conflict == Some(true) {
                            "conflict"
                        } else {
                            "rejected"
                        })
                        .to_string();
                    return QueryStatusOutcome::Rejected { reason };
                }
                if state_not_found {
                    if source_sha.is_some_and(|sha| sha != target.source_sha256)
                        || content_sha.is_some_and(|sha| sha != target.source_sha256)
                        || version_field.is_some_and(|ver| ver != target.merge_version)
                    {
                        return QueryStatusOutcome::Unavailable;
                    }
                    return QueryStatusOutcome::NotFound;
                }
                if in_flight_state || in_flight_verdict || !accepted || submitted == Some(false) {
                    return QueryStatusOutcome::Unavailable;
                }

                let explicit_sha = source_sha.or(content_sha).map(str::to_string);
                let explicit_version = version_field.filter(|&ver| ver > 0);
                let (observed_sha, version) = match (explicit_sha, explicit_version) {
                    (Some(sha), Some(ver)) => (sha, ver),
                    (opt_sha, opt_ver) => {
                        if !attempt_confirms_receipt(&dir, target, attempt.as_ref(), &v, id) {
                            return QueryStatusOutcome::Unavailable;
                        }
                        let sha = opt_sha.unwrap_or_else(|| target.source_sha256.clone());
                        let ver = opt_ver.unwrap_or(target.merge_version);
                        if ver == 0 {
                            return QueryStatusOutcome::Unavailable;
                        }
                        (sha, ver)
                    }
                };
                if gap_field != Some(target.task_id.as_str())
                    || observed_sha != target.source_sha256
                    || source_sha.is_some_and(|sha| sha != target.source_sha256)
                    || content_sha.is_some_and(|sha| sha != target.source_sha256)
                    || version != target.merge_version
                {
                    return QueryStatusOutcome::Unavailable;
                }
                QueryStatusOutcome::Found {
                    receipt_id: id.to_string(),
                    source_sha256: observed_sha,
                    run_id: v["run_id"]
                        .as_u64()
                        .filter(|&r| r > 0)
                        .or_else(|| v["verification_run_id"].as_u64().filter(|&r| r > 0)),
                    version: Some(version),
                    total_points: v["points"]
                        .as_f64()
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .or_else(|| {
                            v["points_awarded"]
                                .as_f64()
                                .filter(|p| p.is_finite() && *p > 0.0)
                        })
                        .or_else(|| {
                            v["points_locked"]
                                .as_f64()
                                .filter(|p| p.is_finite() && *p > 0.0)
                        }),
                }
            }
            None => {
                let state_lower = state.map(str::to_ascii_lowercase);
                let in_flight = matches!(
                    state_lower.as_deref(),
                    Some(
                        "working"
                            | "submitting"
                            | "submitted"
                            | "checking"
                            | "kernel_verified"
                            | "pending"
                            | "claiming"
                    )
                ) || submitted == Some(true);
                if in_flight {
                    return QueryStatusOutcome::Unavailable;
                }
                if explicit_conflict == Some(true)
                    || explicit_rejected == Some(true)
                    || verdict.is_some_and(|v_str| v_str.eq_ignore_ascii_case("REJECTED"))
                    || state_lower.as_deref() == Some("rejected")
                {
                    let reason = optional_str(&v, "reason")
                        .ok()
                        .flatten()
                        .or_else(|| optional_str(&v, "error").ok().flatten())
                        .or(verdict)
                        .or(state)
                        .unwrap_or(if explicit_conflict == Some(true) {
                            "conflict"
                        } else {
                            "rejected"
                        })
                        .to_string();
                    return QueryStatusOutcome::Rejected { reason };
                }
                let clearly_absent = submitted == Some(false)
                    || matches!(
                        state_lower.as_deref(),
                        Some(
                            "not_found"
                                | "none"
                                | "unsubmitted"
                                | "open"
                                | "idle"
                                | "released"
                                | "expired"
                                | "claimed"
                        )
                    );
                if clearly_absent {
                    QueryStatusOutcome::NotFound
                } else {
                    QueryStatusOutcome::Unavailable
                }
            }
        }
    }
}
