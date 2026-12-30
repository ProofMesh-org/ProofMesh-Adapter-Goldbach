use super::*;

/// A track only matches a project ID. A work ID can also be a delivery ID.
#[derive(Default)]
pub(crate) struct WorkIds<T> {
    pub(crate) tracks: BTreeSet<T>,
    pub(crate) deliveries: BTreeSet<T>,
}

impl<T: Ord + std::borrow::Borrow<str>> WorkIds<T> {
    pub(crate) fn matches(&self, track: &str, delivery: Option<&str>, work: &str) -> bool {
        self.tracks.contains(track)
            || self.deliveries.contains(work)
            || delivery.is_some_and(|id| self.deliveries.contains(id))
    }
}

impl Submission {
    // DispatchStarted charges the current attempt before acquiring the guard.
    pub(crate) fn attempts_before_acquiring(&self) -> u32 {
        self.dispatch_prior_attempts
            .unwrap_or(self.attempts.saturating_sub(1))
    }
}

impl Adapter {
    /// Return all in-flight or uncertain submissions that require an
    /// authoritative gateway status query before any further transition.
    pub fn pending_queries(&self) -> Vec<Effect> {
        let mut effects = Vec::new();
        for sub in self.submissions.values() {
            // Only an earlier attempt could have reached the gateway.
            if sub.dispatch_guard_phase == Some(DispatchGuardPhase::Acquiring)
                && sub.attempts_before_acquiring() == 0
            {
                continue;
            }
            let reason = match sub.status {
                SubmissionStatus::UncertainAwaitingQuery => {
                    if sub.withdrawn {
                        Some(QueryReason::WithdrawnWhileInFlight)
                    } else if sub.superseded_by_version.is_some() {
                        Some(QueryReason::SupersededWhileInFlight)
                    } else {
                        Some(QueryReason::OutcomeUnknown)
                    }
                }
                SubmissionStatus::Dispatching => {
                    if sub.withdrawn {
                        Some(QueryReason::WithdrawnWhileInFlight)
                    } else if sub.superseded_by_version.is_some() {
                        Some(QueryReason::SupersededWhileInFlight)
                    } else {
                        None
                    }
                }
                _ => None,
            };
            if let Some(reason) = reason {
                effects.push(Effect::QueryGateway {
                    key: sub.key.clone(),
                    attempt: sub.attempts,
                    reason,
                });
            }
        }
        effects
    }

    /// Collect all prior official receipt IDs already recorded for `project_id`
    /// (excluding `exclude_key`) across both in-memory submissions and SQLite
    /// `reconciled_receipts` / `submissions_archive`.
    pub fn prior_receipt_ids_for_track(
        &self,
        project_id: &str,
        exclude_key: &str,
    ) -> Result<BTreeSet<String>, AdapterError> {
        self.prior_receipts_on_desk(project_id, exclude_key, "")
    }

    pub(crate) fn prior_receipts_on_desk(
        &self,
        project_id: &str,
        exclude_key: &str,
        desk: &str,
    ) -> Result<BTreeSet<String>, AdapterError> {
        let mut ids: BTreeSet<String> = self
            .submissions
            .values()
            .filter(|s| s.project_id == project_id && s.key != exclude_key)
            .filter_map(|s| s.official_receipt.as_ref())
            .filter(|r| r.matches_desk(desk))
            .map(|r| r.receipt_id.clone())
            .collect();
        let ledger = store::Ledger::open(self.store.as_ref())?;
        ids.extend(ledger.receipt_ids_for_project(project_id, exclude_key, desk)?);
        Ok(ids)
    }

    /// Index the current checkpoint once per scan, borrowing active submission IDs.
    pub(crate) fn pushback_ids(&self) -> (WorkIds<&str>, WorkIds<&str>) {
        let mut started = WorkIds::default();
        let mut received = WorkIds::default();
        for sub in self.submissions.values() {
            if sub.attempts > 0 {
                started.tracks.insert(sub.project_id.as_str());
                started.deliveries.insert(sub.delivery_id.as_str());
            }
            if sub.status == SubmissionStatus::Reconciled {
                received.tracks.insert(sub.project_id.as_str());
                received.deliveries.insert(sub.delivery_id.as_str());
            }
        }
        (started, received)
    }

    /// Resolve the original `authorization_version` for `key` across both
    /// active in-memory submissions and archived SQLite `submissions_archive`.
    pub(crate) fn submission_authorization_version(
        &self,
        key: &str,
    ) -> Result<Option<u64>, AdapterError> {
        if let Some(sub) = self.submissions.get(key) {
            return Ok(Some(sub.authorization_version));
        }
        let ledger = store::Ledger::open(self.store.as_ref())?;
        ledger.submission_authorization_version(key)
    }

    /// Count of terminal submissions archived out of `checkpoint.data` into SQLite.
    pub(crate) fn archived_submission_count(&self) -> Result<usize, AdapterError> {
        store::Ledger::open(self.store.as_ref())?.archived_submission_count()
    }
}
