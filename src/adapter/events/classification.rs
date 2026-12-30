use super::*;

impl Adapter {
    pub(super) fn classify_event(
        &mut self,
        event: &GatewayEvent,
        position: u64,
        now_ms: u64,
    ) -> Result<Disposition, AdapterError> {
        let grant = self.projects.get(&event.project_id);
        if !grant.is_some_and(|g| g.authorized) {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::ProjectNotAuthorized,
            });
        }
        if grant.map(|g| g.authorization_version) != Some(event.authorization_version) {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::AuthorizationVersionMismatch,
            });
        }
        if event.kind == "delivery.retracted" {
            let marker = self
                .retractions
                .entry(event.project_id.clone())
                .or_default()
                .entry(event.delivery_id.clone())
                .or_default();
            if event.merge_version == 0 {
                marker.through_position = marker.through_position.max(position);
            } else {
                marker.through_version = marker.through_version.max(event.merge_version);
            }
            return Ok(self.withdraw_delivery(event, now_ms));
        }
        if event.kind != "delivery.accepted" {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotAcceptedDelivery,
            });
        }
        if !event.root {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotRootDelivery,
            });
        }
        if event.evidence_level != EXPECTED_EVIDENCE {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotFinalEvidence,
            });
        }
        if event.merge_version == 0 {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::ZeroMergeVersion,
            });
        }
        if let Some(final_version) = self.final_versions.get(&event.project_id) {
            if event.merge_version < final_version.merge_version {
                return Ok(Disposition::Ignored {
                    reason: IgnoreReason::StaleMergeVersion,
                });
            }
            if event.merge_version == final_version.merge_version {
                let key =
                    submission_key(&event.project_id, &event.delivery_id, event.merge_version);
                if event.source_sha256 != final_version.source_sha256
                    || event.delivery_id != final_version.delivery_id
                {
                    return Err(AdapterError::SourceMismatch(key));
                }
                return Ok(Disposition::AlreadyTracked { key });
            }
        }
        let key = submission_key(&event.project_id, &event.delivery_id, event.merge_version);
        if let Some(existing) = self.submissions.get(&key) {
            return if existing.source_sha256 == event.source_sha256 {
                Ok(Disposition::AlreadyTracked { key })
            } else {
                Err(AdapterError::SourceMismatch(key))
            };
        }

        if self
            .retractions
            .get(&event.project_id)
            .and_then(|by_delivery| by_delivery.get(&event.delivery_id))
            .is_some_and(|r| {
                event.merge_version <= r.through_version || position <= r.through_position
            })
        {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::Retracted,
            });
        }
        for other in self.submissions.values_mut() {
            if other.project_id == event.project_id
                && other.key != key
                && other.superseded_by_version.is_none()
                && !other.status.terminal()
            {
                other.superseded_by_version = Some(event.merge_version);
                match other.status {
                    SubmissionStatus::AwaitingRecheck
                    | SubmissionStatus::Pending
                    | SubmissionStatus::Paused
                    | SubmissionStatus::RetryScheduled => {
                        other.status = SubmissionStatus::Superseded;
                        other.next_retry_at_ms = None;
                        other.last_error = Some("superseded_by_newer_final_merge".into());
                        other.updated_at_ms = now_ms;
                    }
                    _ => {}
                }
            }
        }
        let submission = Submission {
            key: key.clone(),
            project_id: event.project_id.clone(),
            delivery_id: event.delivery_id.clone(),
            merge_version: event.merge_version,
            source_sha256: event.source_sha256.clone(),
            authorization_version: event.authorization_version,
            origin_event_id: event.event_id.clone(),
            status: SubmissionStatus::AwaitingRecheck,
            attempts: 0,
            next_retry_at_ms: None,
            last_error: None,
            official_receipt: None,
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
            withdrawn: false,
            superseded_by_version: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        self.submissions.insert(key.clone(), submission);
        self.final_versions.insert(
            event.project_id.clone(),
            FinalVersion {
                merge_version: event.merge_version,
                delivery_id: event.delivery_id.clone(),
                source_sha256: event.source_sha256.clone(),
                event_id: event.event_id.clone(),
            },
        );
        Ok(Disposition::NeedsRecheck { key })
    }
}
