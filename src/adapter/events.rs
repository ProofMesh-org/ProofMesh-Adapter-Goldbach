use super::*;

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && value.bytes().any(|b| b != b'0')
}

impl Adapter {
    fn validate_event_shape(&self, envelope: &EventEnvelope) -> Result<(), AdapterError> {
        if envelope.position == 0 {
            return Err(AdapterError::InvalidEvent(
                "position must be positive".into(),
            ));
        }
        let event = &envelope.event;
        if event.schema_version != 1
            || !valid_id(&event.event_id)
            || !valid_id(&event.project_id)
            || !valid_id(&event.delivery_id)
            || event.authorization_version == 0
            || event.kind.len() > 128
        {
            return Err(AdapterError::InvalidEvent("invalid envelope fields".into()));
        }
        if event.kind == "delivery.accepted" && !valid_digest(&event.source_sha256) {
            return Err(AdapterError::InvalidEvent(
                "source_sha256 must be 64 lowercase non-zero hex characters".into(),
            ));
        }
        Ok(())
    }

    pub fn ingest(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ingest_from_feed(actor, envelope, now_ms)
    }

    pub(crate) fn ingest_from_feed(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        self.validate_event_shape(&envelope)?;
        let fingerprint = sha256_hex(
            &serde_json::to_vec(&envelope)
                .map_err(|e| AdapterError::InvalidEvent(e.to_string()))?,
        );
        let event = &envelope.event;
        let ledger = store::Ledger::open(self.store.as_ref())?;
        let seen = match self.event_receipts.get(&event.event_id) {
            Some(previous) => Some(previous.clone()),
            None => ledger.receipt(&event.event_id)?,
        };
        if let Some(previous) = seen {
            if previous.fingerprint != fingerprint {
                return Err(AdapterError::EventIdConflict(event.event_id.clone()));
            }
            let mut receipt = previous.receipt.clone();
            receipt.deduplicated = true;
            return Ok(receipt);
        }
        if self.positions.contains_key(&envelope.position) || ledger.contains(envelope.position)? {
            return Err(AdapterError::PositionCollision(envelope.position));
        }
        // Finish all fallible reads before mutating the intent or the cursor.
        let mut cursor = self.contiguous_position;
        if cursor.checked_add(1) == Some(envelope.position) {
            cursor = envelope.position;
            while let Some(next) = cursor.checked_add(1) {
                if !self.positions.contains_key(&next) && !ledger.contains(next)? {
                    break;
                }
                cursor = next;
            }
        }
        let disposition = self.classify_event(event, envelope.position, now_ms)?;
        let receipt = EventReceipt {
            event_id: event.event_id.clone(),
            position: envelope.position,
            disposition,
            deduplicated: false,
        };
        self.event_receipts.insert(
            event.event_id.clone(),
            SeenEvent {
                fingerprint,
                receipt: receipt.clone(),
            },
        );
        self.positions
            .insert(envelope.position, event.event_id.clone());
        self.contiguous_position = cursor;
        self.updated_at_ms = now_ms;
        Ok(receipt)
    }

    fn classify_event(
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

    fn withdraw_delivery(&mut self, event: &GatewayEvent, now_ms: u64) -> Disposition {
        let mut selected: Option<String> = None;
        for submission in self.submissions.values_mut() {
            if submission.project_id != event.project_id
                || submission.delivery_id != event.delivery_id
                || submission.status == SubmissionStatus::Reconciled
                || submission.withdrawn
                || submission.superseded_by_version.is_some()
                || (event.merge_version > 0 && submission.merge_version > event.merge_version)
            {
                continue;
            }
            submission.withdrawn = true;
            submission.updated_at_ms = now_ms;
            match submission.status {
                SubmissionStatus::AwaitingRecheck
                | SubmissionStatus::Pending
                | SubmissionStatus::Paused
                | SubmissionStatus::RetryScheduled => {
                    submission.status = SubmissionStatus::Withdrawn;
                    submission.next_retry_at_ms = None;
                    submission.last_error = Some("delivery_retracted".into());
                }
                SubmissionStatus::Dispatching | SubmissionStatus::UncertainAwaitingQuery => {
                    submission.last_error = Some("delivery_retracted_while_in_flight".into());
                }
                _ => {}
            }
            selected = Some(submission.key.clone());
        }
        match selected {
            Some(key) => Disposition::RetractionRecorded { key },
            None => Disposition::Ignored {
                reason: IgnoreReason::RetractionWithoutTrackedIntent,
            },
        }
    }
}
