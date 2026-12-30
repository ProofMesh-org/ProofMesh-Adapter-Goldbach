use super::*;

impl Adapter {
    pub(super) fn withdraw_delivery(&mut self, event: &GatewayEvent, now_ms: u64) -> Disposition {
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
