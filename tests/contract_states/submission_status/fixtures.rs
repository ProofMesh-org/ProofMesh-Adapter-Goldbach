fn paused_fixture() -> StateFixture {
    let mut f = StateFixture::awaiting_recheck();
    f.recheck();
    f.dispatch();
    f.authorize(1, false);
    f.confirm_absent(503);
    assert_eq!(f.status(), SubmissionStatus::Paused);
    f
}

fn fixtures_for(target: SubmissionStatus) -> Vec<StateFixture> {
    let list = match target {
        SubmissionStatus::AwaitingRecheck => {
            let fresh = StateFixture::awaiting_recheck();
            let mut resumed = paused_fixture();
            resumed.authorize(1, true);
            vec![fresh, resumed]
        }
        SubmissionStatus::Pending => {
            let mut fresh = StateFixture::awaiting_recheck();
            fresh.recheck();
            let mut resumed = paused_fixture();
            resumed.authorize(1, true);
            resumed.recheck();
            let mut exhausted = resumed.clone();
            exhausted.adapter.config.max_attempts = 1;
            vec![fresh, resumed, exhausted]
        }
        SubmissionStatus::Dispatching => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            let mut deauth = normal.clone();
            deauth.authorize(1, false);
            let mut retracted = normal.clone();
            retracted.ingest_retraction();
            let mut superseded = normal.clone();
            superseded.ingest_superseding();
            vec![normal, deauth, retracted, superseded]
        }
        SubmissionStatus::RetryScheduled => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            normal.confirm_absent(503);
            let mut exhausted = normal.clone();
            exhausted.adapter.config.max_attempts = 1;
            vec![normal, exhausted]
        }
        SubmissionStatus::UncertainAwaitingQuery => {
            let mut normal = StateFixture::awaiting_recheck();
            normal.recheck();
            normal.dispatch();
            normal.outcome_unknown();
            let mut deauth = normal.clone();
            deauth.authorize(1, false);
            let mut retracted = normal.clone();
            retracted.ingest_retraction();
            let mut superseded = normal.clone();
            superseded.ingest_superseding();
            vec![normal, deauth, retracted, superseded]
        }
        SubmissionStatus::Paused => {
            let deauth = paused_fixture();
            let mut rotated = deauth.clone();
            rotated.authorize(2, true);
            vec![deauth, rotated]
        }
        SubmissionStatus::Reconciled => {
            let mut f = StateFixture::awaiting_recheck();
            f.recheck();
            f.dispatch();
            f.reconcile("rcpt-1");
            vec![f]
        }
        SubmissionStatus::FailedTerminal => {
            let mut f = StateFixture::awaiting_recheck();
            f.recheck();
            f.dispatch();
            f.confirm_absent(400);
            vec![f]
        }
        SubmissionStatus::Superseded => {
            let mut zero_attempts = StateFixture::awaiting_recheck();
            zero_attempts.ingest_superseding();
            let mut after_attempt = StateFixture::awaiting_recheck();
            after_attempt.recheck();
            after_attempt.dispatch();
            after_attempt.confirm_absent(503);
            after_attempt.ingest_superseding();
            vec![zero_attempts, after_attempt]
        }
        SubmissionStatus::Withdrawn => {
            let mut zero_attempts = StateFixture::awaiting_recheck();
            zero_attempts.ingest_retraction();
            let mut after_attempt = StateFixture::awaiting_recheck();
            after_attempt.recheck();
            after_attempt.dispatch();
            after_attempt.confirm_absent(503);
            after_attempt.ingest_retraction();
            vec![zero_attempts, after_attempt]
        }
    };
    for fixture in &list {
        assert_eq!(fixture.status(), target);
    }
    list
}
