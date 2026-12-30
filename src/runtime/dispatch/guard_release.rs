use super::{AdapterRuntime, RuntimeError};

impl AdapterRuntime {
    pub(super) async fn release_submission_guard(
        &mut self,
        key: &str,
        work_id: &str,
        ts: u64,
    ) -> Result<(), RuntimeError> {
        let Some(guard_id) = self
            .adapter
            .submissions
            .get(key)
            .and_then(|s| s.dispatch_guard_id.clone())
        else {
            return Ok(());
        };
        let sub = self.adapter.submissions.get(key).unwrap();
        let project = sub
            .dispatch_guard_project_id
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        let host_digest = sub
            .dispatch_guard_host_digest
            .as_deref()
            .ok_or(RuntimeError::DispatchLock)?;
        if project != self.config.project_id || host_digest != self.guard_environment_digest() {
            return Err(RuntimeError::DispatchLock);
        }
        self.host
            .release_dispatch_guard(project, work_id, &guard_id)
            .await?;
        if let Some(sub) = self.adapter.submissions.get_mut(key) {
            if sub.dispatch_guard_id.as_deref() == Some(&guard_id) {
                sub.dispatch_guard_id = None;
                sub.dispatch_guard_work_id = None;
                sub.dispatch_guard_project_id = None;
                sub.dispatch_guard_host_digest = None;
                sub.dispatch_guard_phase = None;
                sub.dispatch_prior_status = None;
                sub.dispatch_prior_attempts = None;
                sub.dispatch_prior_next_retry_at_ms = None;
                sub.updated_at_ms = ts;
                self.adapter.updated_at_ms = ts;
            }
        }
        self.adapter.persist(&self.writer, &self.config.db_path)?;
        Ok(())
    }
}
