use super::*;

impl Writer {
    pub fn new(id: impl Into<String>, epoch: u64) -> Result<Self, AdapterError> {
        let id = id.into();
        if !valid_id(&id) || epoch == 0 {
            return Err(AdapterError::InvalidInput(
                "invalid writer identity or epoch",
            ));
        }
        Ok(Self { id, epoch })
    }
}

impl AdapterConfig {
    pub fn validate(&self) -> Result<(), AdapterError> {
        if self.backoff_base_ms == 0
            || self.backoff_max_ms < self.backoff_base_ms
            || self.max_attempts == 0
            || self.circuit_failure_threshold == 0
            || self.circuit_cooldown_ms == 0
        {
            return Err(AdapterError::InvalidInput("invalid adapter configuration"));
        }
        Ok(())
    }
}

impl Default for AdapterConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff_base_ms: 2_000,
            backoff_max_ms: 300_000,
            circuit_failure_threshold: 3,
            circuit_cooldown_ms: 30_000,
        }
    }
}

impl Adapter {
    pub fn new(writer_id: impl Into<String>, epoch: u64) -> Result<Self, AdapterError> {
        let writer = Writer::new(writer_id, epoch)?;
        Ok(Self {
            schema_version: STATE_SCHEMA,
            writer,
            config: AdapterConfig::default(),
            projects: BTreeMap::new(),
            final_versions: BTreeMap::new(),
            submissions: BTreeMap::new(),
            store: None,
            retractions: BTreeMap::new(),
            event_receipts: BTreeMap::new(),
            positions: BTreeMap::new(),
            contiguous_position: 0,
            consecutive_retryable_failures: 0,
            circuit_open_until_ms: None,
            gateway_offline_until_ms: None,
            updated_at_ms: 0,
        })
    }

    pub fn with_config(mut self, config: AdapterConfig) -> Self {
        self.config = config;
        self
    }

    pub fn try_with_config(mut self, config: AdapterConfig) -> Result<Self, AdapterError> {
        config.validate()?;
        self.config = config;
        Ok(self)
    }

    pub(super) fn check_settings(&self) -> Result<(), AdapterError> {
        Writer::new(self.writer.id.clone(), self.writer.epoch)?;
        self.config.validate()
    }

    pub(super) fn ensure_writer(&self, actor: &Writer) -> Result<(), AdapterError> {
        self.check_settings()?;
        if self.schema_version != STATE_SCHEMA || self.writer != *actor {
            return Err(AdapterError::Fenced);
        }
        Ok(())
    }

    pub(super) fn check_clock(&self, now_ms: u64) -> Result<(), AdapterError> {
        if now_ms < self.updated_at_ms {
            Err(AdapterError::ClockRegression)
        } else {
            Ok(())
        }
    }

    pub fn authorize_project(
        &mut self,
        actor: &Writer,
        grant: ProjectGrant,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if !valid_id(&grant.project_id) || grant.authorization_version == 0 {
            return Err(AdapterError::InvalidInput("invalid project grant"));
        }
        if grant.authorized {
            for sub in self.submissions.values_mut() {
                if sub.project_id == grant.project_id
                    && sub.authorization_version == grant.authorization_version
                    && sub.status == SubmissionStatus::Paused
                {
                    sub.status = SubmissionStatus::AwaitingRecheck;
                    sub.updated_at_ms = now_ms;
                }
            }
        }
        self.projects.insert(grant.project_id.clone(), grant);
        self.updated_at_ms = now_ms;
        Ok(())
    }

    /// Transfer the single-writer role. Epochs only move forward; a rolled-back
    /// binary may take over again only with a fresh, higher epoch.
    pub fn takeover(
        &mut self,
        actor: &Writer,
        next: Writer,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if next.epoch <= self.writer.epoch {
            return Err(AdapterError::InvalidInput("writer epoch must increase"));
        }
        Writer::new(next.id.clone(), next.epoch)?;
        self.writer = next;
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub(super) fn authorized_for(&self, sub: &Submission) -> bool {
        self.projects.get(&sub.project_id).is_some_and(|grant| {
            grant.authorized && grant.authorization_version == sub.authorization_version
        })
    }
}
