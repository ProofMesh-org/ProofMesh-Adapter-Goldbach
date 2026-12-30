//! Signed distributions settlement/reversal loop, Host settlement sink push,
//! reflux congestion scan, and task breaker evaluation.

mod breaker;
mod congestion;
mod distributions;
mod roster;

use super::{AdapterRuntime, DispatchLock, RuntimeError};
use crate::cutover_store::StoreError;

impl AdapterRuntime {
    /// One-time, local-only upgrade. Require independent confirmation of both
    /// values and never allow an existing binding to be replaced.
    pub fn bind_legacy_settlements(
        config: &crate::config::RuntimeConfig,
        origin: &str,
        project: &str,
    ) -> Result<(), RuntimeError> {
        config.validate()?;
        if origin != config.host_origin()
            || project != config.project_id
            || !config.db_path.is_file()
        {
            return Err(StoreError::Query(
                "expected existing database and exact configured Host origin and project".into(),
            )
            .into());
        }
        let _lock =
            DispatchLock::acquire(&config.db_path).map_err(|_| RuntimeError::DispatchLock)?;
        crate::cutover_store::CutoverStore::open(&config.db_path)?
            .bind_settlement_target(config, true)?;
        Ok(())
    }
}
