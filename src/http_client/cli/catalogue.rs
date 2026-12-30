use crate::http_client::{
    CatalogueBundle, GoldbachCliBridge, TransportError, MAX_CATALOGUE_OUTPUT_BYTES,
};
use serde_json::Value;

impl GoldbachCliBridge {
    pub(super) fn read_catalogue_blocking(
        &self,
        problem: &str,
    ) -> Result<CatalogueBundle, TransportError> {
        if problem.is_empty()
            || !problem
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(TransportError::Command("invalid problem identifier"));
        }
        let work_dir = self
            .cli
            .parent()
            .ok_or(TransportError::Command("cli has no parent dir"))?;
        let bytes = self.run_cli_blocking(
            work_dir,
            &["catalogue-status", "--problem", problem],
            self.catalogue_timeout,
            MAX_CATALOGUE_OUTPUT_BYTES,
            None,
        )?;
        let manifest: Value = serde_json::from_slice(&bytes).map_err(|_| TransportError::Decode)?;
        if !crate::gateway_catalogue::manifest_matches_desk(&manifest, problem, self.strict_desk) {
            return Err(TransportError::Decode);
        }
        let active = manifest["gaps"]
            .as_array()
            .cloned()
            .ok_or(TransportError::Decode)?;
        Ok((manifest.clone(), manifest, active))
    }
}
