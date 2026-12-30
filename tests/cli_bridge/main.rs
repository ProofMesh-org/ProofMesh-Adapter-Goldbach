//! Dedicated unit & subprocess fixture tests for `GoldbachCliBridge`:
//! - Path traversal & symlink escape rejection
//! - 16 MiB `catalogue-status` stdout allowance & `Retry-After` 429 parsing
//! - Proof content hashing/staging & `SourceMismatch` protection (no blind echo)
//! - `query_status` `Unavailable` on missing checkout dir, `verdict == "ACCEPTED"` gating,
//!   and `version` fallback so `StagedProblemPass.reportable()` becomes true
//! - Environment secret isolation & Unix process-group kill on timeout

#![cfg(unix)]

mod catalogue;
mod checkout;
mod execution;
mod fixtures;

use fixtures::{make_target, sha256_hex, write_fake_cli, write_staging_cli};
use pm_goldbach_adapter::http_client::{
    GatewayBridge, GoldbachCliBridge, QueryStatusOutcome, SubmitOutcome, TransportError,
};
use pm_goldbach_adapter::problem_pass::StagedProblemPass;
use reqwest::Url;
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::Path;

include!("staging.rs");
