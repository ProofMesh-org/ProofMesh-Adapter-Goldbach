//! Problem-pass capture and staging, ported from `ProofMesh` `pm-data::problem_pass`.
//!
//! When an official submission reaches `Reconciled` (`REMOTE_ACCEPTED`), the pass
//! is captured together with the frozen ratio vector at capture time. Split weights
//! are never recomputed from a later roster.

mod shares;
mod staged;
mod staging;

pub(crate) use shares::equal_shares;
pub use shares::{ratio_vector, uid_members_for_body};
pub use staged::StagedProblemPass;
pub use staging::{stage_new_passes, AcceptedPass, ProblemPassStaging, STAGING_SCHEMA_VERSION};

#[cfg(test)]
mod tests;
