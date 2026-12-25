//! Opt-in contract probe against a local Host implementing dispatch guards.
//! Set the `PM_GUARD_TEST_*` variables listed below, then run this ignored test.

use pm_goldbach_adapter::http_client::{DispatchGuardRequest, ProofMeshHostClient};
use reqwest::Url;

/// Real Host integration entry point. It creates and then removes one short
/// lived guard against the supplied test work item.
///
/// Required environment: `PM_GUARD_TEST_HOST_URL`, `PM_GUARD_TEST_TOKEN`,
/// `PM_GUARD_TEST_PROJECT`, `PM_GUARD_TEST_WORK`, `PM_GUARD_TEST_DELIVERY`,
/// `PM_GUARD_TEST_WORK_VERSION`, `PM_GUARD_TEST_LEASE_EPOCH`,
/// `PM_GUARD_TEST_MANIFEST_VERSION`, `PM_GUARD_TEST_BENCH_ID`,
/// `PM_GUARD_TEST_KIND`, `PM_GUARD_TEST_CONTENT_SHA256`.
#[tokio::test]
#[ignore = "requires an explicitly configured local ProofMesh Host test project"]
async fn acquire_and_release_real_host_dispatch_guard() {
    let env = |key: &str| std::env::var(key).unwrap_or_else(|_| panic!("missing {key}"));
    let base = Url::parse(&env("PM_GUARD_TEST_HOST_URL")).unwrap();
    let client = ProofMeshHostClient::new(base, Some(env("PM_GUARD_TEST_TOKEN"))).unwrap();
    let project = env("PM_GUARD_TEST_PROJECT");
    let work = env("PM_GUARD_TEST_WORK");
    let request = DispatchGuardRequest {
        guard_id: uuid::Uuid::new_v4().to_string(),
        delivery_id: env("PM_GUARD_TEST_DELIVERY"),
        work_version: env("PM_GUARD_TEST_WORK_VERSION").parse().unwrap(),
        lease_epoch: env("PM_GUARD_TEST_LEASE_EPOCH").parse().unwrap(),
        manifest_version: env("PM_GUARD_TEST_MANIFEST_VERSION"),
        bench_id: env("PM_GUARD_TEST_BENCH_ID"),
        kind: env("PM_GUARD_TEST_KIND"),
        content_sha256: env("PM_GUARD_TEST_CONTENT_SHA256"),
        evidence_level: Some("l2_merged".into()),
    };
    client
        .acquire_dispatch_guard(&project, &work, &request)
        .await
        .unwrap();
    client
        .release_dispatch_guard(&project, &work, &request.guard_id)
        .await
        .unwrap();
}
