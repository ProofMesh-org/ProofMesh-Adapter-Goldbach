#[derive(Default)]
struct MockHostState {
    requests: usize,
    works: Vec<Value>,
    deliveries: Vec<Value>,
    work_overrides: HashMap<String, Value>,
    delivery_overrides: HashMap<String, Value>,
    change_after_read: Option<Value>,
    change_after_work_reads: Option<(usize, Value)>,
    change_after_guard: Option<Value>,
    fail_work_reads: usize,
    fail_work_after_guard: bool,
    active_guards: HashMap<String, Value>,
    /// Durable guard -> (project, work) binding, retained after release as a
    /// tombstone so repeated releases stay idempotent and wrong bindings fail.
    guard_bindings: HashMap<String, (String, String)>,
    guard_acquires: usize,
    guard_acquire_attempts: usize,
    guard_releases: usize,
    guard_release_replays: usize,
    guard_release_unknown: usize,
    invalid_guard_requests: usize,
    invalid_guard_releases: usize,
    fail_acquire_503: bool,
    acquire_wrong_guard_id: bool,
    acquire_inactive: bool,
    fail_guard_release: bool,
    fail_guard_release_work: Option<String>,
    fail_settlement_pushes: usize,
    hide_delivery_list: bool,
    roster: Vec<Value>,
    fail_roster: bool,
    settlement_events: Vec<Value>,
    settlement_token: Option<&'static str>,
    settlement_reply: Option<(StatusCode, Value)>,
    settlement_attempts: usize,
    settlement_reject_keys: HashMap<String, (StatusCode, Value)>,
    saw_bad_auth: bool,
}

/// Expected frozen batch identity for the distributions request endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ExpectedDistribution {
    desk: String,
    gap: String,
    submission_id: String,
    run_id: u64,
    version: u64,
    total: u64,
}

#[derive(Default)]
struct MockGoldbachState {
    verdict_status: String,
    awards: Vec<(u64, u64)>,
    distribution_attempts: usize,
    distribution_calls: usize,
    force_429: bool,
    force_500: bool,
    force_oversized: bool,
    force_redirect: bool,
    saw_host_token_leak: bool,
    saw_invalid_hmac: bool,
    /// Optional exact frozen request identity to compare every POST against.
    expected_distribution: Option<ExpectedDistribution>,
    /// Most recent distributions request body (even if contract validation failed).
    last_distribution_body: Option<Value>,
    /// Every distributions request body that passed HMAC authentication.
    distribution_bodies: Vec<Value>,
    /// Contract violations observed on authenticated distributions requests.
    distribution_validation_errors: Vec<String>,
}
