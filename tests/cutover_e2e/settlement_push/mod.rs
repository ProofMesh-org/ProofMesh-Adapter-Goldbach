use super::*;

fn seed_bound_events(
    db: &std::path::Path,
    url: &str,
) -> pm_goldbach_adapter::cutover_store::CutoverStore {
    let cfg = test_config(db.to_owned(), url, "http://127.0.0.1:1");
    AdapterRuntime::open(cfg).unwrap();
    seed_pending_events(db)
}

// Keep test names in the original settlement_push module.
include!("host_ack.rs");
include!("credentials.rs");
include!("parked_drain.rs");
include!("push_failures.rs");
