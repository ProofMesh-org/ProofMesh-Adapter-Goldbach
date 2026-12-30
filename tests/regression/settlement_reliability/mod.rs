use super::*;
use pm_goldbach_adapter::cutover_store::CutoverStore;

mod corrections;
mod delivery;
mod receipt_ownership;

fn parked(path: &std::path::Path, origin: &str) -> RuntimeConfig {
    let mut cfg = test_config(path.into(), origin, "http://127.0.0.1:1");
    cfg.report_secret = None;
    cfg.report_signer_uid = None;
    cfg
}

fn post(store: &CutoverStore, desk: &str, receipt: &str, member: &str) {
    let pass = StagedProblemPass {
        receipt_key: receipt.into(),
        task_id: format!("L-{receipt}"),
        desk: Some(desk.into()),
        ratio_vector: BTreeMap::from([(member.into(), 1.0)]),
        frozen_request_body: Some(r#"{"members":[{"uid":101}]}"#.into()),
        frozen_uid_members: Some(vec![(101, member.into())]),
        ..Default::default()
    };
    store.stage_pass(&pass, 1.).unwrap();
    apply_report_result(
        store,
        desk,
        receipt,
        &ReportOutcome::Posted {
            awards: vec![(101, 5)],
        },
        &Roster::new(),
        10.,
    )
    .unwrap();
}

fn reverse(store: &CutoverStore, desk: &str, receipt: &str) {
    apply_report_result(
        store,
        desk,
        receipt,
        &ReportOutcome::Reversed,
        &Roster::new(),
        10.,
    )
    .unwrap();
}
