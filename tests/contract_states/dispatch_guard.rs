use super::*;

fn phase_label(phase: DispatchGuardPhase) -> String {
    // Exhaustive match ensures adding/removing a variant breaks compilation here.
    match phase {
        DispatchGuardPhase::Acquiring
        | DispatchGuardPhase::Sending
        | DispatchGuardPhase::Unknown => {}
    }
    serde_json::to_value(phase)
        .unwrap()
        .as_str()
        .expect("DispatchGuardPhase serializes as string")
        .to_string()
}

pub(super) fn dispatch_guard_phase_matrix() -> BTreeMap<String, Vec<String>> {
    let none = "(none)".to_string();
    let acquiring = phase_label(DispatchGuardPhase::Acquiring);
    let sending = phase_label(DispatchGuardPhase::Sending);
    let unknown = phase_label(DispatchGuardPhase::Unknown);

    let mut map = BTreeMap::new();
    for (from, to) in [
        (none.clone(), vec![acquiring.clone()]),
        (acquiring, vec![none.clone(), sending.clone()]),
        (sending, vec![none.clone(), unknown.clone()]),
        (unknown, vec![none]),
    ] {
        let sorted: BTreeSet<String> = to.into_iter().collect();
        map.insert(from, sorted.into_iter().collect());
    }
    map
}

#[test]
fn dispatch_guard_phase_serialization_and_persistence_lifecycle() {
    let phases = DISPATCH_GUARD_PHASES;
    let serialized: Vec<String> = phases.iter().copied().map(phase_label).collect();
    assert_eq!(serialized, vec!["acquiring", "sending", "unknown"]);
    for (&phase, wire) in phases.iter().zip(&serialized) {
        let roundtrip: DispatchGuardPhase = serde_json::from_value(json!(wire)).unwrap();
        assert_eq!(roundtrip, phase);
    }

    let matrix = dispatch_guard_phase_matrix();
    assert_eq!(matrix["(none)"], vec!["acquiring"]);
    assert_eq!(matrix["unknown"], vec!["(none)"]);

    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("guard_phases.sqlite3");
    let mut fixture = StateFixture::awaiting_recheck();
    fixture.recheck();
    fixture.dispatch();

    for phase in [
        Some(DispatchGuardPhase::Acquiring),
        Some(DispatchGuardPhase::Sending),
        Some(DispatchGuardPhase::Unknown),
        None,
    ] {
        let sub = fixture.adapter.submissions.get_mut(&fixture.key).unwrap();
        sub.dispatch_guard_phase = phase;
        fixture.adapter.persist(&fixture.actor, &db_path).unwrap();
        let reloaded = Adapter::load(&db_path).unwrap();
        assert_eq!(
            reloaded.submissions[&fixture.key].dispatch_guard_phase,
            phase
        );
    }
}
