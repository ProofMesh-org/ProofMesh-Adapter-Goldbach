use super::*;
use serde_json::json;

#[test]
fn full_priority_idle_then_full_respects_deadline() {
    let mut progress = Progress::read(&json!({})).unwrap();
    for (now, expected) in [
        (1000., Decision::Run(Tier::Full)),
        (1020., Decision::Run(Tier::Priority)),
        (1025., Decision::Idle),
        (1310., Decision::Run(Tier::Full)),
    ] {
        let decision = progress.due(now, 300., 15.);
        assert_eq!(decision, expected);
        if let Decision::Run(tier) = decision {
            progress = progress
                .advance(Update::Finished {
                    tier,
                    at: now,
                    checked: 1,
                    grace_pauses: 0,
                    retirements: 0,
                })
                .unwrap();
        }
    }
    progress = progress
        .advance(Update::RateLimited { until: 1400. })
        .unwrap();
    assert_eq!(progress.due(1350., 300., 15.), Decision::Deferred(1400.));
    assert_eq!(
        (progress.full_sync_runs, progress.priority_sync_runs),
        (2, 1)
    );
    assert_eq!(progress.retry_after, 1400.);
}

#[test]
fn two_tier_tick_and_rate_limit_boundaries() {
    let mut p = Progress::read(&json!({"priority_checks":true,"last_full_sync_at":-1})).unwrap();
    let finish = |tier, at| Update::Finished {
        tier,
        at,
        checked: 3,
        grace_pauses: 1,
        retirements: 2,
    };
    for (now, tier) in [(1000., Tier::Full), (1001., Tier::Priority)] {
        assert_eq!(p.due(now, 300., 15.), Decision::Run(tier));
        p = p.advance(finish(tier, now)).unwrap();
    }
    assert_eq!(p.priority_checks, 3);
    assert_eq!(p.grace_period_pauses, 2);
    assert_eq!(p.fast_retirements, 4);
    assert_eq!(p.due(1002., 300., 15.), Decision::Idle);
    assert!(p.advance(finish(Tier::Full, 999.)).is_none());
    p = p
        .advance(Update::RateLimited { until: 1400. })
        .unwrap()
        .advance(Update::RateLimited { until: 1200. })
        .unwrap();
    assert_eq!(p.due(1350., 300., 15.), Decision::Deferred(1400.));
    assert!(p.advance(finish(Tier::Priority, 1350.)).is_none());
    assert_eq!(p.due(1400., 300., 15.), Decision::Run(Tier::Full));
    assert!(Progress::read(&json!({"schema_version":2})).is_none());
}
