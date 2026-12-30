use super::{
    BatchIdentity, DistributionMember, DistributionPayload, Roster, REPORT_CONTRACT_VERSION,
    UNIT_SCALE,
};
use std::collections::BTreeMap;

/// Build the distributions payload from a frozen share vector.
///
/// Invalid or non-positive totals yield an empty member list; zero shares are
/// dropped; positive shares round to whole units with a floor of 1, then the
/// largest weights are trimmed in bulk so `sum(weight) <= total` (conservation).
pub fn build_distribution_payload(
    identity: &BatchIdentity,
    total_points: f64,
    shares: &BTreeMap<String, f64>,
    roster: &Roster,
) -> DistributionPayload {
    let mut members: Vec<DistributionMember> = Vec::new();
    let mut total: u64 = 0;
    if total_points.is_finite() && total_points > 0. {
        let scaled = (total_points * UNIT_SCALE).round();
        if scaled.is_finite() && scaled >= 0. && scaled <= i64::MAX as f64 {
            let total_units = scaled as u64;
            let mut candidates: Vec<DistributionMember> = Vec::new();
            let mut shares_valid = true;
            for (member_id, share) in shares {
                if !share.is_finite() || *share < 0. || *share > 1.0 {
                    shares_valid = false;
                    break;
                }
                if *share == 0. {
                    continue;
                }
                let Some((uid, login)) = roster.get(member_id) else {
                    continue;
                };
                let exact = *share * total_units as f64;
                if !exact.is_finite() || exact < 0. {
                    shares_valid = false;
                    break;
                }
                let units = (exact.round() as u64).max(1);
                candidates.push(DistributionMember {
                    uid: *uid,
                    login: login.clone(),
                    weight: units,
                });
            }
            let mut kept = shares_valid;
            if kept {
                let weight_sum: u128 = candidates.iter().map(|m| m.weight as u128).sum();
                let total_u = total_units as u128;
                if weight_sum > total_u {
                    let mut excess = weight_sum - total_u;
                    let mut order: Vec<usize> = (0..candidates.len()).collect();
                    order.sort_by(|a, b| candidates[*b].weight.cmp(&candidates[*a].weight));
                    for idx in order {
                        if excess == 0 {
                            break;
                        }
                        let take = ((candidates[idx].weight - 1) as u128).min(excess);
                        candidates[idx].weight -= take as u64;
                        excess -= take;
                    }
                    if excess > 0 {
                        kept = false;
                    }
                }
            }
            if kept {
                candidates.sort_by_key(|member| member.uid);
                if !candidates.is_empty() {
                    total = total_units;
                    members = candidates;
                }
            }
        }
    }
    DistributionPayload {
        contract_version: REPORT_CONTRACT_VERSION,
        desk: identity.desk.clone(),
        gap: identity.gap.clone(),
        submission_id: identity.submission_id.clone(),
        run_id: identity.run_id,
        version: identity.version,
        total,
        members,
    }
}
