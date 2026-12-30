use crate::goldbach_report::Roster;
use serde_json::Value;
use std::collections::BTreeMap;

/// Equal shares for a capture-time roster or an explicitly approved snapshot.
pub(crate) fn equal_shares(roster: &Roster) -> BTreeMap<String, f64> {
    roster
        .keys()
        .map(|member| (member.clone(), 1.0 / roster.len() as f64))
        .collect()
}

/// Normalize positive finite balances into cluster shares summing to 1.0.
/// Negative or non-finite balances are excluded so they never inflate positive shares.
pub fn ratio_vector(balances: &BTreeMap<String, f64>) -> BTreeMap<String, f64> {
    let positive: Vec<(&String, f64)> = balances
        .iter()
        .filter(|(_, points)| points.is_finite() && **points > 0.)
        .map(|(member, points)| (member, *points))
        .collect();
    let total: f64 = positive.iter().map(|(_, points)| *points).sum();
    if !total.is_finite() || total <= 0. {
        return BTreeMap::new();
    }
    positive
        .into_iter()
        .map(|(member, points)| (member.clone(), points / total))
        .collect()
}

/// Resolve the member id of every UID in a frozen request body against the
/// roster captured at freeze time. Returns `None` unless every member maps.
pub fn uid_members_for_body(body: &str, roster: &Roster) -> Option<Vec<(u64, String)>> {
    let value: Value = serde_json::from_str(body).ok()?;
    let members = value.get("members")?.as_array()?;
    if members.is_empty() {
        return None;
    }
    let uid_to_member: BTreeMap<u64, &str> = roster
        .iter()
        .map(|(member, (uid, _))| (*uid, member.as_str()))
        .collect();
    let mut mapping = Vec::with_capacity(members.len());
    for member in members {
        let uid = member.get("uid")?.as_u64()?;
        let member_id = uid_to_member.get(&uid)?;
        mapping.push((uid, (*member_id).to_string()));
    }
    Some(mapping)
}
