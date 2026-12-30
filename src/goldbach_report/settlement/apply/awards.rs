use super::super::ledger::append_settle_event;
use super::super::next_settle_key;
use crate::cutover_store::StoreError;
use crate::goldbach_report::Roster;
use crate::problem_pass::StagedProblemPass;
use rusqlite::Transaction;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct PostedAwards<'a> {
    pub(super) awards: &'a [(u64, u64)],
    pub(super) seen: BTreeSet<u64>,
    pub(super) awarded_points: f64,
    pub(super) expected: BTreeMap<u64, String>,
}

impl<'a> PostedAwards<'a> {
    pub(super) fn new(
        awards: &'a [(u64, u64)],
        sent_uids: Option<&BTreeSet<u64>>,
        uid_to_member: &BTreeMap<u64, String>,
        roster: &Roster,
        frozen_members: &BTreeSet<String>,
    ) -> Result<Self, StoreError> {
        let mut awarded_points = 0f64;
        let mut seen = BTreeSet::new();
        for (uid, units) in awards {
            if !seen.insert(*uid) {
                return Err(StoreError::Decode("duplicate award uid".into()));
            }
            awarded_points += *units as f64;
        }
        let expected: BTreeMap<u64, String> = match sent_uids {
            Some(uids) if !uids.is_empty() => uids
                .iter()
                .map(|uid| {
                    let member = uid_to_member.get(uid).cloned().ok_or_else(|| {
                        StoreError::Conflict(format!(
                            "frozen report UID {uid} has no stable member mapping"
                        ))
                    })?;
                    Ok((*uid, member))
                })
                .collect::<Result<BTreeMap<_, _>, StoreError>>()?,
            _ => roster
                .iter()
                .filter(|(member, _)| frozen_members.contains(*member))
                .map(|(member, (uid, _))| (*uid, member.clone()))
                .collect(),
        };
        Ok(Self {
            awards,
            seen,
            awarded_points,
            expected,
        })
    }

    pub(super) fn record(
        &self,
        tx: &Transaction<'_>,
        item: &StagedProblemPass,
        resettle_after_reversal: bool,
        subject: &str,
        settle_key: impl Fn(&str) -> String,
        now: f64,
    ) -> Result<(), StoreError> {
        let required_uids: BTreeSet<u64> = if resettle_after_reversal {
            match &item.confirmed_awards {
                Some(stored) if !stored.is_empty() => stored.iter().map(|(uid, _)| *uid).collect(),
                _ => self.expected.keys().copied().collect(),
            }
        } else {
            self.expected.keys().copied().collect()
        };
        for (uid, _) in self.awards {
            if !required_uids.contains(uid) {
                return Err(StoreError::Query(
                    "distribution response names a UID that was not requested".into(),
                ));
            }
        }
        if self.seen.len() != required_uids.len() {
            return Err(StoreError::Query(
                "distribution response omits a requested member UID".into(),
            ));
        }
        for (uid, units) in self.awards {
            let Some(member_id) = self.expected.get(uid) else {
                return Err(StoreError::Query(
                    "distribution response names a UID that was not requested".into(),
                ));
            };
            let points = *units as f64;
            if !points.is_finite() || points < 0. {
                return Err(StoreError::Query("invalid report award".into()));
            }
            let base_key = settle_key(member_id);
            let key = if resettle_after_reversal {
                next_settle_key(tx, &base_key)?
            } else {
                base_key
            };
            append_settle_event(tx, &key, member_id, subject, points, now)?;
        }
        Ok(())
    }
}
