use super::ReadError;
use crate::is_goldbach_gap_id;
use serde_json::Value;
use std::collections::BTreeMap;
use std::future::Future;

// --- Two-pass active_tasks scan ported from pm-service::goldbach::catalogue ---
pub(super) const PAGE: usize = 100;

/// The transport supplies a desk-specific page reader. A failed or cancelled
/// read discards the entire scan. Offset zero is the only safe restart point.
pub async fn active_tasks<F, Fut>(
    mut fetch: F,
    max_tasks: usize,
) -> Result<BTreeMap<String, Value>, ReadError>
where
    F: FnMut(usize, usize) -> Fut,
    Fut: Future<Output = Result<Value, ReadError>>,
{
    let (first, multi) = scan(&mut fetch, max_tasks).await?;
    if !multi {
        return Ok(first);
    }
    let (confirmed, _) = scan(&mut fetch, max_tasks).await?;
    if !first.keys().eq(confirmed.keys()) {
        return Err(ReadError::Changed);
    }
    Ok(confirmed)
}

async fn scan<F, Fut>(
    fetch: &mut F,
    max_tasks: usize,
) -> Result<(BTreeMap<String, Value>, bool), ReadError>
where
    F: FnMut(usize, usize) -> Fut,
    Fut: Future<Output = Result<Value, ReadError>>,
{
    let mut expected = None;
    let mut tasks = BTreeMap::new();
    loop {
        let offset = tasks.len();
        let mut page = fetch(offset, PAGE).await?;
        let total = match page.get("available") {
            None | Some(Value::Null) => None,
            Some(n) => Some(
                n.as_u64()
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(ReadError::InvalidPage)?,
            ),
        };
        if expected.is_some() && expected != total {
            return Err(ReadError::Changed);
        }
        expected = total;
        let rows = page
            .get_mut("tasks")
            .and_then(Value::as_array_mut)
            .ok_or(ReadError::InvalidPage)?;
        let len = rows.len();
        if len > PAGE
            || offset.saturating_add(len) > max_tasks
            || total.is_some_and(|n| n > max_tasks)
        {
            return Err(ReadError::Limit);
        }
        for row in rows.drain(..) {
            let id = row["id"]
                .as_str()
                .filter(|s| s.len() <= 200 && is_goldbach_gap_id(s))
                .ok_or(ReadError::InvalidPage)?
                .to_owned();
            if tasks.insert(id, row).is_some() {
                return Err(ReadError::Duplicate);
            }
        }
        if let Some(n) = total {
            if tasks.len() > n || (len == 0 && tasks.len() != n) {
                return Err(ReadError::InvalidPage);
            }
            if tasks.len() == n {
                return Ok((tasks, offset > 0));
            }
        } else if len < PAGE {
            return Ok((tasks, offset > 0));
        }
    }
}
