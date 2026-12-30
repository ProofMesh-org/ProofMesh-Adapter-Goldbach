//! Pure projection of a Goldbach gap, matching proofmesh.import_gap.public_gap.

mod guard;

use guard::check_proposition_guard;
pub use guard::{mask_lean_comments, strict_lean_tokens};

use crate::is_goldbach_gap_id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct GapError(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicGap {
    pub task_id: String,
    pub module_name: String,
    pub frozen_statement: String,
    pub imports: Vec<String>,
}

/// Parse the gap object itself. Only these four fields cross the import boundary.
/// This validates the public text contract without elaborating the statement.
///
/// Upstream `/api/task` responses omit `module` and instead provide
/// `"file": "lean/Conjectures/<Area>/<Target>.lean"`; when `module` is absent
/// or null we derive the module name from `file` before validating it.
pub fn public_gap(gap: &Value) -> Result<PublicGap, GapError> {
    let derived_module = match gap.get("module") {
        Some(Value::String(s)) => Some(s.clone()),
        None | Some(Value::Null) => module_from_file(gap.get("file").and_then(Value::as_str)),
        _ => None,
    };
    let module = derived_module
        .as_deref()
        .filter(|s| valid_module(s))
        .ok_or_else(|| GapError("invalid gap module".into()))?;
    let imports = module_names(gap.get("imports"))?;
    let task_id = gap["id"]
        .as_str()
        .filter(|s| is_goldbach_gap_id(s) || (s.len() <= 80 && identifier(s)))
        .ok_or_else(|| GapError("expected a unique ASCII node identifier".into()))?;

    Ok(PublicGap {
        task_id: task_id.into(),
        module_name: module.into(),
        frozen_statement: proposition(&gap["statement"])?,
        imports,
    })
}

fn module_from_file(raw: Option<&str>) -> Option<String> {
    let file = raw?.trim();
    if file.is_empty() || file.contains('\\') || file.contains("..") {
        return None;
    }
    let rel = file.strip_prefix("lean/").unwrap_or(file);
    let stem = rel.strip_suffix(".lean")?;
    Some(stem.replace('/', "."))
}

pub fn valid_module(name: &str) -> bool {
    let Some((area, target)) = name
        .strip_prefix("Conjectures.")
        .and_then(|s| s.split_once('.'))
    else {
        return false;
    };
    [area, target].iter().all(|part| {
        part.starts_with(|c: char| c.is_ascii_uppercase())
            && part.bytes().all(|b| b.is_ascii_alphanumeric())
    })
}

fn ascii_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn identifier(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_alphabetic()) && s.chars().all(ascii_word)
}

// The Python importer checks syntax only, with no planner length or allowlist limits.
fn module_names(raw: Option<&Value>) -> Result<Vec<String>, GapError> {
    let Some(raw) = raw.filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let invalid = || GapError("invalid imports".into());
    let mut names = Vec::new();
    for entry in raw.as_array().ok_or_else(invalid)? {
        let name = entry
            .as_str()
            .filter(|s| s.split('.').all(identifier))
            .ok_or_else(invalid)?;
        names.push(name);
    }
    names.sort_unstable();
    names.dedup();
    Ok(names.into_iter().map(String::from).collect())
}

// Python str.strip() and regex \s also include the ASCII information separators.
fn space(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\x1c'..='\x1f')
}

fn proposition(raw: &Value) -> Result<String, GapError> {
    const LIMIT: usize = 16 * 1024;
    let invalid = || {
        GapError(format!(
            "invalid closed proposition (maximum {LIMIT} bytes)"
        ))
    };
    // Expand compact modulo and consume only following spaces/tabs. Python
    // measures UTF-8 bytes after this substitution, before strip and CRLF folding.
    let mut text = String::new();
    let mut chars = raw.as_str().ok_or_else(invalid)?.chars().peekable();
    while let Some(c) = chars.next() {
        text.push(c);
        if ascii_word(c) && chars.next_if_eq(&'%').is_some() {
            text.push_str(" % ");
            while chars.next_if(|c| matches!(c, ' ' | '\t')).is_some() {}
        }
        if text.len() > LIMIT {
            return Err(invalid());
        }
    }
    let value = text.trim_matches(space).replace("\r\n", "\n");
    if value.is_empty() {
        return Err(invalid());
    }
    if ["--", "/-", "-/"]
        .iter()
        .any(|marker| value.contains(marker))
    {
        return Err(GapError(
            "comments are forbidden in a closed proposition".into(),
        ));
    }
    if !balanced(&value) {
        return Err(GapError(
            "unbalanced parentheses in closed proposition".into(),
        ));
    }
    check_proposition_guard(&value)?;
    Ok(value)
}

// Python uses Unicode \w for literal lookbehind and add_ commands, unlike
// the explicit ASCII boundaries on guard keywords.
fn word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn balanced(value: &str) -> bool {
    let mut depth = 0;
    let mut chars = value.chars();
    let mut previous = None;
    while let Some(c) = chars.next() {
        match c {
            '(' => depth += 1,
            ')' if depth == 0 => return false,
            ')' => depth -= 1,
            // Skip a complete one-character literal, including an escape.
            // An apostrophe following an identifier belongs to the name.
            '\'' if !previous.is_some_and(|p| word(p) || p == '\'') => {
                let mut literal = chars.clone();
                let payload = match literal.next() {
                    Some('\\') => literal.next(),
                    Some('\'') => None,
                    other => other,
                };
                if payload.is_some_and(|p| p != '\n') && literal.next() == Some('\'') {
                    chars = literal;
                }
            }
            _ => {}
        }
        previous = Some(c);
    }
    depth == 0
}

#[cfg(test)]
mod tests;
