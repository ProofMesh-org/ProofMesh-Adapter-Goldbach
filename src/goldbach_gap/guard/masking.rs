use super::super::{ascii_word, space};

// Match the scoped resource options in guard.py. Valid options disappear
// from the token scan but their line breaks still count for diagnostics.
pub(super) fn mask_options(value: &str, errors: &mut Vec<String>, first_line: usize) -> String {
    let mut masked = String::new();
    let mut cursor = 0;
    let mut counted = 0;
    let mut line = first_line;
    for (start, keyword) in value.match_indices("set_option") {
        let rest = &value[start + keyword.len()..];
        if !rest.starts_with(space) {
            continue;
        }
        let Some((name, rest)) = rest.trim_start_matches(space).split_once(space) else {
            continue;
        };
        let max = match name {
            "maxHeartbeats" => 400_000,
            "maxRecDepth" => 4_096,
            "synthInstance.maxSize" => 256,
            "synthInstance.maxHeartbeats" => 80_000,
            _ => continue,
        };
        let Some((digits, rest)) = rest.trim_start_matches(space).split_once(space) else {
            continue;
        };
        let Some(after) = rest.trim_start_matches(space).strip_prefix("in") else {
            continue;
        };
        if after.starts_with(ascii_word) || !digits.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if !digits.parse::<u32>().is_ok_and(|n| (1..=max).contains(&n)) {
            line += value[counted..start].matches('\n').count();
            counted = start;
            errors.push(format!(
                "line {line}: set_option {name} {digits} out of allowed range [1, {max}]"
            ));
            continue;
        }
        masked.push_str(&value[cursor..start]);
        cursor = value.len() - after.len();
        masked.extend(value[start..cursor].matches('\n'));
    }
    masked.push_str(&value[cursor..]);
    masked
}

/// Mask Lean 4 line (`--`) and nested block (`/- ... -/`) comments following
/// Lean 4's `Basic.lean:578-585` rule: opening `/-` at depth 0 unconditionally
/// consumes the 3rd character (so `/-/`, `/--/`, and `/-!/` do NOT close the
/// comment, while `/-/-/` IS balanced), whereas nested `/-` and `-/` at depth > 0
/// consume 2 characters. Preserves newlines and exact UTF-8 byte lengths.
/// Returns `None` on unbalanced block comments.
pub fn mask_lean_comments(source: &str) -> Option<String> {
    let mut vis = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    let mut depth = 0usize;
    let mut line_comment = false;
    while let Some(c) = chars.next() {
        if c == '\n' {
            vis.push('\n');
            line_comment = false;
        } else if line_comment {
            for _ in 0..c.len_utf8() {
                vis.push(' ');
            }
        } else if depth == 0 {
            if c == '-' && chars.peek() == Some(&'-') {
                chars.next();
                line_comment = true;
                vis.push_str("  ");
            } else if c == '-' && chars.peek() == Some(&'/') {
                return None;
            } else if c == '/' && chars.peek() == Some(&'-') {
                chars.next();
                vis.push_str("  ");
                depth = 1;
                match chars.next() {
                    Some('\n') => vis.push('\n'),
                    Some(third) => {
                        for _ in 0..third.len_utf8() {
                            vis.push(' ');
                        }
                    }
                    None => return None,
                }
            } else {
                vis.push(c);
            }
        } else if c == '/' && chars.peek() == Some(&'-') {
            chars.next();
            depth += 1;
            vis.push_str("  ");
        } else if c == '-' && chars.peek() == Some(&'/') {
            chars.next();
            depth -= 1;
            vis.push_str("  ");
        } else {
            for _ in 0..c.len_utf8() {
                vis.push(' ');
            }
        }
    }
    (depth == 0).then_some(vis)
}
