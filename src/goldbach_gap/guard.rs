mod masking;
mod tokens;

use super::{ascii_word, GapError};
pub use masking::mask_lean_comments;
use masking::mask_options;
use tokens::forbidden_token;

// goldbach_runtime.proposition wraps the text in a fixed theorem starting on
// line 1. There is no import header, so even listed imports are illegal here.
pub(super) fn check_proposition_guard(value: &str) -> Result<(), GapError> {
    let mut errors = Vec::new();
    if value.contains('\0') {
        errors.push("proof file holds a NUL byte".into());
    }
    // The guard independently discards CRLF pairs, including ones left by
    // the proposition's first normalization pass.
    if value
        .lines()
        .any(|line| line.contains(|c| matches!(c, '\0'..='\x08' | '\x0b'..='\x1f' | '\x7f')))
    {
        errors.push("proof file holds control characters".into());
    }
    if value.contains(|c| {
        matches!(
            c,
            '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2069}' | '\u{feff}'
        )
    }) {
        errors.push("proof file holds invisible or direction-changing characters".into());
    }
    for (i, line) in value.split('\n').enumerate() {
        if line.split(|c| !ascii_word(c)).any(|s| s == "import") {
            errors.push(format!(
                "line {}: the word \"import\" appears after the import header lines",
                i + 2
            ));
        }
    }
    let masked = mask_options(value, &mut errors, 2)
        .replace("@[local simp]", " ")
        .replace("@[simp]", " ");
    for (i, line) in masked.split('\n').enumerate() {
        if let Some(token) = forbidden_token(line) {
            errors.push(format!(
                "line {}: \"{token}\" is not allowed in a proof file (code or comment)",
                i + 2
            ));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(GapError(errors.join("; ")))
    }
}

/// Strict single-file token rules, including comments. Unlike gap statements,
/// compiler inputs have not had compact modulo notation normalized.
pub fn strict_lean_tokens(source: &str) -> Vec<String> {
    let mut errors = Vec::new();
    let comment_masked = match mask_lean_comments(source) {
        Some(masked) => masked,
        None => {
            errors.push("unbalanced Lean block comment".into());
            source.to_string()
        }
    };
    let raw_masked = mask_options(source, &mut errors, 1).replace("@[local simp]", " ");
    let mut code_option_errors = Vec::new();
    let code_masked =
        mask_options(&comment_masked, &mut code_option_errors, 1).replace("@[local simp]", " ");
    for err in code_option_errors {
        if !errors.contains(&err) {
            errors.push(err);
        }
    }
    fn find_violation(line: &str) -> Option<&str> {
        let compact = line
            .as_bytes()
            .windows(2)
            .position(|w| ascii_word(w[0] as char) && w[1] == b'%');
        let token = forbidden_token(line);
        match (compact, token) {
            (Some(i), Some(t)) if line.find(t).is_some_and(|pos| pos <= i) => Some(t),
            (Some(i), _) => Some(&line[i..i + 2]),
            (_, Some(t)) => Some(t),
            _ => None,
        }
    }
    for (idx, (raw_line, code_line)) in raw_masked.lines().zip(code_masked.lines()).enumerate() {
        let Some(token) = find_violation(code_line).or_else(|| find_violation(raw_line)) else {
            continue;
        };
        let hint = if token.ends_with('%') {
            " (use Nat.mod a b instead of a%b)"
        } else {
            ""
        };
        errors.push(format!(
            "line {}: \"{token}\" is not allowed in a proof file (code or comment){hint}",
            idx + 1
        ));
    }
    errors
}
