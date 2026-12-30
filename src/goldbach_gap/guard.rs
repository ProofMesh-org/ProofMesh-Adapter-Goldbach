use super::{ascii_word, space, GapError};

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

// Match the scoped resource options in guard.py. Valid options disappear
// from the token scan but their line breaks still count for diagnostics.
fn mask_options(value: &str, errors: &mut Vec<String>, first_line: usize) -> String {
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

fn take_prefix(text: &str, matches: fn(char) -> bool) -> &str {
    let end = text.find(|c| !matches(c)).unwrap_or(text.len());
    &text[..end]
}

// guard.py's forbidden pattern mixes substring, prefix, suffix and whole-word
// rules. Its word boundaries here are ASCII even for Unicode Lean source.
fn forbidden_token(line: &str) -> Option<&str> {
    const SUBSTRINGS: &[&str] = &[
        "\"",
        "«",
        "»",
        "simproc",
        "builtin_",
        "native",
        "bv_decide",
        "ofReduce",
        "reduceNat",
        "reduceBool",
        "RealWorld",
        "BaseIO",
        "include_str",
        "notation",
        "polyrith",
        "initialize",
        "run_cmd",
        "run_tac",
        "run_elab",
        "run_meta",
        "by_elab",
        "unsafe",
        "sorry",
        "$(",
        "%[",
        "@[",
        "register_",
        "declare_",
        "lcProof",
        "lcUnreachable",
        "set_option",
        "binder_predicate",
        "unif_hint",
        "unseal",
        "compile_inductive",
        "irreducible_def",
    ];

    for (i, c) in line.char_indices() {
        let rest = &line[i..];
        if let Some(token) = SUBSTRINGS.iter().find(|s| rest.starts_with(**s)) {
            return Some(token);
        }
        if let Some(tail) = rest.strip_prefix("_root_") {
            if !tail.starts_with(ascii_word) {
                return Some("_root_");
            }
        }
        if ascii_word(c) && !line[..i].ends_with(ascii_word) {
            let name = take_prefix(rest, ascii_word);
            if matches!(
                name,
                "Lean"
                    | "System"
                    | "IO"
                    | "Elab"
                    | "Meta"
                    | "Lake"
                    | "FS"
                    | "Process"
                    | "EIO"
                    | "syntax"
                    | "attribute"
                    | "axiom"
                    | "opaque"
                    | "partial"
                    | "admit"
                    | "implemented_by"
                    | "extern"
                    | "prefix"
                    | "postfix"
                    | "variable"
                    | "add_aesop_rules"
                    | "add_decl_doc"
            ) {
                return Some(name);
            }
            for prefix in ["elab", "macro", "infix"] {
                if name.starts_with(prefix) {
                    return Some(prefix);
                }
            }
        }
        if let Some(cmd) = rest.strip_prefix('#') {
            let name = take_prefix(cmd, |c| c.is_ascii_lowercase() || c == '_');
            if name.len() >= 3 {
                return Some(&rest[..1 + name.len()]);
            }
        }
        if let Some(quote) = rest.strip_prefix("`(") {
            let name = take_prefix(quote, |c| c.is_ascii_lowercase());
            if !name.is_empty() && quote[name.len()..].starts_with('|') {
                return Some(&rest[..2 + name.len() + 1]);
            }
        }
    }
    None
}
