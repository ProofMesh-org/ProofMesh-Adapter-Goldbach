//! Pure projection of a Goldbach gap, matching proofmesh.import_gap.public_gap.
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

// goldbach_runtime.proposition wraps the text in a fixed theorem starting on
// line 1. There is no import header, so even listed imports are illegal here.
fn check_proposition_guard(value: &str) -> Result<(), GapError> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn gap(statement: &str) -> Value {
        json!({"id": "L-demo-1", "module": "Conjectures.Demo.GapOne", "statement": statement})
    }

    #[test]
    fn projects_only_public_fields_and_normalizes_before_freezing() {
        let mut input = gap("\x1c ∀ n : Nat, n%\t 2 = n%2\r\n  ∧ x_%3 = α%3 \t");
        input["imports"] = json!(["local.X_2", "Mathlib", "local.X_2", "A"]);
        input["metadata"] = json!({"ignored": true});
        input["shared_prelude"] = json!("ignored");
        assert_eq!(
            serde_json::to_value(public_gap(&input).unwrap()).unwrap(),
            json!({
                "task_id": "L-demo-1",
                "module_name": "Conjectures.Demo.GapOne",
                "frozen_statement": "∀ n : Nat, n % 2 = n % 2\n  ∧ x_ % 3 = α%3",
                "imports": ["A", "Mathlib", "local.X_2"]
            })
        );
        assert!(public_gap(&gap("True")).unwrap().imports.is_empty());
    }

    #[test]
    fn requires_a_gap_with_string_fields() {
        for input in [Value::Null, json!([]), json!({"gap": gap("True")})] {
            assert!(public_gap(&input).is_err());
        }
        for field in ["id", "module", "statement"] {
            let mut input = gap("True");
            input.as_object_mut().unwrap().remove(field);
            assert!(public_gap(&input).is_err());
            for invalid in [Value::Null, json!(42), json!(true), json!(["A"])] {
                input[field] = invalid;
                assert!(public_gap(&input).is_err());
            }
        }
    }

    #[test]
    fn accepts_gap_slugs_or_ascii_node_ids_without_trimming() {
        let mut input = gap("True");
        for id in [
            json!("A_2"),
            json!("A".repeat(80)),
            json!(format!("L-0-{}", "a".repeat(201))),
        ] {
            input["id"] = id;
            assert_eq!(public_gap(&input).unwrap().task_id, input["id"]);
        }
        for id in [
            "L-",
            "L-X",
            "L-a--b",
            "L-a-",
            "L-a_b",
            "1a",
            "_A",
            "é",
            " A",
            &"a".repeat(81),
        ] {
            input["id"] = json!(id);
            assert_eq!(
                public_gap(&input).unwrap_err().to_string(),
                "expected a unique ASCII node identifier"
            );
        }
    }

    #[test]
    fn module_and_import_grammars_are_distinct() {
        let mut input = gap("True");
        for name in [
            "A.B.C",
            "Conjectures.a.B",
            "Conjectures.A.b",
            "Conjectures.A.B_C",
            "Conjectures.A",
            "Conjectures.A.B.C",
            "Conjectures.A.B\n",
            "Conjectures.A.É",
        ] {
            input["module"] = json!(name);
            assert_eq!(
                public_gap(&input).unwrap_err().to_string(),
                "invalid gap module"
            );
        }
        input["module"] = json!("Conjectures.A1.B2");
        input["imports"] = Value::Null;
        assert!(public_gap(&input).unwrap().imports.is_empty());
        input["imports"] = json!(["a_b.X1", "Conjectures.A1.B2", "Z".repeat(257)]);
        assert_eq!(public_gap(&input).unwrap().imports.len(), 3);
        for imports in [
            json!("Mathlib"),
            json!([1]),
            json!(["A", ""]),
            json!([".A"]),
            json!(["A..B"]),
            json!(["a.1"]),
            json!(["a._b"]),
            json!(["A "]),
            json!(["α"]),
        ] {
            input["imports"] = imports;
            assert_eq!(
                public_gap(&input).unwrap_err().to_string(),
                "invalid imports"
            );
        }
    }

    #[test]
    fn measures_normalized_utf8_before_strip_and_crlf_folding() {
        let limit = "é".repeat(8192);
        assert_eq!(public_gap(&gap(&limit)).unwrap().frozen_statement, limit);
        for text in [
            format!(" {limit}"),
            format!("{}\r\nx", "a".repeat(16382)),
            format!("{}%2", "x".repeat(16382)),
        ] {
            assert_eq!(
                public_gap(&gap(&text)).unwrap_err().to_string(),
                "invalid closed proposition (maximum 16384 bytes)"
            );
        }
        let shrinks = format!("n%{}2", "\t".repeat(16384));
        assert_eq!(
            public_gap(&gap(&shrinks)).unwrap().frozen_statement,
            "n % 2"
        );
    }

    #[test]
    fn checks_comments_and_balance_outside_character_literals() {
        for text in [
            "",
            " \t\r\n",
            "True -- x",
            "/- x -/ True",
            "True -/",
            ")(",
            "((True)",
            "α'('",
            "x')'",
        ] {
            assert!(public_gap(&gap(text)).is_err(), "{text:?}");
        }
        for text in ["(('(' = 'a'))", r"'\)' = 'x'", "∀ x' : Nat, (x' = x')"] {
            assert_eq!(public_gap(&gap(text)).unwrap().frozen_statement, text);
        }
    }

    #[test]
    fn guards_text_with_python_token_boundaries_and_exceptions() {
        for text in [
            "a\0b",
            "a\rb",
            "a\x7fb",
            "a\u{200b}b",
            "a\u{202e}b",
            "a\u{2069}b",
            "\u{feff}True",
            "αIO",
            "Lean.foo",
            "my_root_",
            "unsafeX",
            "admit",
            "macros",
            "infixl",
            "elaborator",
            "#eval 1",
            "add_aesop_rules",
            "local add_aesop_rules",
            "scoped add_decl_doc",
            "open X in add_aesop_rules",
            "True\n  add_decl_doc",
            "@[other]",
            "@[local@[simp]simp]",
            "«x»",
            "\"x\"",
            "%[x]",
            "$(x)",
            "`(term| x)",
        ] {
            assert!(public_gap(&gap(text)).is_err(), "{text:?}");
        }
        for text in [
            "IOx xIO xmacro _root_x #ab add_foo",
            "add_le_add",
            "add_comm",
            "True\n  add_le_add",
            "my_add_aesop_rules",
            "important",
            "@[simp] True",
            "@[local simp] True",
        ] {
            assert_eq!(public_gap(&gap(text)).unwrap().frozen_statement, text);
        }
    }

    #[test]
    fn strict_lean_tokens_and_comment_masking_follow_lean4_basic_rules() {
        // Prefixed and commented add_aesop_rules / add_decl_doc are rejected everywhere.
        for bad in [
            "add_aesop_rules",
            "local add_aesop_rules",
            "scoped add_decl_doc",
            "open X in add_aesop_rules",
            "/- -/ add_aesop_rules",
            "/- -/add_decl_doc",
            "-- add_aesop_rules",
            "-- add_decl_doc",
            "/-/- -/\nlocal add_aesop_rules\n-- -/",
        ] {
            assert!(
                !strict_lean_tokens(bad).is_empty(),
                "expected rejection for {bad:?}"
            );
        }

        // Benign Mathlib lemmas starting with add_ remain allowed.
        for good in [
            "theorem t : True := by\n  /- comment -/\n  exact add_le_add",
            "theorem t : True := by\n  add_comm",
            "theorem t : True := by\n  exact my_add_aesop_rules",
        ] {
            assert!(
                strict_lean_tokens(good).is_empty(),
                "unexpected rejection for {good:?}: {:?}",
                strict_lean_tokens(good)
            );
        }

        // Lean 4 Basic.lean:578-585 comment balance + exact UTF-8 byte-length preservation.
        for balanced in [
            "/-/-/",
            "/- /--/ -/",
            "/--/- -/ -/",
            "/-/- -/\nadd_le_add\n-- -/",
            "/-α/- -/ -/",
        ] {
            let masked = mask_lean_comments(balanced).expect("expected balanced comment");
            assert_eq!(
                masked.len(),
                balanced.len(),
                "byte length drift for {balanced:?}"
            );
        }
        let sneaky = mask_lean_comments("/-/- -/\nlocal add_aesop_rules\n-- -/").unwrap();
        assert!(sneaky.contains("local add_aesop_rules"));

        for unbalanced in [
            "/-/",
            "/--/",
            "/-!/",
            "True -/",
            "/- /-/- -/ -/",
            "/-α/- -/",
        ] {
            assert!(
                mask_lean_comments(unbalanced).is_none(),
                "expected unbalanced comment for {unbalanced:?}"
            );
            assert!(
                !strict_lean_tokens(unbalanced).is_empty(),
                "strict_lean_tokens must reject unbalanced comment {unbalanced:?}"
            );
        }
    }

    #[test]
    fn checks_scoped_option_bounds_and_preserves_wrapped_line_numbers() {
        for (option, max) in [
            ("maxRecDepth", 4096),
            ("maxHeartbeats", 400000),
            ("synthInstance.maxSize", 256),
            ("synthInstance.maxHeartbeats", 80000),
        ] {
            for n in [0, 1, max, max + 1] {
                let text = format!("set_option {option}\n000{n} in True");
                assert_eq!(
                    public_gap(&gap(&text)).is_ok(),
                    (1..=max).contains(&n),
                    "{text}"
                );
            }
        }
        for text in [
            "set_option other 1 in True",
            "set_option maxRecDepth 1 inside",
            "set_option maxRecDepth 99999999999999 in True",
        ] {
            assert!(public_gap(&gap(text)).is_err());
        }
        let mut input = gap("set_option maxRecDepth\n0004096 in\nTrue\nimport Mathlib\nsorry");
        input["imports"] = json!(["Mathlib"]);
        assert_eq!(
            public_gap(&input).unwrap_err().to_string(),
            concat!(
                "line 5: the word \"import\" appears after the import header lines; ",
                "line 6: \"sorry\" is not allowed in a proof file (code or comment)"
            )
        );
    }

    #[test]
    fn derives_module_from_upstream_file_when_module_is_absent() {
        let goldbach = json!({
            "id": "L-goldbach-binary-pointwise-positivity",
            "file": "lean/Conjectures/Goldbach/BinaryPointwisePositivity.lean",
            "statement": "True",
            "imports": []
        });
        let parsed = public_gap(&goldbach).unwrap();
        assert_eq!(
            parsed.module_name,
            "Conjectures.Goldbach.BinaryPointwisePositivity"
        );

        let erdos = json!({
            "id": "L-erdos-p10",
            "module": Value::Null,
            "file": "lean/Conjectures/Erdos/P10.lean",
            "statement": "True",
            "imports": ["Mathlib"]
        });
        assert_eq!(
            public_gap(&erdos).unwrap().module_name,
            "Conjectures.Erdos.P10"
        );

        // Explicit invalid module must NOT be masked by a valid `file`.
        let invalid_explicit = json!({
            "id": "L-erdos-p10",
            "module": "Bad.Module",
            "file": "lean/Conjectures/Erdos/P10.lean",
            "statement": "True"
        });
        assert_eq!(
            public_gap(&invalid_explicit).unwrap_err().to_string(),
            "invalid gap module"
        );

        // Path traversal / non-.lean file paths are rejected.
        for bad_file in [
            "../Conjectures/Erdos/P10.lean",
            "lean/Conjectures/Erdos/P10.txt",
            "lean\\Conjectures\\Erdos\\P10.lean",
        ] {
            let bad = json!({
                "id": "L-erdos-p10",
                "file": bad_file,
                "statement": "True"
            });
            assert!(public_gap(&bad).is_err(), "{bad_file}");
        }
    }
}
