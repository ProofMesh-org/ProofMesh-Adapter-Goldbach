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
