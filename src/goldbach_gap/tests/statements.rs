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
