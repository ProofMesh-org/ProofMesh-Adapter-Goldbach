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
