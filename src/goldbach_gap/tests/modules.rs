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
