use super::*;
use serde_json::json;

fn gap(statement: &str) -> Value {
    json!({"id": "L-demo-1", "module": "Conjectures.Demo.GapOne", "statement": statement})
}

// Keep test names in the original tests module.
include!("public_fields.rs");
include!("modules.rs");
include!("statements.rs");
