use serde_json::Value;
use std::io::Write;
use std::process::{Command, Stdio};

#[test]
fn replay_cli_returns_send_intent_query_then_reconciliation() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"))
        .arg("replay")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(include_bytes!("../examples/replay.json"))
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let outputs = report["outputs"].as_array().unwrap();
    assert_eq!(outputs.len(), 9);
    assert_eq!(outputs[2]["effect"]["kind"], "gateway_send_ready");
    assert_eq!(outputs[4]["effect"]["kind"], "deferred");
    assert_eq!(outputs[4]["effect"]["until_ms"], 800);
    assert_eq!(outputs[6]["effect"]["kind"], "dispatch_recorded");
    assert_eq!(outputs[7]["effect"]["kind"], "query_gateway");
    assert_eq!(outputs[8]["effect"]["kind"], "reconciled");
    assert_eq!(
        outputs[8]["effect"]["receipt_id"],
        "synthetic-official-0001"
    );
    let key = outputs[2]["effect"]["key"].as_str().unwrap();
    let submission = &report["state"]["submissions"][key];
    assert_eq!(submission["status"], "RECONCILED");
    assert_eq!(submission["attempts"], 1);
    assert_eq!(
        submission["official_receipt"]["receipt_id"],
        "synthetic-official-0001"
    );
    assert_eq!(report["state"]["contiguous_position"], 1);
}

#[test]
fn replay_cli_rejects_bad_input_without_partial_stdout() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"))
        .arg("replay")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"writer":{"id":"x","epoch":1},"steps":[{"op":"unknown"}],"extra":true}"#)
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid scenario"));
}
