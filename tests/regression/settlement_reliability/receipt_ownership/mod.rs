use super::*;
use pm_goldbach_adapter::cutover_store::CachedGap;
use rusqlite::Connection;

fn add_work(rt: &AdapterRuntime, host: &Mutex<MockHostState>, desk: &str, work: &str) {
    host.lock().unwrap().deliveries.push(accepted_delivery(
        "goldbach",
        work,
        &format!("del-{work}"),
        1,
        EVEN_CONTENT,
    ));
    rt.store
        .upsert_catalogue_items(&[CachedGap {
            task_id: work.into(),
            problem: desk.into(),
            listed: true,
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            points: Some(5),
            readiness: Some("ready".into()),
            gap: None,
            metadata: json!({"status":"open"}),
            updated_at: 1.,
        }])
        .unwrap();
}

fn shared_receipt() -> MockGatewayBridge {
    MockGatewayBridge::new(
        SubmitOutcome::Accepted {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(1),
            version: Some(1),
            total_points: Some(5.),
        },
        QueryStatusOutcome::Found {
            receipt_id: "local".into(),
            source_sha256: content_digest(EVEN_CONTENT),
            run_id: Some(2),
            version: Some(1),
            total_points: Some(5.),
        },
    )
}

fn remove_checkpoint_desk(conn: &Connection) {
    let data: Vec<u8> = conn
        .query_row("SELECT data FROM checkpoint", [], |r| r.get(0))
        .unwrap();
    let mut checkpoint: Value = serde_json::from_slice(&data).unwrap();
    let sub = checkpoint["submissions"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    sub["official_receipt"]
        .as_object_mut()
        .unwrap()
        .remove("desk");
    conn.execute(
        "UPDATE checkpoint SET data=?1",
        [serde_json::to_vec(&checkpoint).unwrap()],
    )
    .unwrap();
}

include!("legacy_receipts.rs");
include!("checkpoint_recovery.rs");
include!("ownership_conflicts.rs");
