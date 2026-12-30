use super::*;
use pm_goldbach_adapter::AdapterError;
use rusqlite::{auto_extension, ffi, Connection};
use std::cell::Cell;
use std::time::{Duration, Instant};

// SQLite auto-extensions are process-wide. Count only the current-thread runtime
// running this test so concurrent cutover fixtures cannot affect its assertions.
thread_local! {
    static OPENS: Cell<usize> = const { Cell::new(0) };
}

unsafe extern "C" fn count_open(
    _: *mut ffi::sqlite3,
    _: *mut *mut std::ffi::c_char,
    _: *const ffi::sqlite3_api_routines,
) -> std::ffi::c_int {
    let _ = OPENS.try_with(|n| n.set(n.get().saturating_add(1)));
    ffi::SQLITE_OK
}

struct OpenCounter;

impl Drop for OpenCounter {
    fn drop(&mut self) {
        auto_extension::cancel_auto_extension(count_open);
    }
}

#[derive(Default)]
struct WorkList {
    total: usize,
    pages: usize,
    status: &'static str,
}

async fn page(
    State(state): State<Arc<Mutex<WorkList>>>,
    Query(params): Query<HashMap<String, String>>,
) -> Json<Value> {
    let mut list = state.lock().unwrap();
    list.pages += 1;
    let start = params.get("after").map_or(0, |s| {
        s.strip_prefix("L-page-").unwrap().parse::<usize>().unwrap() + 1
    });
    let end = (start + 50).min(list.total);
    let items: Vec<_> = (start..end)
        .map(|i| json!({"work_id": format!("L-page-{i:05}"), "status": list.status}))
        .collect();
    let next = (end < list.total).then(|| format!("L-page-{:05}", end - 1));
    Json(json!({"items":items, "next_after":next}))
}

#[tokio::test(flavor = "current_thread")]
async fn congestion_opens_are_bounded_by_pages_and_open_work_skips_receipts() {
    let state = Arc::new(Mutex::new(WorkList::default()));
    let app = Router::new()
        .route("/api/v4/projects/{project}/work", get(page))
        .with_state(state.clone());
    let (host, _stop) = spawn_router(app).await;
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path().join("state.db"), &host, "http://127.0.0.1:1");
    let rt = AdapterRuntime::open(cfg).unwrap();
    // SAFETY: the callback only increments a thread-local counter and never calls SQLite.
    unsafe { auto_extension::register_auto_extension(count_open).unwrap() };
    let _counter = OpenCounter;
    for status in ["OPEN", "ACCEPTED"] {
        let mut baseline = 0;
        for total in [0usize, 50, 500, 929] {
            *state.lock().unwrap() = WorkList {
                total,
                pages: 0,
                status,
            };
            OPENS.set(0);
            let start = Instant::now();
            let snapshot = rt.congestion_tick(100.).await.unwrap();
            let elapsed = start.elapsed();
            let opens = OPENS.get();
            let pages = state.lock().unwrap().pages;
            eprintln!("{status} total={total} pages={pages} opens={opens} elapsed={elapsed:?}");
            if total == 0 {
                assert!(opens > 0);
                baseline = opens;
            }
            assert_eq!(pages, total.div_ceil(50).max(1));
            assert!(snapshot.records.is_empty());
            if status == "OPEN" {
                assert!(snapshot.first_seen.is_empty());
                assert!(opens <= baseline + 1);
            } else {
                assert_eq!(snapshot.first_seen.len(), total);
                assert!(opens <= baseline + pages);
            }
        }
    }
}

#[tokio::test]
async fn congestion_releases_read_transaction_and_rechecks_revision_on_open_page() {
    async fn change_checkpoint(
        State(path): State<std::path::PathBuf>,
        Query(params): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        if params.contains_key("after") {
            // A read transaction retained over list_work would block this commit.
            let db = Connection::open(path).unwrap();
            db.busy_timeout(Duration::ZERO).unwrap();
            db.execute("UPDATE checkpoint SET revision=revision+1 WHERE id=1", [])
                .unwrap();
            Json(json!({"items":[{"work_id":"L-other","status":"OPEN"}]}))
        } else {
            Json(json!({"items":[{"work_id":"L-gap","status":"ACCEPTED"}],"next_after":"L-gap"}))
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("state.db");
    let app = Router::new()
        .route("/api/v4/projects/{project}/work", get(change_checkpoint))
        .with_state(path.clone());
    let (host, _stop) = spawn_router(app).await;
    let rt = AdapterRuntime::open(test_config(path, &host, "http://127.0.0.1:1")).unwrap();
    let before = rt.store.load_congestion_snapshot().unwrap();
    assert!(matches!(
        rt.congestion_tick(100.).await,
        Err(RuntimeError::Adapter(AdapterError::Fenced))
    ));
    assert_eq!(rt.store.load_congestion_snapshot().unwrap(), before);
}

#[tokio::test]
async fn congestion_preserves_matches_timers_and_actions_across_fresh_checkpoints() {
    let state = Arc::new(Mutex::new(MockHostState {
        deliveries: vec![
            accepted_delivery("goldbach", "L-active", "d-active", 1, EVEN_CONTENT),
            accepted_delivery("goldbach", "L-retry", "d-retry", 1, EVEN_CONTENT),
        ],
        works: vec![
            json!({"work_id":"L-active","status":"ACCEPTED"}),
            json!({"work_id":"L-tracked","status":"MERGED"}),
            json!({"work_id":"L-delivery","status":"PREFLIGHT_PASSED","delivery_id":"d-saved"}),
            json!({"work_id":"L-archived","status":"GOLDBACH_PROVED"}),
            json!({"work_id":"L-retry-alias","status":"ACCEPTED","delivery_id":"d-retry"}),
            json!({"work_id":"L-failed","status":"ACCEPTED","leaves_total":2,"leaves_verified":1}),
            json!({"work_id":"L-await","status":"SUBMITTED","verification_status":"verified"}),
            json!({"work_id":"L-open","status":"OPEN","leaves_verified":1}),
            json!({"work_id":"L-disabled","status":"ARCHIVED","leaves_verified":1}),
            json!({"work_id":"other","status":"ACCEPTED"}),
        ],
        ..Default::default()
    }));
    let (host, _stop) = spawn_router(mock_host_router(state)).await;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("state.db");
    let mut rt =
        AdapterRuntime::open(test_config(path.clone(), &host, "http://127.0.0.1:1")).unwrap();
    rt.ingest_deliveries_tick(1).await.unwrap();
    let mut fresh = Adapter::load(&path).unwrap();
    assert_eq!(fresh.submissions.len(), 2);
    for sub in fresh.submissions.values_mut() {
        sub.attempts = 1;
        sub.status = if sub.delivery_id == "d-active" {
            SubmissionStatus::Reconciled
        } else {
            SubmissionStatus::RetryScheduled
        };
    }
    fresh.persist(&rt.writer, &path).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "INSERT INTO reconciled_receipts VALUES
          ('D1','r1','s1','goldbach:L-tracked','unrelated',1,'digest'),
          ('D1','r2','s2','other','d-saved',1,'digest'),
          ('D1','r3','s3','goldbach:L-open','d-open',1,'digest');
         INSERT INTO submissions_archive VALUES
          ('s4','other','L-archived',1,'RECONCILED',NULL,'digest',X'00',1,'D1'),
          ('s5','goldbach:L-failed','d-failed',1,'FAILED_TERMINAL',NULL,'digest',X'00',1,'D1');",
    )
    .unwrap();
    let first = rt.congestion_tick(100.).await.unwrap();
    assert_eq!(first.first_seen.len(), 4);
    assert!(first.records.is_empty());
    let next = rt.congestion_tick(165.).await.unwrap();
    assert_eq!(next.first_seen, first.first_seen);
    let records: Vec<_> = next
        .records
        .iter()
        .map(|record| {
            assert_eq!(record.stalled_seconds, 65.);
            (
                record.task_id.as_str(),
                record.recommended_action.as_str(),
                record.verified_ratio,
            )
        })
        .collect();
    assert_eq!(
        records,
        [
            ("L-await", "planner-audit", 1.),
            ("L-failed", "adapter-dispatch", 0.5),
            ("L-open", "planner-audit", 1.),
            ("L-retry-alias", "adapter-reconcile", 1.),
        ]
    );

    // The runtime instance still has the original checkpoint. No lookup may
    // reuse its stale in-memory status or cache the previous scan's misses.
    for sub in fresh.submissions.values_mut() {
        sub.status = SubmissionStatus::Reconciled;
    }
    fresh.persist(&rt.writer, &path).unwrap();
    let resolved = rt.congestion_tick(180.).await.unwrap();
    assert!(!resolved.first_seen.contains_key("L-retry-alias"));
    assert_eq!(resolved.first_seen.get("L-open"), Some(&100.));
    assert_eq!(resolved.records.len(), 3);
}
