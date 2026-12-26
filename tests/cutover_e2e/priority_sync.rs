use super::*;

struct Catalogue(usize);

impl GatewayBridge for Catalogue {
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async move {
            let revision = "0123456789abcdef0123456789abcdef01234567";
            let rows = (0..self.0)
                .map(
                    |i| json!({"id": format!("L-{problem}-{i:04}"), "status": "open", "points": 5}),
                )
                .collect::<Vec<_>>();
            Ok((
                json!({"desk": problem, "catalogue_revision": revision, "gaps": rows}),
                json!({"catalogue_revision": revision, "gaps": []}),
                rows,
            ))
        })
    }

    fn submit<'a>(&'a self, _: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        unreachable!()
    }

    fn query_status<'a>(&'a self, _: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome> {
        unreachable!()
    }
}

fn detail_router(calls: Arc<Mutex<Vec<String>>>, status: fn(usize) -> StatusCode) -> Router {
    let handler = move |Query(params): Query<HashMap<String, String>>| {
        let calls = calls.clone();
        async move {
            let id = &params["lemma"];
            let mut calls = calls.lock().unwrap();
            calls.push(id.clone());
            (
                status(calls.len()),
                [(header::RETRY_AFTER, "30")],
                Json(json!({"id": id, "status": "open", "module": "Fixture", "statement": "True"})),
            )
        }
    };
    Router::new()
        .route("/api/task", get(handler.clone()))
        .route("/problems/erdos/api/task", get(handler))
}

#[tokio::test]
async fn full_refresh_and_restart_preserve_coverage_of_the_entire_catalogue() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(detail_router(calls.clone(), |_| StatusCode::OK)).await;
    let (host, _h) = spawn_router(mock_host_router(Default::default())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("sync.db"), &host, &site);
    config.priority_sync_interval_secs = 60.;
    config.full_sync_interval_secs = 300.;
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    let catalogue = Catalogue(2399);
    {
        let mut db = rusqlite::Connection::open(&config.db_path).unwrap();
        let tx = db.transaction().unwrap();
        for i in 0..catalogue.0 {
            let id = format!("L-goldbach-{i:04}");
            tx.execute(
                "INSERT INTO imported_work(gap_id, project_id, work_id, imported_at)
                 VALUES(?1, 'goldbach', ?1, 900.0)",
                [&id],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    let (mut full, mut priority) = (0, 0);
    for tick in 0..150 {
        if tick == 10 {
            drop(rt);
            rt = AdapterRuntime::open(config.clone()).unwrap();
        }
        let now = 1000. + 30. * f64::from(tick);
        let result = rt.sync_tick(&catalogue, now).await.unwrap();
        match result["tier"].as_str() {
            Some("full") => {
                full += 1;
                assert_eq!(result["imported"], 0);
            }
            Some("priority") => {
                priority += 1;
                assert_eq!(result["checked"], 32);
            }
            _ => assert_eq!(result["state"], "idle"),
        }
        if tick == 19 {
            let calls = calls.lock().unwrap();
            assert_eq!((full, priority, calls.len()), (2, 10, 320));
            assert_eq!(calls.iter().collect::<BTreeSet<_>>().len(), 320);
        }
    }
    let calls = calls.lock().unwrap();
    assert_eq!((full, priority, calls.len()), (15, 75, 2400));
    assert_eq!(calls[..2399].iter().collect::<BTreeSet<_>>().len(), 2399);
    assert_eq!(calls[2399], calls[0]);
}

#[tokio::test]
async fn desks_resume_after_partial_rate_limit_and_rotate_past_fetch_errors() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let router = detail_router(calls.clone(), |n| match n {
        2 => StatusCode::TOO_MANY_REQUESTS,
        34 => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::OK,
    });
    let (site, _s) = spawn_router(router).await;
    let (host, _h) = spawn_router(mock_host_router(Default::default())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("sync.db"), &host, &site);
    config.import_max = 0;
    config.desks.push("erdos".into());
    config.goldbach_account = Some("fixture".into());
    let catalogue = Catalogue(36);
    let mut rt = AdapterRuntime::open(config.clone()).unwrap();
    rt.sync_tick(&catalogue, 1000.).await.unwrap();
    let deferred = rt.sync_tick(&catalogue, 1020.).await.unwrap();
    assert_eq!(deferred["retry_after"], 1050.);
    drop(rt);
    let mut rt = AdapterRuntime::open(config).unwrap();
    let wait = rt.sync_tick(&catalogue, 1049.).await.unwrap();
    assert_eq!(wait["state"], "deferred");
    let partial = rt.sync_tick(&catalogue, 1050.).await.unwrap();
    assert_eq!(partial["checked"], 31);
    assert_eq!(partial["fetch_errors"], 1);
    rt.sync_tick(&catalogue, 1300.).await.unwrap();
    rt.sync_tick(&catalogue, 1320.).await.unwrap();
    rt.sync_tick(&catalogue, 1340.).await.unwrap();
    rt.sync_tick(&catalogue, 1360.).await.unwrap();

    let calls = calls.lock().unwrap();
    assert_eq!(
        &calls[..4],
        [
            "L-goldbach-0000",
            "L-erdos-0000",
            "L-erdos-0000",
            "L-goldbach-0001"
        ]
    );
    assert_eq!(
        &calls[33..36],
        ["L-goldbach-0016", "L-erdos-0016", "L-goldbach-0017"]
    );
    assert_eq!(calls[..73].iter().collect::<BTreeSet<_>>().len(), 72);
    assert_eq!(calls[33 + 72], "L-goldbach-0016");
}

#[tokio::test]
async fn resume_at_next_listed_id_when_previous_cursor_task_retires() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (site, _s) = spawn_router(detail_router(calls.clone(), |_| StatusCode::OK)).await;
    let (host, _h) = spawn_router(mock_host_router(Default::default())).await;
    let tmp = tempfile::tempdir().unwrap();
    let mut config = test_config(tmp.path().join("sync.db"), &host, &site);
    config.import_max = 0;
    let mut rt = AdapterRuntime::open(config).unwrap();
    let catalogue = Catalogue(35);
    rt.sync_tick(&catalogue, 1000.).await.unwrap();
    rt.sync_tick(&catalogue, 1020.).await.unwrap();
    let mut cache = rt.store.load_catalogue_cache().unwrap();
    let mut retired = cache.remove("L-goldbach-0031").unwrap();
    retired.listed = false;
    rt.store
        .upsert_catalogue_items(std::slice::from_ref(&retired))
        .unwrap();
    rt.sync_tick(&catalogue, 1040.).await.unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(calls[32], "L-goldbach-0032");
    assert_eq!(calls[35], "L-goldbach-0000");
    assert!(!calls[32..].contains(&retired.task_id));
}
