struct MockGatewayBridge {
    submit_mode: Mutex<SubmitOutcome>,
    query_mode: Mutex<QueryStatusOutcome>,
    catalogue_calls: AtomicUsize,
    submit_calls: AtomicUsize,
    query_calls: AtomicUsize,
}

impl MockGatewayBridge {
    fn new(submit_mode: SubmitOutcome, query_mode: QueryStatusOutcome) -> Self {
        Self {
            submit_mode: Mutex::new(submit_mode),
            query_mode: Mutex::new(query_mode),
            catalogue_calls: AtomicUsize::new(0),
            submit_calls: AtomicUsize::new(0),
            query_calls: AtomicUsize::new(0),
        }
    }
}

impl GatewayBridge for MockGatewayBridge {
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async move {
            self.catalogue_calls.fetch_add(1, Ordering::SeqCst);
            let rev = "0123456789abcdef0123456789abcdef01234567";
            let row = json!({
                "id": if problem=="erdos" {"L-erdos-test"} else {"L-even-prime"},
                "status": "open",
                "points": 5,
                "readiness": "ready"
            });
            let manifest = json!({
                "desk": problem,
                "catalogue_revision": rev,
                "gaps": [row.clone()]
            });
            let registry = json!({
                "catalogue_revision": rev,
                "gaps": []
            });
            Ok((manifest, registry, vec![row]))
        })
    }

    fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        Box::pin(async {
            self.submit_calls.fetch_add(1, Ordering::SeqCst);
            self.submit_mode.lock().unwrap().clone()
        })
    }

    fn query_status<'a>(
        &'a self,
        _target: &'a DispatchTarget,
    ) -> BoxFuture<'a, QueryStatusOutcome> {
        Box::pin(async {
            self.query_calls.fetch_add(1, Ordering::SeqCst);
            self.query_mode.lock().unwrap().clone()
        })
    }
}

struct PausedGatewayBridge {
    started: Arc<Notify>,
    resume: Arc<Notify>,
    calls: AtomicUsize,
}

impl GatewayBridge for PausedGatewayBridge {
    fn read_catalogue<'a>(
        &'a self,
        _problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async { Err(TransportError::Network) })
    }
    fn submit<'a>(&'a self, _target: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            self.resume.notified().await;
            SubmitOutcome::Accepted {
                receipt_id: "paused-submit-receipt".into(),
                source_sha256: content_digest(EVEN_CONTENT),
                run_id: Some(1),
                version: Some(1),
                total_points: Some(1.0),
            }
        })
    }
    fn query_status<'a>(
        &'a self,
        _target: &'a DispatchTarget,
    ) -> BoxFuture<'a, QueryStatusOutcome> {
        Box::pin(async { QueryStatusOutcome::Unavailable })
    }
}
