use super::*;
use pm_goldbach_adapter::goldbach_sync::Source;

struct CompactCatalogue {
    ids: &'static [&'static str],
    revision: char,
}

impl GatewayBridge for CompactCatalogue {
    fn read_catalogue<'a>(
        &'a self,
        problem: &'a str,
    ) -> BoxFuture<'a, Result<CatalogueBundle, TransportError>> {
        Box::pin(async move {
            let rows = self
                .ids
                .iter()
                .filter(|_| problem == "goldbach")
                .map(|id| json!({"id": id, "proved": false, "points": 5}))
                .collect::<Vec<_>>();
            let manifest = json!({
                "desk": problem, "catalogue_revision": self.revision.to_string().repeat(40),
                "gaps": rows
            });
            Ok((manifest.clone(), manifest, rows))
        })
    }

    fn submit<'a>(&'a self, _: &'a DispatchTarget) -> BoxFuture<'a, SubmitOutcome> {
        unreachable!()
    }

    fn query_status<'a>(&'a self, _: &'a DispatchTarget) -> BoxFuture<'a, QueryStatusOutcome> {
        unreachable!()
    }
}

fn task_detail(id: &str) -> Value {
    json!({
        "id": id, "proved": false, "resolved": false, "refutation": null,
        "file": "lean/Conjectures/Goldbach/Example.lean", "statement": "True",
        "imports": ["Mathlib"]
    })
}

include!("cache_history.rs");
include!("upstream_contract.rs");
include!("full_scan_recovery.rs");
include!("scan_policy.rs");
