use super::*;

// Match the asymmetric v4 responses. Only detail carries the body and
// review note. Only the list supplies is_current and review_failure_class.
fn list_delivery(mut delivery: Value) -> Value {
    let fields = delivery.as_object_mut().unwrap();
    fields.remove("content");
    fields.remove("root");
    fields.remove("review_note");
    delivery
}

fn delivery_detail(mut delivery: Value) -> Value {
    let fields = delivery.as_object_mut().unwrap();
    fields.entry("lease_epoch").or_insert(json!(1));
    fields.entry("manifest_version").or_insert(json!("0.1.0"));
    fields.remove("is_current");
    fields.remove("review_failure_class");
    fields.remove("root");
    delivery
}

pub(super) fn add_routes(router: HostRouter) -> HostRouter {
    router
        .route(
            "/api/v4/projects/{project}/deliveries",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>, headers: HeaderMap| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    let items: Vec<_> = if guard.hide_delivery_list {
                        vec![]
                    } else {
                        guard
                            .deliveries
                            .iter()
                            .cloned()
                            .map(list_delivery)
                            .collect()
                    };
                    Json(json!({"items": items})).into_response()
                },
            ),
        )
        .route(
            "/api/v4/projects/{project}/deliveries/{delivery}",
            get(
                |State(st): State<Arc<Mutex<MockHostState>>>,
                 headers: HeaderMap,
                 Path((_project, delivery)): Path<(String, String)>| async move {
                    let mut guard = st.lock().unwrap();
                    if !check_host_bearer(&headers, &mut guard) {
                        return StatusCode::UNAUTHORIZED.into_response();
                    }
                    match guard
                        .deliveries
                        .iter()
                        .find(|d| d["delivery_id"].as_str() == Some(delivery.as_str()))
                        .cloned()
                    {
                        Some(d) => Json(delivery_detail(
                            guard
                                .delivery_overrides
                                .get(&delivery)
                                .cloned()
                                .unwrap_or(d),
                        ))
                        .into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                },
            ),
        )
}
