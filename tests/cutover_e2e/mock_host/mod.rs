use super::*;

mod deliveries;
mod dispatch_guards;
mod settlements;
mod work;

type HostRouter = Router<Arc<Mutex<MockHostState>>>;

fn check_host_bearer(headers: &HeaderMap, state: &mut MockHostState) -> bool {
    check_expected_bearer(headers, state, HOST_TOKEN)
}

fn check_expected_bearer(headers: &HeaderMap, state: &mut MockHostState, expected: &str) -> bool {
    state.requests += 1;
    let ok = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        == Some(&format!("Bearer {expected}"));
    if !ok {
        state.saw_bad_auth = true;
    }
    ok
}

pub(super) fn mock_host_router(state: Arc<Mutex<MockHostState>>) -> Router {
    let router = work::add_routes(Router::new());
    let router = dispatch_guards::add_routes(router);
    let router = deliveries::add_routes(router);
    let router = settlements::add_routes(router);
    router.with_state(state)
}
