//! Unit tests for the native router.

use vertebra_http::routing::{RouteTable, Router, handler_id};

fn build_router(routes: &[(&str, &str)]) -> Router {
    let mut table = RouteTable::new();
    for (method, path) in routes {
        table.insert(method, path);
    }
    Router::from_entries(table.into_entries()).unwrap()
}

#[test]
fn test_static_route() {
    let router = build_router(&[("GET", "/hello")]);
    let m = router.lookup("GET", "/hello").unwrap();
    assert_eq!(m.handler_id, handler_id("GET", "/hello"));
}

#[test]
fn test_parametric_route() {
    let router = build_router(&[("GET", "/users/:id")]);
    let m = router.lookup("GET", "/users/42").unwrap();
    assert_eq!(m.params.get("id"), Some("42"));
}

#[test]
fn test_method_not_matched() {
    let router = build_router(&[("GET", "/hello")]);
    assert!(router.lookup("POST", "/hello").is_err());
}

#[test]
fn test_unknown_path() {
    let router = build_router(&[("GET", "/hello")]);
    assert!(router.lookup("GET", "/world").is_err());
}

#[test]
fn test_handler_id_stability() {
    let id1 = handler_id("GET", "/api/v1/users");
    let id2 = handler_id("GET", "/api/v1/users");
    assert_eq!(id1, id2);
}

#[test]
fn test_handler_id_method_sensitivity() {
    let get_id = handler_id("GET", "/resource");
    let post_id = handler_id("POST", "/resource");
    assert_ne!(get_id, post_id);
}

#[test]
fn test_case_insensitive_method_lookup() {
    let router = build_router(&[("GET", "/hello")]);
    let m = router.lookup("get", "/hello").unwrap();
    assert_eq!(m.handler_id, handler_id("GET", "/hello"));
}

#[test]
fn test_multi_segment_param() {
    let router = build_router(&[("DELETE", "/orgs/:org/repos/:repo")]);
    let m = router.lookup("DELETE", "/orgs/acme/repos/widget").unwrap();
    assert_eq!(m.params.get("org"), Some("acme"));
    assert_eq!(m.params.get("repo"), Some("widget"));
}

#[test]
fn test_encoded_params_skip_mount_catch_alls() {
    use vertebra_core::transport::iter_raw_headers;

    let mut table = RouteTable::new();
    table.insert("GET", "/rest/{tenant}/tasks/{task_id}");
    table.insert_mount_prefix("/app");
    let router = Router::from_entries(table.into_entries()).unwrap();

    let matched = router.lookup("GET", "/rest/red/tasks/t%2F1").unwrap();
    let encoded = matched.encoded_params();
    let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&encoded).collect();
    assert_eq!(
        decoded,
        vec![
            (&b"tenant"[..], &b"red"[..]),
            (&b"task_id"[..], &b"t%2F1"[..])
        ]
    );
    assert!(
        router
            .lookup("GET", "/app/a/b")
            .unwrap()
            .encoded_params()
            .is_empty()
    );
    assert!(
        build_router(&[("GET", "/hello")])
            .lookup("GET", "/hello")
            .unwrap()
            .encoded_params()
            .is_empty()
    );
}

#[tokio::test]
async fn test_ingress_hands_matched_params_to_the_worker() {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use vertebra_http::batcher::{BatchLimit, PendingResponse, RequestBatcher};
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::server;

    let mut table = RouteTable::new();
    table.insert("GET", "/rest/{tenant}/tasks/{task_id}");
    let router = Arc::new(Router::from_entries(table.into_entries()).unwrap());
    let (dispatcher, mut direct_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher);
    let (collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);
    let collector_handle = tokio::spawn(collector.run());
    let worker = tokio::spawn(async move {
        let mut batch = direct_rx.recv().await.expect("worker batch");
        let request = batch.requests.pop().expect("one request");
        let params = request.path_params.clone();
        let _ = request
            .reply
            .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()));
        params
    });

    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        drain_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    });
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server::run_with_listener(
            listener,
            config,
            router,
            dispatcher,
            vec![collector_tx],
            async move {
                let _ = shutdown_rx.await;
            },
        )
        .await
        .unwrap();
    });

    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!(
            "http://127.0.0.1:{}/rest/red/tasks/t%3A1?view=full",
            addr.port()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let params = worker.await.unwrap();
    let decoded: Vec<(&[u8], &[u8])> =
        vertebra_core::transport::iter_raw_headers(&params).collect();
    assert_eq!(
        decoded,
        vec![
            (&b"tenant"[..], &b"red"[..]),
            (&b"task_id"[..], &b"t%3A1"[..])
        ]
    );
    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
    collector_handle.abort();
}
