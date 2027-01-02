use super::zpages::handle_zpages_request_with_timeout;
use super::*;
use crate::access_log::AccessLogger;
use http::HeaderMap;
use std::future::Future;
use std::time::Duration;
use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};

use http_body_util::BodyExt;
use tokio::sync::mpsc;
use vertebra_core::transport::BatchSnapshot;
use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

use crate::assets::{CrossOriginIsolationMode, CrossOriginIsolationPolicy};
use crate::backpressure::BackpressureConfig;
use crate::batcher::Batch;
use crate::config::{ServerConfig, StaticMountConfig};
use crate::discovery::DiscoveryDocumentConfig;
use crate::dispatcher::{Dispatcher, ShmDispatcher};
use crate::routing::{RouteTable, Router, ZPAGES_HANDLER_ID, handler_id};
use crate::zpages::{ZPagesConfig, ZPagesRequest};

async fn read_http_body(resp: HttpResponse) -> Bytes {
    resp.into_body()
        .collect()
        .await
        .expect("collect response body")
        .to_bytes()
}

fn isolation_state(config: ServerConfig, routes: &[(&str, &str)]) -> Arc<ServerState> {
    let mut table = RouteTable::new();
    for (method, path) in routes {
        table.insert(method, path);
    }
    let (dispatcher, _) = Dispatcher::new_direct(16);
    Arc::new(ServerState::new(
        Arc::new(Router::from_table(table).unwrap()),
        Arc::new(dispatcher),
        Arc::new(config),
        Vec::new(),
    ))
}

#[tokio::test]
async fn rejected_websocket_upgrades_close_only_http1_connections() {
    let state = isolation_state(ServerConfig::default(), &[]);
    let upgrade = Request::get("/ws")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .body(Bytes::new())
        .unwrap();
    let connect = Request::builder()
        .uri("/ws")
        .version(http::Version::HTTP_2)
        .method(Method::CONNECT)
        .extension(hyper::ext::Protocol::from_static("websocket"))
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .body(Bytes::new())
        .unwrap();

    let http1 = handle_buffered(upgrade, Arc::clone(&state)).await.unwrap();
    assert_eq!(http1.status(), StatusCode::UPGRADE_REQUIRED);
    assert_eq!(http1.headers()[header::CONNECTION], "close");

    let http2 = handle_buffered(connect, state).await.unwrap();
    assert_eq!(http2.status(), StatusCode::UPGRADE_REQUIRED);
    assert!(!http2.headers().contains_key(header::CONNECTION));
}

#[tokio::test]
async fn discovery_documents_answer_get_head_options_and_conditional_requests() {
    let preflight = vec![
        ("access-control-allow-origin".to_owned(), "*".to_owned()),
        ("allow".to_owned(), "GET, HEAD, OPTIONS".to_owned()),
    ];
    let documents = [
        (
            "/mcp/server-card",
            r#"{"name":"vertebra"}"#,
            "application/mcp-server-card+json",
        ),
        (
            "/.well-known/ai-catalog.json",
            r#"{"entries":[]}"#,
            "application/json",
        ),
    ];
    let state = isolation_state(
        ServerConfig {
            discovery: documents
                .iter()
                .map(|(path, body, content_type)| DiscoveryDocumentConfig {
                    path: (*path).to_owned(),
                    body: (*body).to_owned(),
                    content_type: (*content_type).to_owned(),
                    headers: vec![("access-control-allow-origin".to_owned(), "*".to_owned())],
                    preflight_headers: preflight.clone(),
                    ..DiscoveryDocumentConfig::default()
                })
                .chain([DiscoveryDocumentConfig {
                    path: "/rejected?query".to_owned(),
                    ..DiscoveryDocumentConfig::default()
                }])
                .collect(),
            ..ServerConfig::default()
        },
        &[],
    );
    let send = |method: Method, path: &'static str, if_none_match: Option<String>| {
        let state = Arc::clone(&state);
        async move {
            let mut request = Request::builder().method(method).uri(path);
            if let Some(value) = if_none_match {
                request = request.header(header::IF_NONE_MATCH, value);
            }
            handle_buffered(request.body(Bytes::new()).unwrap(), state)
                .await
                .unwrap()
        }
    };

    for (path, body, content_type) in documents {
        let get = send(Method::GET, path, None).await;
        assert_eq!(get.status(), StatusCode::OK, "{path}");
        assert_eq!(get.headers()[header::CONTENT_TYPE], content_type);
        assert_eq!(get.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
        assert_eq!(
            get.headers()[header::CACHE_CONTROL],
            "public, max-age=60, must-revalidate"
        );
        let etag = get.headers()[header::ETAG].to_str().unwrap().to_owned();
        assert_eq!(read_http_body(get).await, body.as_bytes());

        let head = send(Method::HEAD, path, None).await;
        assert_eq!(head.status(), StatusCode::OK, "{path}");
        assert_eq!(head.headers()[header::ETAG], etag.as_str());
        assert!(read_http_body(head).await.is_empty());

        let options = send(Method::OPTIONS, path, None).await;
        assert_eq!(options.status(), StatusCode::NO_CONTENT, "{path}");
        assert_eq!(options.headers()[header::ALLOW], "GET, HEAD, OPTIONS");
        assert!(!options.headers().contains_key(header::ETAG));
        assert!(read_http_body(options).await.is_empty());

        let conditional = send(Method::GET, path, Some(format!("\"other\", W/{etag}"))).await;
        assert_eq!(conditional.status(), StatusCode::NOT_MODIFIED, "{path}");
        assert_eq!(conditional.headers()[header::ETAG], etag.as_str());
        assert!(read_http_body(conditional).await.is_empty());
    }

    for (method, path) in [
        (Method::GET, "/rejected"),
        (Method::GET, "/mcp/unregistered"),
        (Method::GET, "/.well-known/unregistered"),
    ] {
        let miss = send(method, path, None).await;
        assert_eq!(miss.status(), StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn scoped_cross_origin_isolation_applies_to_native_assets_and_conditional_replies() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
    std::fs::write(
        directory.path().join("worker.js"),
        "self.onmessage = () => {};",
    )
    .unwrap();
    std::fs::write(directory.path().join("script.js"), "export {};").unwrap();
    std::fs::write(directory.path().join("module.wasm"), b"wasm").unwrap();
    for suffix in ["gz", "br", "zst"] {
        std::fs::write(
            directory.path().join(format!("module.wasm.{suffix}")),
            b"compressed wasm",
        )
        .unwrap();
    }
    std::fs::create_dir(directory.path().join("shared")).unwrap();
    std::fs::write(directory.path().join("shared/style.css"), "body {}").unwrap();

    for (mode, coep) in [
        (CrossOriginIsolationMode::RequireCorp, "require-corp"),
        (CrossOriginIsolationMode::Credentialless, "credentialless"),
    ] {
        let config = ServerConfig {
            frontend_asset_dir: Some(directory.path().to_string_lossy().into_owned()),
            cross_origin_isolation: CrossOriginIsolationPolicy {
                mode,
                frontend_prefix: "/site".into(),
                worker_paths: vec!["/site/worker.js".into()],
                shared_asset_prefixes: vec!["/site/shared".into()],
            },
            ..ServerConfig::default()
        };
        let state = isolation_state(config, &[("POST", "/site/api")]);

        for (method, path) in [("GET", "/site/index.html"), ("HEAD", "/site/nested")] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(header::ACCEPT, "text/html")
                .body(Bytes::new())
                .unwrap();
            let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()["cross-origin-opener-policy"],
                "same-origin"
            );
            assert_eq!(response.headers()["cross-origin-embedder-policy"], coep);
            assert_eq!(
                response.headers()["cross-origin-resource-policy"],
                "same-origin"
            );
            let etag = response.headers()[header::ETAG].clone();
            if method == "HEAD" {
                assert!(read_http_body(response).await.is_empty());
            }
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header(header::ACCEPT, "text/html")
                .header(header::IF_NONE_MATCH, etag)
                .body(Bytes::new())
                .unwrap();
            let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
            assert_eq!(
                response.headers()["cross-origin-opener-policy"],
                "same-origin"
            );
            assert_eq!(response.headers()["cross-origin-embedder-policy"], coep);
            assert_eq!(
                response.headers()["cross-origin-resource-policy"],
                "same-origin"
            );
        }

        for (path, destination, expect_coep) in [
            ("/site/worker.js", "empty", true),
            ("/site/script.js", "worker", true),
            ("/site/script.js", "script", false),
        ] {
            let request = Request::builder()
                .uri(path)
                .header("sec-fetch-dest", destination)
                .body(Bytes::new())
                .unwrap();
            let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert!(
                !response
                    .headers()
                    .contains_key("cross-origin-opener-policy")
            );
            assert_eq!(
                response
                    .headers()
                    .get("cross-origin-embedder-policy")
                    .and_then(|v| v.to_str().ok()),
                expect_coep.then_some(coep)
            );
            assert_eq!(
                response.headers()["cross-origin-resource-policy"],
                "same-origin"
            );
            if path == "/site/script.js" {
                assert!(
                    response
                        .headers()
                        .get_all(header::VARY)
                        .iter()
                        .any(|v| v == "Sec-Fetch-Dest")
                );
            }
        }

        for (encoding, expected) in [
            ("identity", None),
            ("gzip", Some("gzip")),
            ("br", Some("br")),
            ("zstd", Some("zstd")),
        ] {
            let request = Request::builder()
                .uri("/site/module.wasm")
                .header(header::ACCEPT_ENCODING, encoding)
                .body(Bytes::new())
                .unwrap();
            let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/wasm");
            assert_eq!(
                response.headers()["cross-origin-resource-policy"],
                "same-origin"
            );
            assert_eq!(
                response
                    .headers()
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok()),
                expected
            );
            assert!(
                !response
                    .headers()
                    .contains_key("cross-origin-embedder-policy")
            );
        }

        for (path, expected) in [
            ("/site/shared/style.css", StatusCode::OK),
            ("/site/api", StatusCode::METHOD_NOT_ALLOWED),
            ("/site/missing.json", StatusCode::NOT_FOUND),
            ("/site-admin/index.html", StatusCode::NOT_FOUND),
        ] {
            let request = Request::builder()
                .uri(path)
                .header(header::ACCEPT, "text/html")
                .body(Bytes::new())
                .unwrap();
            let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
            assert_eq!(response.status(), expected);
            assert!(
                !response
                    .headers()
                    .contains_key("cross-origin-resource-policy")
            );
        }
    }
}

fn frontend_state(directory: &std::path::Path, dev_mode: bool) -> Arc<ServerState> {
    isolation_state(
        ServerConfig {
            frontend_asset_dir: Some(directory.to_string_lossy().into_owned()),
            cross_origin_isolation: CrossOriginIsolationPolicy {
                mode: CrossOriginIsolationMode::RequireCorp,
                frontend_prefix: "/site".into(),
                ..CrossOriginIsolationPolicy::default()
            },
            dev_mode,
            ..ServerConfig::default()
        },
        &[],
    )
}

async fn frontend_get(
    state: &Arc<ServerState>,
    method: Method,
    path: &str,
    accept: &str,
) -> HttpResponse {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::ACCEPT, accept)
        .body(Bytes::new())
        .unwrap();
    handle_buffered(request, Arc::clone(state)).await.unwrap()
}

#[tokio::test]
async fn frontend_miss_does_not_fall_back_for_asset_paths() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(directory.path().join(".vite")).unwrap();
    std::fs::write(
        directory.path().join(".vite/manifest.json"),
        r#"{"index.html":{"file":"assets/index-a1.js","css":["assets/index-a1.css"]}}"#,
    )
    .unwrap();
    std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
    let state = frontend_state(directory.path(), false);
    assert!(state.frontend_assets.as_ref().unwrap().is_indexed());

    let miss = frontend_get(&state, Method::GET, "/site/missing.json", "text/html").await;
    assert_eq!(miss.status(), StatusCode::NOT_FOUND);
    let navigation = frontend_get(&state, Method::GET, "/site/nested", "text/html").await;
    assert_eq!(navigation.status(), StatusCode::OK);
    assert_eq!(navigation.headers().get_all(header::LINK).iter().count(), 2);
    assert_eq!(
        read_http_body(navigation).await,
        Bytes::from_static(b"<html>Frontend</html>")
    );
}

#[tokio::test]
async fn dev_mode_serves_files_created_after_startup() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("index.html"), "<html></html>").unwrap();
    let state = frontend_state(directory.path(), true);
    assert!(!state.frontend_assets.as_ref().unwrap().is_indexed());
    std::fs::write(directory.path().join("late.js"), "export {};").unwrap();
    let late = frontend_get(&state, Method::GET, "/site/late.js", "*/*").await;
    assert_eq!(late.status(), StatusCode::OK);
    assert_eq!(
        read_http_body(late).await,
        Bytes::from_static(b"export {};")
    );
}

#[tokio::test]
async fn streamed_asset_body_matches_file_and_content_length() {
    let directory = tempfile::tempdir().unwrap();
    let payload: Vec<u8> = (0..1024 * 1024).map(|index| (index % 251) as u8).collect();
    std::fs::write(directory.path().join("module.wasm"), &payload).unwrap();
    let state = frontend_state(directory.path(), false);

    let response = frontend_get(&state, Method::GET, "/site/module.wasm", "*/*").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        payload.len().to_string().as_str()
    );
    assert!(matches!(response.body(), ResponseBody::Stream(_)));
    assert_eq!(read_http_body(response).await, payload.as_slice());
}

#[tokio::test]
async fn head_on_large_asset_has_headers_and_empty_body() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("module.wasm"),
        vec![7u8; 4 * 1024 * 1024],
    )
    .unwrap();
    let state = frontend_state(directory.path(), false);

    let response = frontend_get(&state, Method::HEAD, "/site/module.wasm", "*/*").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_LENGTH], "4194304");
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/wasm");
    assert!(response.headers().contains_key(header::ETAG));
    assert!(read_http_body(response).await.is_empty());
}

#[tokio::test]
async fn static_mount_conflicts_use_one_scoped_policy_and_leave_default_headers_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
    let mount = StaticMountConfig {
        path_prefix: "/site".into(),
        directories: vec![directory.path().to_string_lossy().into_owned()],
        html_mode: true,
        headers: [("cross-origin-embedder-policy".into(), "unsafe-none".into())].into(),
        ..StaticMountConfig::default()
    };
    for (mode, expected) in [
        (CrossOriginIsolationMode::Off, "unsafe-none"),
        (CrossOriginIsolationMode::RequireCorp, "require-corp"),
    ] {
        let state = isolation_state(
            ServerConfig {
                cross_origin_isolation: CrossOriginIsolationPolicy {
                    mode,
                    frontend_prefix: "/site".into(),
                    ..CrossOriginIsolationPolicy::default()
                },
                static_mounts: vec![mount.clone()],
                ..ServerConfig::default()
            },
            &[],
        );
        let request = Request::builder().uri("/site").body(Bytes::new()).unwrap();
        let response = handle_buffered(request, state).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let embedder: Vec<_> = response
            .headers()
            .get_all("cross-origin-embedder-policy")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        assert_eq!(embedder, vec![expected]);
        assert_eq!(
            response
                .headers()
                .contains_key("cross-origin-opener-policy"),
            mode != CrossOriginIsolationMode::Off
        );
    }
}

fn make_direct_state(
    zpages: ZPagesConfig,
    with_user_taskz: bool,
    with_saturated_bp: bool,
) -> (
    Arc<ServerState>,
    mpsc::Receiver<Batch>,
    mpsc::Receiver<PendingRequest>,
) {
    let mut table = RouteTable::new();
    if with_user_taskz {
        table.insert("GET", "/taskz");
    }
    let router = Router::from_table(table).unwrap();
    let (mut dispatcher, batch_rx) = Dispatcher::new_direct(16);
    if with_saturated_bp {
        dispatcher = dispatcher.with_backpressure(BackpressureConfig {
            max_in_flight: 0,
            ..BackpressureConfig::default()
        });
    }
    let cfg = ServerConfig {
        zpages,
        ..ServerConfig::default()
    };
    let (collector_tx, collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(cfg),
        vec![collector_tx],
    ));
    (state, batch_rx, collector_rx)
}

fn make_shm_state(
    zpages: ZPagesConfig,
    worker_count: usize,
) -> (Arc<ServerState>, Arc<ShmDispatcher>, Vec<Arc<RingPair>>) {
    let pairs: Vec<Arc<RingPair>> = (0..worker_count)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(
        pairs.clone(),
        64,
        crate::dispatcher::DEFAULT_STREAM_QUEUE_DEPTH,
    );
    let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));
    let cfg = ServerConfig {
        zpages,
        ..ServerConfig::default()
    };
    let (collector_tx, _collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(Router::from_table(RouteTable::new()).unwrap()),
        Arc::new(dispatcher),
        Arc::new(cfg),
        vec![collector_tx],
    ));
    (state, shm, pairs)
}

#[tokio::test]
async fn disabled_zpages_routes_to_user_app() {
    let (state, _batch_rx, mut collector_rx) =
        make_direct_state(ZPagesConfig::default(), true, false);
    let req = Request::builder()
        .method(Method::GET)
        .uri("/taskz")
        .body(Bytes::new())
        .unwrap();

    let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
    let pending = collector_rx
        .recv()
        .await
        .expect("user route should reach collector");
    assert_eq!(pending.handler_id, handler_id("GET", "/taskz"));
    assert_ne!(pending.handler_id, ZPAGES_HANDLER_ID);
    pending
        .reply
        .send(PendingResponse {
            status: 200,
            headers_mp: Bytes::new(),
            body: Bytes::from_static(b"user-taskz"),
            stream_rx: None,
        })
        .unwrap();

    let resp = resp_task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_http_body(resp).await.as_ref(), b"user-taskz");
}

#[tokio::test]
async fn enabled_zpages_intercepts_above_backpressure() {
    let cfg = ZPagesConfig {
        enabled: true,
        bearer_token: None,
    };
    let (state, mut batch_rx, _collector_rx) = make_direct_state(cfg, true, true);
    let req = Request::builder()
        .method(Method::GET)
        .uri("/taskz")
        .body(Bytes::new())
        .unwrap();

    let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
    let mut batch = batch_rx
        .recv()
        .await
        .expect("zpages request should dispatch directly");
    assert_eq!(batch.requests.len(), 1);
    let pending = batch.requests.pop().unwrap();
    assert_eq!(pending.handler_id, ZPAGES_HANDLER_ID);
    assert_eq!(pending.path(), "/taskz");
    pending
        .reply
        .send(PendingResponse {
            status: 200,
            headers_mp: Bytes::new(),
            body: Bytes::from_static(b"{\"total_tasks\":1}"),
            stream_rx: None,
        })
        .unwrap();

    let resp = resp_task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        resp.headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(read_http_body(resp).await.as_ref(), b"{\"total_tasks\":1}");
}

#[tokio::test]
async fn head_taskz_returns_empty_body() {
    let cfg = ZPagesConfig {
        enabled: true,
        bearer_token: None,
    };
    let (state, mut batch_rx, _collector_rx) = make_direct_state(cfg, false, false);
    let req = Request::builder()
        .method(Method::HEAD)
        .uri("/taskz")
        .body(Bytes::new())
        .unwrap();

    let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
    let mut batch = batch_rx
        .recv()
        .await
        .expect("zpages HEAD should dispatch directly");
    let pending = batch.requests.pop().unwrap();
    pending
        .reply
        .send(PendingResponse {
            status: 200,
            headers_mp: Bytes::new(),
            body: Bytes::from_static(b"{\"total_tasks\":3}"),
            stream_rx: None,
        })
        .unwrap();

    let resp = resp_task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    assert!(read_http_body(resp).await.is_empty());
}

#[tokio::test]
async fn wedged_worker_returns_504_timeout() {
    let cfg = ZPagesConfig {
        enabled: true,
        bearer_token: None,
    };
    let (state, mut batch_rx, _collector_rx) = make_direct_state(cfg, false, false);
    let zreq = ZPagesRequest {
        path: "/taskz",
        is_head: false,
        target_worker: None,
    };

    let resp_task = tokio::spawn(async move {
        handle_zpages_request_with_timeout(zreq, &state, Duration::from_millis(50)).await
    });
    let _held_batch = batch_rx.recv().await.expect("receive wedged batch");

    let resp = resp_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        read_http_body(resp).await.as_ref(),
        b"{\"error\":\"zpages_timeout\"}"
    );
}

#[tokio::test]
async fn shm_targeted_worker_dispatch_and_errors() {
    let cfg = ZPagesConfig {
        enabled: true,
        bearer_token: None,
    };
    let (state, shm, pairs) = make_shm_state(cfg, 2);

    // Target worker 1 only.
    let req = Request::builder()
        .method(Method::GET)
        .uri("/taskz?worker=1")
        .body(Bytes::new())
        .unwrap();
    let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));

    let view = loop {
        if let Ok(v) = pairs[1].request_ring.try_recv_view() {
            break v;
        }
        tokio::task::yield_now().await;
    };
    assert!(pairs[0].request_ring.try_recv_view().is_err());
    let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.node(0).handler_id, ZPAGES_HANDLER_ID);
    let cid = snap.node(0).correlation_id;
    assert!(shm.complete_one(
        cid,
        PendingResponse {
            status: 200,
            headers_mp: Bytes::new(),
            body: Bytes::from_static(b"{\"worker\":1}"),
            stream_rx: None,
        },
    ));
    let resp = resp_task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_http_body(resp).await.as_ref(), b"{\"worker\":1}");

    // Out-of-range worker 9 returns 404.
    let req_missing = Request::builder()
        .method(Method::GET)
        .uri("/taskz?worker=9")
        .body(Bytes::new())
        .unwrap();
    let resp_missing = handle_buffered(req_missing, Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(resp_missing.status(), StatusCode::NOT_FOUND);
    let missing_json: serde_json::Value =
        serde_json::from_slice(&read_http_body(resp_missing).await).unwrap();
    assert_eq!(missing_json["error"], "worker_not_found");
    assert_eq!(missing_json["worker_id"], 9);
    assert_eq!(missing_json["worker_count"], 2);

    // Unhealthy worker 1 returns 503.
    shm.set_worker_healthy(1, false);
    let req_unhealthy = Request::builder()
        .method(Method::GET)
        .uri("/taskz?worker=1")
        .body(Bytes::new())
        .unwrap();
    let resp_unhealthy = handle_buffered(req_unhealthy, Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(resp_unhealthy.status(), StatusCode::SERVICE_UNAVAILABLE);
    let unhealthy_json: serde_json::Value =
        serde_json::from_slice(&read_http_body(resp_unhealthy).await).unwrap();
    assert_eq!(unhealthy_json["error"], "worker_unhealthy");
    assert_eq!(unhealthy_json["worker_id"], 1);
}

#[tokio::test]
async fn shm_fanout_merges_two_workers_in_parallel() {
    let cfg = ZPagesConfig {
        enabled: true,
        bearer_token: None,
    };
    let (state, shm, pairs) = make_shm_state(cfg, 2);

    let req = Request::builder()
        .method(Method::GET)
        .uri("/taskz")
        .body(Bytes::new())
        .unwrap();
    let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));

    for (worker_id, pair) in pairs.iter().enumerate() {
        let view = loop {
            if let Ok(v) = pair.request_ring.try_recv_view() {
                break v;
            }
            tokio::task::yield_now().await;
        };
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        assert_eq!(snap.node(0).handler_id, ZPAGES_HANDLER_ID);
        let cid = snap.node(0).correlation_id;
        let body = serde_json::to_vec(&serde_json::json!({
            "total_tasks": worker_id + 1,
            "tasks": [{"id": worker_id, "name": format!("t{worker_id}")}],
            "loops": {"main": {"running": true}}
        }))
        .unwrap();
        assert!(shm.complete_one(
            cid,
            PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from(body),
                stream_rx: None,
            },
        ));
    }

    let resp = resp_task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json: serde_json::Value = serde_json::from_slice(&read_http_body(resp).await).unwrap();
    assert_eq!(json["total_tasks"], 3);
    assert_eq!(json["tasks"].as_array().unwrap().len(), 2);
    assert!(json["loops"].get("worker.0.main").is_some());
    assert!(json["loops"].get("worker.1.main").is_some());
    assert_eq!(json["workers"].as_array().unwrap().len(), 2);
    assert_eq!(shm.in_flight(), 0);
}

#[tokio::test]
async fn shm_timeout_and_client_drop_reclaim_slots_immediately() {
    let cfg = ZPagesConfig {
        enabled: true,
        bearer_token: None,
    };
    let (state, shm, pairs) = make_shm_state(cfg, 2);

    // 1. Timeout case: worker 0 replies, worker 1 never replies.
    let zreq = ZPagesRequest {
        path: "/taskz",
        is_head: false,
        target_worker: None,
    };
    let state_clone = Arc::clone(&state);
    let resp_task = tokio::spawn(async move {
        handle_zpages_request_with_timeout(zreq, &state_clone, Duration::from_millis(50)).await
    });

    let view0 = loop {
        if let Ok(v) = pairs[0].request_ring.try_recv_view() {
            break v;
        }
        tokio::task::yield_now().await;
    };
    let snap0 = BatchSnapshot::from_mpmc_slot(view0).unwrap();
    assert!(shm.complete_one(
        snap0.node(0).correlation_id,
        PendingResponse {
            status: 200,
            headers_mp: Bytes::new(),
            body: Bytes::from_static(b"{\"total_tasks\":1,\"tasks\":[],\"loops\":{}}"),
            stream_rx: None,
        },
    ));
    // Drain worker 1 ring without replying.
    let _view1 = loop {
        if let Ok(v) = pairs[1].request_ring.try_recv_view() {
            break v;
        }
        tokio::task::yield_now().await;
    };

    let resp = resp_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(1), 0);

    // 2. Client drop case: poll once so requests are dispatched, then drop future.
    let mut drop_fut = Box::pin(handle_zpages_request_with_timeout(
        zreq,
        &state,
        Duration::from_secs(5),
    ));
    let waker = futures_util::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(drop_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(shm.in_flight(), 2);
    drop(drop_fut);
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(0), 0);
    assert_eq!(shm.worker_in_flight(1), 0);
}

#[test]
fn encode_header_map_compact_roundtrips_duplicates_and_long_values() {
    assert!(encode_header_map_compact(&HeaderMap::new()).is_empty());

    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("example.test"));
    headers.append(header::SET_COOKIE, HeaderValue::from_static("a=1"));
    headers.append(header::SET_COOKIE, HeaderValue::from_static("b=2"));
    let long_val = "x".repeat(512);
    headers.insert(
        http::HeaderName::from_static("x-long-value"),
        HeaderValue::from_str(&long_val).unwrap(),
    );

    let encoded = encode_header_map_compact(&headers);
    let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&encoded).collect();
    assert_eq!(decoded.len(), 4);
    assert!(decoded.contains(&(b"host".as_slice(), b"example.test".as_slice())));
    assert!(decoded.contains(&(b"set-cookie".as_slice(), b"a=1".as_slice())));
    assert!(decoded.contains(&(b"set-cookie".as_slice(), b"b=2".as_slice())));
    assert!(decoded.contains(&(b"x-long-value".as_slice(), long_val.as_bytes())));
}

#[tokio::test]
async fn dispatch_request_pins_explicit_collector_shard_and_validates_buffered_encoding() {
    let mut table = RouteTable::new();
    table.insert("POST", "/echo");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(8);
    let (tx0, mut rx0) = mpsc::channel(8);
    let (tx1, mut rx1) = mpsc::channel(8);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(ServerConfig::default()),
        vec![tx0, tx1],
    ));

    let req = Request::builder()
        .method(Method::POST)
        .uri("/echo")
        .body(Bytes::from_static(b"hello"))
        .unwrap();
    let (parts, body) = req.into_parts();
    let resp_task = tokio::spawn(dispatch_request(
        parts,
        RequestBodySource::Buffered(body),
        None,
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        Some(1),
        false,
        None,
        Arc::clone(&state),
    ));
    let pending = rx1
        .recv()
        .await
        .expect("pinned shard 1 must receive request");
    assert!(
        rx0.try_recv().is_err(),
        "shard 0 must not receive pinned request"
    );
    assert_eq!(pending.body.as_ref(), b"hello");
    pending
        .reply
        .send(PendingResponse {
            status: 200,
            headers_mp: Bytes::new(),
            body: Bytes::from_static(b"ok"),
            stream_rx: None,
        })
        .unwrap();
    let resp = resp_task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let bad_enc = Request::builder()
        .method(Method::POST)
        .uri("/echo")
        .header(header::CONTENT_ENCODING, "bogus-codec")
        .body(Bytes::from_static(b"data"))
        .unwrap();
    let resp_bad = handle_buffered(bad_enc, Arc::clone(&state)).await.unwrap();
    assert_eq!(resp_bad.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn handle_buffered_with_peer_propagates_real_peer_and_skips_unspecified() {
    let mut table = RouteTable::new();
    table.insert("GET", "/ping");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(8);
    let (tx, mut rx) = mpsc::channel(8);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(ServerConfig::default()),
        vec![tx],
    ));

    let real_peer: SocketAddr = "203.0.113.77:51234".parse().unwrap();
    let req1 = Request::builder()
        .method(Method::GET)
        .uri("/ping")
        .body(Bytes::new())
        .unwrap();
    let t1 = tokio::spawn(handle_buffered_with_peer(
        req1,
        real_peer,
        Arc::clone(&state),
    ));
    let pending1 = rx.recv().await.expect("routed request");
    assert_eq!(pending1.peer_addr, Some(real_peer));
    assert_eq!(pending1.flags, vertebra_core::protocol::flags::TLS);
    pending1
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    assert_eq!(t1.await.unwrap().unwrap().status(), StatusCode::OK);

    let req2 = Request::builder()
        .method(Method::GET)
        .uri("/ping")
        .body(Bytes::new())
        .unwrap();
    let t2 = tokio::spawn(handle_buffered(req2, Arc::clone(&state)));
    let pending2 = rx.recv().await.expect("routed request");
    assert_eq!(pending2.peer_addr, None);
    pending2
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    assert_eq!(t2.await.unwrap().unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn root_mount_takes_any_method_but_not_an_authority_form_connect() {
    let mut table = RouteTable::new();
    table.insert("GET", "/page");
    let mount_id = table.insert_mount_prefix("/");
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(8);
    let (tx, mut rx) = mpsc::channel(8);
    let state = Arc::new(ServerState::new(
        Arc::new(Router::from_table(table).unwrap()),
        Arc::new(dispatcher),
        Arc::new(ServerConfig::default()),
        vec![tx],
    ));

    for method in ["TRACE", "PURGE"] {
        let req = Request::builder()
            .method(Method::from_bytes(method.as_bytes()).unwrap())
            .uri("/page")
            .body(Bytes::new())
            .unwrap();
        let task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
        let pending = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{method} /page never reached the mount"))
            .expect("routed request");
        assert_eq!(pending.handler_id, mount_id, "{method}");
        pending
            .reply
            .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
            .unwrap();
        assert_eq!(task.await.unwrap().unwrap().status(), StatusCode::OK);
    }

    let connect = Request::builder()
        .method(Method::CONNECT)
        .uri("example.com:443")
        .body(Bytes::new())
        .unwrap();
    let resp = handle_buffered(connect, Arc::clone(&state)).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn dispatch_applies_proxy_headers_allowed_hosts_and_outer_structured_logging() {
    use std::io::{self, Write};
    use std::sync::Mutex;

    use crate::access_log::{AccessLogFormat, RequestLoggingOffloadConfig};
    use crate::config::AllowedHostsOffloadConfig;
    use crate::cors::CorsOffloadConfig;
    use crate::tls::ProxyHeadersOffloadConfig;

    struct SharedBuf(Arc<Mutex<Vec<u8>>>);
    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut table = RouteTable::new();
    table.insert("GET", "/items");
    table.insert("GET", "/health");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let (tx, mut rx) = mpsc::channel(16);

    let cfg = ServerConfig {
        proxy_headers: Some(ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["10.0.0.0/8".to_string()],
            trusted_proxy_hops: None,
            strip_untrusted: true,
        }),
        allowed_hosts: Some(AllowedHostsOffloadConfig {
            allowed_hosts: vec!["example.com".to_string(), "*.api.example.com".to_string()],
            exclude_paths: vec!["/health".to_string()],
            www_redirect: true,
            redirect_domains: Vec::new(),
        }),
        cors: Some(CorsOffloadConfig {
            allow_origins: vec!["https://app.example.com".to_string()],
            allow_methods: vec!["GET".to_string(), "POST".to_string()],
            allow_headers: vec!["Authorization".to_string()],
            ..CorsOffloadConfig::default()
        }),
        ..ServerConfig::default()
    };

    let log_cfg = RequestLoggingOffloadConfig {
        enabled: true,
        request_fields: vec![
            "method".to_string(),
            "path".to_string(),
            "query".to_string(),
            "headers".to_string(),
            "client_ip".to_string(),
            "scheme".to_string(),
            "host".to_string(),
            "request_id".to_string(),
            "trace_id".to_string(),
            "span_id".to_string(),
        ],
        response_fields: vec![
            "status".to_string(),
            "headers".to_string(),
            "body_size".to_string(),
            "duration_ms".to_string(),
        ],
        obfuscate_headers: vec!["Authorization".to_string(), "Set-Cookie".to_string()],
        obfuscate_cookies: vec!["sid".to_string()],
        redacted_value: "***".to_string(),
        exclude_paths: vec!["/health".to_string()],
        format: Some("json".to_string()),
    };

    let sink = Arc::new(Mutex::new(Vec::new()));
    let logger = Arc::new(AccessLogger::with_request_logging_writer(
        AccessLogFormat::Json,
        log_cfg,
        SharedBuf(Arc::clone(&sink)),
    ));

    let mut state = ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(cfg),
        vec![tx],
    );
    state.access_logger = Some(Arc::clone(&logger));
    let state = Arc::new(state);

    let trusted_proxy: SocketAddr = "10.0.0.5:45000".parse().unwrap();
    let untrusted_peer: SocketAddr = "198.51.100.8:45000".parse().unwrap();

    let (routed_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items?page=2")
        .header(header::HOST, "internal.local")
        .header("x-forwarded-for", "203.0.113.10")
        .header("x-forwarded-proto", "https")
        .header("x-forwarded-host", "v1.api.example.com")
        .header(header::AUTHORIZATION, "Bearer top-secret")
        .body(())
        .unwrap()
        .into_parts();
    let routed_task = tokio::spawn(dispatch_request(
        routed_parts,
        RequestBodySource::Buffered(Bytes::new()),
        None,
        trusted_proxy,
        None,
        false,
        None,
        Arc::clone(&state),
    ));
    let pending = rx.recv().await.expect("routed request");
    assert_eq!(
        pending.peer_addr,
        Some(SocketAddr::new(
            std::net::IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10)),
            0
        ))
    );
    assert_eq!(pending.flags, vertebra_core::protocol::flags::TLS);
    let resp_hdrs = encode_headers_compact(&[
        (b"x-request-id".as_slice(), b"resp-req-7".as_slice()),
        (
            b"traceparent".as_slice(),
            b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".as_slice(),
        ),
        (b"set-cookie".as_slice(), b"sid=secret; HttpOnly".as_slice()),
    ]);
    pending
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::from(resp_hdrs),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    assert_eq!(routed_task.await.unwrap().unwrap().status(), StatusCode::OK);

    let (www_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items?x=1")
        .header(header::HOST, "www.example.com")
        .header("x-forwarded-proto", "https")
        .body(())
        .unwrap()
        .into_parts();
    let www_resp = dispatch_request(
        www_parts,
        RequestBodySource::Buffered(Bytes::new()),
        None,
        trusted_proxy,
        None,
        false,
        None,
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(www_resp.status(), StatusCode::MOVED_PERMANENTLY);
    assert_eq!(
        www_resp.headers()[header::LOCATION],
        "https://example.com/items?x=1"
    );

    let (bad_host_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items")
        .header(header::HOST, "evil.test")
        .header("x-forwarded-host", "example.com")
        .body(())
        .unwrap()
        .into_parts();
    let bad_host_resp = dispatch_request(
        bad_host_parts,
        RequestBodySource::Buffered(Bytes::new()),
        None,
        untrusted_peer,
        None,
        false,
        None,
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(bad_host_resp.status(), StatusCode::BAD_REQUEST);

    let (not_found_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/missing")
        .header(header::HOST, "example.com")
        .body(())
        .unwrap()
        .into_parts();
    assert_eq!(
        dispatch_request(
            not_found_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            untrusted_peer,
            None,
            false,
            None,
            Arc::clone(&state),
        )
        .await
        .unwrap()
        .status(),
        StatusCode::NOT_FOUND
    );

    let (method_parts, _) = Request::builder()
        .method(Method::DELETE)
        .uri("/items")
        .header(header::HOST, "example.com")
        .body(())
        .unwrap()
        .into_parts();
    assert_eq!(
        dispatch_request(
            method_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            untrusted_peer,
            None,
            false,
            None,
            Arc::clone(&state),
        )
        .await
        .unwrap()
        .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );

    let (preflight_parts, _) = Request::builder()
        .method(Method::OPTIONS)
        .uri("/items")
        .header(header::HOST, "example.com")
        .header(header::ORIGIN, "https://app.example.com")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
        .body(())
        .unwrap()
        .into_parts();
    assert_eq!(
        dispatch_request(
            preflight_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            untrusted_peer,
            None,
            false,
            None,
            Arc::clone(&state),
        )
        .await
        .unwrap()
        .status(),
        StatusCode::NO_CONTENT
    );

    let (excluded_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/health")
        .header(header::HOST, "evil.test")
        .body(())
        .unwrap()
        .into_parts();
    let excluded_task = tokio::spawn(dispatch_request(
        excluded_parts,
        RequestBodySource::Buffered(Bytes::new()),
        None,
        untrusted_peer,
        None,
        false,
        None,
        Arc::clone(&state),
    ));
    let health_pending = rx.recv().await.expect("excluded path bypasses host check");
    health_pending
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    assert_eq!(
        excluded_task.await.unwrap().unwrap().status(),
        StatusCode::OK
    );

    assert!(logger.flush(Duration::from_secs(5)));
    let text = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
    let records: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json log line"))
        .collect();
    assert_eq!(
        records.len(),
        6,
        "expected 6 logged requests (excluding /health), got {records:?}"
    );
    assert_eq!(records[0]["status"], 200);
    assert_eq!(records[0]["client_ip"], "203.0.113.10");
    assert_eq!(records[0]["scheme"], "https");
    assert_eq!(records[0]["host"], "v1.api.example.com");
    assert_eq!(records[0]["query"], "page=2");
    assert_eq!(records[0]["request_id"], "resp-req-7");
    assert_eq!(records[0]["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(records[0]["span_id"], "00f067aa0ba902b7");
    assert_eq!(records[0]["headers"]["authorization"], "***");
    assert_eq!(records[0]["response_headers"]["set-cookie"], "***");

    assert_eq!(records[1]["status"], 301);
    assert_eq!(records[2]["status"], 400);
    assert_eq!(records[3]["status"], 404);
    assert_eq!(records[4]["status"], 405);
    assert_eq!(records[5]["status"], 204);
}

#[tokio::test]
async fn dispatch_rejects_duplicate_and_comma_joined_host_headers() {
    use crate::config::AllowedHostsOffloadConfig;
    use crate::tls::ProxyHeadersOffloadConfig;

    let mut table = RouteTable::new();
    table.insert("GET", "/items");
    table.insert("GET", "/health");
    let router = Arc::new(Router::from_table(table).unwrap());
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let dispatcher = Arc::new(dispatcher);
    let (tx, mut rx) = mpsc::channel(16);
    let restricted_state = Arc::new(ServerState::new(
        Arc::clone(&router),
        Arc::clone(&dispatcher),
        Arc::new(ServerConfig {
            proxy_headers: Some(ProxyHeadersOffloadConfig {
                trusted_hosts: vec!["10.0.0.0/8".to_string()],
                trusted_proxy_hops: Some(1),
                strip_untrusted: true,
            }),
            allowed_hosts: Some(AllowedHostsOffloadConfig {
                allowed_hosts: vec!["example.com".to_string(), "*.api.example.com".to_string()],
                exclude_paths: vec!["/health".to_string()],
                ..AllowedHostsOffloadConfig::default()
            }),
            ..ServerConfig::default()
        }),
        vec![tx.clone()],
    ));
    let peer: SocketAddr = "198.51.100.8:45000".parse().unwrap();
    let trusted_peer: SocketAddr = "10.0.0.5:45000".parse().unwrap();

    let assert_bad_host = |resp: HttpResponse| async {
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(read_http_body(resp).await.as_ref(), b"Invalid host header");
    };

    let (dup_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items")
        .header(header::HOST, "example.com")
        .header(header::HOST, "evil.test")
        .body(())
        .unwrap()
        .into_parts();
    assert_bad_host(
        dispatch_request(
            dup_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            peer,
            None,
            false,
            None,
            Arc::clone(&restricted_state),
        )
        .await
        .unwrap(),
    )
    .await;

    let (proxy_dup_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items")
        .header(header::HOST, "example.com")
        .header(header::HOST, "evil.test")
        .header("x-forwarded-host", "example.com")
        .body(())
        .unwrap()
        .into_parts();
    assert_bad_host(
        dispatch_request(
            proxy_dup_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            trusted_peer,
            None,
            false,
            None,
            Arc::clone(&restricted_state),
        )
        .await
        .unwrap(),
    )
    .await;

    for uri in ["/items", "/health"] {
        let (comma_parts, _) = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(header::HOST, "evil.test,v1.api.example.com")
            .body(())
            .unwrap()
            .into_parts();
        assert_bad_host(
            dispatch_request(
                comma_parts,
                RequestBodySource::Buffered(Bytes::new()),
                None,
                peer,
                None,
                false,
                None,
                Arc::clone(&restricted_state),
            )
            .await
            .unwrap(),
        )
        .await;
    }

    let (h2_mismatch_parts, _) = Request::builder()
        .method(Method::GET)
        .version(http::Version::HTTP_2)
        .uri("https://example.com/items")
        .header(header::HOST, "evil.test")
        .body(())
        .unwrap()
        .into_parts();
    assert_bad_host(
        dispatch_request(
            h2_mismatch_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            peer,
            None,
            true,
            None,
            Arc::clone(&restricted_state),
        )
        .await
        .unwrap(),
    )
    .await;

    let (non_utf8_parts, _) = Request::builder()
        .method(Method::GET)
        .version(http::Version::HTTP_2)
        .uri("https://example.com/items")
        .header(
            header::HOST,
            HeaderValue::from_bytes(b"example.com\xff").unwrap(),
        )
        .body(())
        .unwrap()
        .into_parts();
    assert_bad_host(
        dispatch_request(
            non_utf8_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            peer,
            None,
            true,
            None,
            Arc::clone(&restricted_state),
        )
        .await
        .unwrap(),
    )
    .await;

    let (ws_dup_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items")
        .header(header::HOST, "example.com")
        .header(header::HOST, "evil.test")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("sec-websocket-version", "13")
        .body(())
        .unwrap()
        .into_parts();
    let ws_dup_resp = dispatch_request(
        ws_dup_parts,
        RequestBodySource::Buffered(Bytes::new()),
        None,
        peer,
        None,
        false,
        None,
        Arc::clone(&restricted_state),
    )
    .await
    .unwrap();
    assert_eq!(ws_dup_resp.headers()[header::CONNECTION], "close");
    assert_bad_host(ws_dup_resp).await;

    assert!(rx.try_recv().is_err());

    let (h2_match_parts, _) = Request::builder()
        .method(Method::GET)
        .version(http::Version::HTTP_2)
        .uri("https://example.com/items")
        .header(header::HOST, "EXAMPLE.COM")
        .body(())
        .unwrap()
        .into_parts();
    let match_task = tokio::spawn(dispatch_request(
        h2_match_parts,
        RequestBodySource::Buffered(Bytes::new()),
        None,
        peer,
        None,
        true,
        None,
        Arc::clone(&restricted_state),
    ));
    let pending = rx
        .recv()
        .await
        .expect("matching :authority and Host must dispatch");
    pending
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    let match_resp = match_task.await.unwrap().unwrap();
    assert_eq!(match_resp.status(), StatusCode::OK);

    let (wildcard_tx, mut wildcard_rx) = mpsc::channel(16);
    let wildcard_state = Arc::new(ServerState::new(
        Arc::clone(&router),
        Arc::clone(&dispatcher),
        Arc::new(ServerConfig {
            allowed_hosts: Some(AllowedHostsOffloadConfig {
                allowed_hosts: vec!["*".to_string()],
                ..AllowedHostsOffloadConfig::default()
            }),
            ..ServerConfig::default()
        }),
        vec![wildcard_tx],
    ));
    let (wildcard_comma_parts, _) = Request::builder()
        .method(Method::GET)
        .uri("/items")
        .header(header::HOST, "evil.test,v1.api.example.com")
        .body(())
        .unwrap()
        .into_parts();
    assert_bad_host(
        dispatch_request(
            wildcard_comma_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            peer,
            None,
            false,
            None,
            wildcard_state,
        )
        .await
        .unwrap(),
    )
    .await;
    assert!(wildcard_rx.try_recv().is_err());

    let (open_tx, mut open_rx) = mpsc::channel(16);
    let open_state = Arc::new(ServerState::new(
        router,
        dispatcher,
        Arc::new(ServerConfig::default()),
        vec![open_tx],
    ));
    for req in [
        Request::builder()
            .method(Method::GET)
            .uri("/items")
            .header(header::HOST, "good.test")
            .header(header::HOST, "evil.test")
            .body(())
            .unwrap(),
        Request::builder()
            .method(Method::GET)
            .uri("/items")
            .header(header::HOST, "evil.test,good.test")
            .body(())
            .unwrap(),
    ] {
        let (parts, _) = req.into_parts();
        assert_bad_host(
            dispatch_request(
                parts,
                RequestBodySource::Buffered(Bytes::new()),
                None,
                peer,
                None,
                false,
                None,
                Arc::clone(&open_state),
            )
            .await
            .unwrap(),
        )
        .await;
    }
    assert!(open_rx.try_recv().is_err());
}

#[test]
fn server_state_text_request_logging_formats_key_value_not_literal_text() {
    use crate::access_log::{RequestLoggingOffloadConfig, StructuredLogContext};

    let cfg = ServerConfig {
        request_logging: Some(RequestLoggingOffloadConfig {
            enabled: true,
            request_fields: vec!["method".to_string(), "path".to_string()],
            response_fields: vec!["status".to_string()],
            format: Some("text".to_string()),
            ..RequestLoggingOffloadConfig::default()
        }),
        ..ServerConfig::default()
    };
    let router = Router::from_table(RouteTable::new()).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(4);
    let (tx, _rx) = mpsc::channel(4);
    let state = ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(cfg),
        vec![tx],
    );
    let logger = state.access_logger.as_ref().expect("access logger active");
    let formatted = logger.format_structured(&StructuredLogContext {
        method: "POST",
        path: "/orders",
        query: None,
        protocol: "HTTP/1.1",
        scheme: "https",
        host: "api.example.com",
        client_ip: "127.0.0.1",
        referer: "-",
        user_agent: "test",
        request_id: None,
        trace_context: None,
        request_headers: None,
        status: 201,
        response_bytes: 12,
        duration_micros: 200,
        response_headers: None,
    });
    assert_eq!(formatted, "method=POST path=/orders status=201");
}

#[tokio::test]
async fn static_mount_disk_spa_enforces_exclusions_accept_metadata_and_cache_options() {
    let root_dir = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();
    std::fs::write(root_dir.path().join("index.html"), "<html>Root SPA</html>").unwrap();
    std::fs::write(root_dir.path().join("module.wasm"), b"\0asm\x01\0\0\0").unwrap();
    std::fs::write(root_dir.path().join("module.wasm.gz"), b"compressed-wasm").unwrap();
    std::fs::create_dir_all(root_dir.path().join("assets")).unwrap();
    std::fs::write(
        root_dir.path().join("assets/app-12345678.js"),
        "console.log('ok');",
    )
    .unwrap();
    std::fs::write(
        root_dir.path().join("tauri.conf.json"),
        r#"{"productName":"secret"}"#,
    )
    .unwrap();
    std::fs::create_dir_all(root_dir.path().join(".vertebra")).unwrap();
    std::fs::write(
        root_dir.path().join(".vertebra/secret.json"),
        r#"{"token":"secret"}"#,
    )
    .unwrap();
    std::fs::write(app_dir.path().join("index.html"), "<html>App SPA</html>").unwrap();

    let ping_handler = handler_id("GET", "/app/api/ping");
    let mut table = RouteTable::new();
    table.insert("GET", "/app/api/ping");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let (collector_tx, mut collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(ServerConfig {
            static_mounts: vec![
                StaticMountConfig {
                    path_prefix: "/app".to_string(),
                    directories: vec![app_dir.path().to_string_lossy().into_owned()],
                    html_mode: true,
                    ..StaticMountConfig::default()
                },
                StaticMountConfig {
                    path_prefix: "/".to_string(),
                    directories: vec![root_dir.path().to_string_lossy().into_owned()],
                    html_mode: true,
                    exclude_prefixes: vec!["/api".to_string()],
                    precompressed: false,
                    immutable_max_age_secs: 7_200,
                    default_max_age_secs: 90,
                    ..StaticMountConfig::default()
                },
            ],
            ..ServerConfig::default()
        }),
        vec![collector_tx],
    ));

    for path in ["/", "/dashboard", "/dashboard/", "/apiv2/page"] {
        let req = Request::builder()
            .uri(path)
            .header(header::ACCEPT, "text/html")
            .body(Bytes::new())
            .unwrap();
        let resp = handle_buffered(req, Arc::clone(&state)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(
            read_http_body(resp).await.as_ref(),
            b"<html>Root SPA</html>"
        );
    }

    for (path, accept) in [
        ("/api/missing", Some("text/html")),
        ("/assets/missing.js", Some("text/html")),
        ("/dashboard", Some("application/json")),
        ("/dashboard", Some("*/*")),
        ("/tauri.conf.json", Some("text/html")),
        ("/.vertebra/secret.json", Some("text/html")),
    ] {
        let mut builder = Request::builder().uri(path);
        if let Some(accept_val) = accept {
            builder = builder.header(header::ACCEPT, accept_val);
        }
        let resp = handle_buffered(builder.body(Bytes::new()).unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{path} ({accept:?})");
    }

    let ping_req = Request::builder()
        .uri("/app/api/ping")
        .header(header::ACCEPT, "text/html")
        .body(Bytes::new())
        .unwrap();
    let ping_task = tokio::spawn(handle_buffered(ping_req, Arc::clone(&state)));
    let pending = collector_rx
        .recv()
        .await
        .expect("registered route under non-root SPA must bypass fallback");
    assert_eq!(pending.handler_id, ping_handler);
    pending
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"pong"),
        ))
        .unwrap();
    let ping_resp = ping_task.await.unwrap().unwrap();
    assert_eq!(ping_resp.status(), StatusCode::OK);
    assert_eq!(read_http_body(ping_resp).await.as_ref(), b"pong");

    let wasm_req = Request::builder()
        .uri("/module.wasm")
        .header(header::ACCEPT_ENCODING, "gzip, br")
        .body(Bytes::new())
        .unwrap();
    let wasm_resp = handle_buffered(wasm_req, Arc::clone(&state)).await.unwrap();
    assert_eq!(wasm_resp.status(), StatusCode::OK);
    assert_eq!(
        wasm_resp.headers()[header::CONTENT_TYPE],
        "application/wasm"
    );
    assert!(!wasm_resp.headers().contains_key(header::CONTENT_ENCODING));
    assert_eq!(
        wasm_resp.headers()[header::CACHE_CONTROL],
        "public, max-age=90"
    );
    assert_eq!(read_http_body(wasm_resp).await.as_ref(), b"\0asm\x01\0\0\0");

    let js_req = Request::builder()
        .uri("/assets/app-12345678.js")
        .body(Bytes::new())
        .unwrap();
    let js_resp = handle_buffered(js_req, Arc::clone(&state)).await.unwrap();
    assert_eq!(js_resp.status(), StatusCode::OK);
    assert_eq!(
        js_resp.headers()[header::CACHE_CONTROL],
        "public, max-age=7200, immutable"
    );
    assert!(collector_rx.try_recv().is_err());
}

#[tokio::test]
async fn static_mount_dynamic_shell_offload_serves_assets_and_delegates_shell_routes() {
    let dist_dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dist_dir.path().join("index.html"),
        "<html>Disk Shell</html>",
    )
    .unwrap();
    std::fs::create_dir_all(dist_dir.path().join("assets")).unwrap();
    std::fs::write(
        dist_dir.path().join("assets/app-12345678.js"),
        "export const ok = true;",
    )
    .unwrap();

    let root_handler = handler_id("GET", "/");
    let spa_handler = handler_id("GET", "/*spa_path");
    let mut table = RouteTable::new();
    table.insert("GET", "/");
    table.insert("GET", "/*spa_path");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let (collector_tx, mut collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(ServerConfig {
            static_mounts: vec![StaticMountConfig {
                path_prefix: "/".to_string(),
                directories: vec![dist_dir.path().to_string_lossy().into_owned()],
                html_mode: false,
                exclude_prefixes: vec!["/index.html".to_string(), "/api".to_string()],
                ..StaticMountConfig::default()
            }],
            ..ServerConfig::default()
        }),
        vec![collector_tx],
    ));

    let asset_req = Request::builder()
        .uri("/assets/app-12345678.js")
        .body(Bytes::new())
        .unwrap();
    let asset_resp = handle_buffered(asset_req, Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(asset_resp.status(), StatusCode::OK);
    assert_eq!(
        read_http_body(asset_resp).await.as_ref(),
        b"export const ok = true;"
    );
    assert!(
        collector_rx.try_recv().is_err(),
        "hashed asset must be served directly in Rust"
    );

    for (path, expected_handler, body) in [
        ("/", root_handler, b"dynamic-root".as_slice()),
        ("/index.html", spa_handler, b"dynamic-index".as_slice()),
        ("/dashboard", spa_handler, b"dynamic-dashboard".as_slice()),
    ] {
        let req = Request::builder()
            .uri(path)
            .header(header::ACCEPT, "text/html")
            .body(Bytes::new())
            .unwrap();
        let task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
        let pending = collector_rx
            .recv()
            .await
            .unwrap_or_else(|| panic!("{path} must dispatch to registered fallback route"));
        assert_eq!(pending.handler_id, expected_handler, "{path}");
        pending
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::copy_from_slice(body),
            ))
            .unwrap();
        let resp = task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(read_http_body(resp).await.as_ref(), body, "{path}");
    }
}

#[tokio::test]
async fn html_mode_mount_root_serves_index_when_only_other_method_is_registered() {
    let root_dir = tempfile::tempdir().unwrap();
    let app_dir = tempfile::tempdir().unwrap();
    std::fs::write(
        root_dir.path().join("index.html"),
        "<html>Root Index</html>",
    )
    .unwrap();
    std::fs::write(app_dir.path().join("index.html"), "<html>App Index</html>").unwrap();

    let post_root_handler = handler_id("POST", "/");
    let post_app_handler = handler_id("POST", "/app");
    let mut table = RouteTable::new();
    table.insert("POST", "/");
    table.insert("POST", "/app");
    table.insert("POST", "/app/api");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let (collector_tx, mut collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(ServerConfig {
            static_mounts: vec![
                StaticMountConfig {
                    path_prefix: "/app".to_string(),
                    directories: vec![app_dir.path().to_string_lossy().into_owned()],
                    html_mode: true,
                    ..StaticMountConfig::default()
                },
                StaticMountConfig {
                    path_prefix: "/".to_string(),
                    directories: vec![root_dir.path().to_string_lossy().into_owned()],
                    html_mode: true,
                    ..StaticMountConfig::default()
                },
            ],
            ..ServerConfig::default()
        }),
        vec![collector_tx],
    ));

    for (method, path, expected_body) in [
        (Method::GET, "/", b"<html>Root Index</html>".as_slice()),
        (Method::HEAD, "/", b"".as_slice()),
        (Method::GET, "/app", b"<html>App Index</html>".as_slice()),
        (Method::GET, "/app/", b"<html>App Index</html>".as_slice()),
        (Method::HEAD, "/app", b"".as_slice()),
    ] {
        let req = Request::builder()
            .method(method.clone())
            .uri(path)
            .body(Bytes::new())
            .unwrap();
        let resp = handle_buffered(req, Arc::clone(&state)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{method} {path}");
        assert_eq!(
            read_http_body(resp).await.as_ref(),
            expected_body,
            "{method} {path}"
        );
    }

    // Non-root sub-path registered for POST must still return 405 on GET, even with text/html.
    let sub_req = Request::builder()
        .method(Method::GET)
        .uri("/app/api")
        .header(header::ACCEPT, "text/html")
        .body(Bytes::new())
        .unwrap();
    let sub_resp = handle_buffered(sub_req, Arc::clone(&state)).await.unwrap();
    assert_eq!(sub_resp.status(), StatusCode::METHOD_NOT_ALLOWED);

    // POST requests at both mount roots continue dispatching to their registered handlers.
    for (path, expected_handler, reply_body) in [
        ("/", post_root_handler, b"posted-root".as_slice()),
        ("/app", post_app_handler, b"posted-app".as_slice()),
    ] {
        let req = Request::builder()
            .method(Method::POST)
            .uri(path)
            .body(Bytes::from_static(b"body"))
            .unwrap();
        let task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
        let pending = collector_rx
            .recv()
            .await
            .unwrap_or_else(|| panic!("POST {path} must dispatch to registered handler"));
        assert_eq!(pending.handler_id, expected_handler, "POST {path}");
        pending
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::copy_from_slice(reply_body),
            ))
            .unwrap();
        let resp = task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "POST {path}");
        assert_eq!(
            read_http_body(resp).await.as_ref(),
            reply_body,
            "POST {path}"
        );
    }
}

#[tokio::test]
async fn single_pass_proxy_headers_strip_untrusted_and_inject_trusted_xfcc() {
    use crate::tls::{IpCidr, ProxyHeadersOffloadConfig, TrustedProxyConfig};

    let make_state = |config: ServerConfig| {
        let mut table = RouteTable::new();
        table.insert("GET", "/whoami");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
        let (collector_tx, collector_rx) = mpsc::channel(16);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(config),
            vec![collector_tx],
        ));
        (state, collector_rx)
    };

    let collect_headers = |headers_mp: &Bytes| -> std::collections::HashMap<String, String> {
        iter_raw_headers(headers_mp)
            .map(|(k, v)| {
                (
                    String::from_utf8_lossy(k).to_ascii_lowercase(),
                    String::from_utf8_lossy(v).into_owned(),
                )
            })
            .collect()
    };

    let trusted_cidr = IpCidr::parse("10.0.0.0/8").unwrap();
    let trusted_peer: SocketAddr = "10.1.2.3:44321".parse().unwrap();
    let untrusted_peer: SocketAddr = "203.0.113.5:55555".parse().unwrap();

    // 1. Without proxy_headers: untrusted peer strips both identity and forwarding headers;
    //    trusted peer injects XFCC identity headers.
    let (state_no_ph, mut rx_no_ph) = make_state(ServerConfig {
        trusted_proxies: TrustedProxyConfig {
            trusted_cidrs: vec![trusted_cidr],
        },
        ..ServerConfig::default()
    });

    let untrusted_req = Request::builder()
        .uri("/whoami")
        .header("x-forwarded-for", "1.2.3.4")
        .header("x-forwarded-proto", "https")
        .header("x-vertebra-mtls-subject", "CN=spoofed")
        .header(
            "x-forwarded-client-cert",
            "Subject=\"CN=spoofed\";URI=spiffe://evil/ns/a;Hash=deadbeef",
        )
        .body(Bytes::new())
        .unwrap();
    let task = tokio::spawn(handle_buffered_with_peer(
        untrusted_req,
        untrusted_peer,
        Arc::clone(&state_no_ph),
    ));
    let pending = rx_no_ph.recv().await.unwrap();
    let hdrs = collect_headers(&pending.headers_mp);
    assert!(!hdrs.contains_key("x-forwarded-for"));
    assert!(!hdrs.contains_key("x-forwarded-proto"));
    assert!(!hdrs.contains_key("x-vertebra-mtls-subject"));
    assert!(!hdrs.contains_key("x-forwarded-client-cert"));
    assert_eq!(pending.peer_addr, Some(untrusted_peer));
    pending
        .reply
        .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
        .unwrap();
    assert_eq!(task.await.unwrap().unwrap().status(), StatusCode::OK);

    let trusted_req = Request::builder()
        .uri("/whoami")
        .header(
            "x-forwarded-client-cert",
            "Subject=\"CN=svc-a\";URI=spiffe://mesh/ns/prod/sa/a;Hash=abcd1234",
        )
        .body(Bytes::new())
        .unwrap();
    let task = tokio::spawn(handle_buffered_with_peer(
        trusted_req,
        trusted_peer,
        Arc::clone(&state_no_ph),
    ));
    let pending = rx_no_ph.recv().await.unwrap();
    let hdrs = collect_headers(&pending.headers_mp);
    assert_eq!(
        hdrs.get("x-vertebra-mtls-subject").map(String::as_str),
        Some("CN=svc-a")
    );
    assert_eq!(
        hdrs.get("x-client-ssl-san-uri").map(String::as_str),
        Some("spiffe://mesh/ns/prod/sa/a")
    );
    assert_eq!(
        hdrs.get("x-vertebra-mtls-sha256").map(String::as_str),
        Some("abcd1234")
    );
    pending
        .reply
        .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
        .unwrap();
    assert_eq!(task.await.unwrap().unwrap().status(), StatusCode::OK);

    // 2. With proxy_headers (wildcard forwarding, restricted identity): untrusted identity peer
    //    still has identity headers stripped while XFF resolves effective peer.
    let (state_ph, mut rx_ph) = make_state(ServerConfig {
        trusted_proxies: TrustedProxyConfig {
            trusted_cidrs: vec![trusted_cidr],
        },
        proxy_headers: Some(ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["*".to_owned()],
            trusted_proxy_hops: Some(1),
            strip_untrusted: true,
        }),
        ..ServerConfig::default()
    });

    let ph_req = Request::builder()
        .uri("/whoami")
        .header("x-forwarded-for", "198.51.100.42")
        .header("x-vertebra-mtls-subject", "CN=spoofed")
        .header("x-goog-iap-jwt-assertion", "spoofed.jwt")
        .body(Bytes::new())
        .unwrap();
    let task = tokio::spawn(handle_buffered_with_peer(
        ph_req,
        untrusted_peer,
        Arc::clone(&state_ph),
    ));
    let pending = rx_ph.recv().await.unwrap();
    let hdrs = collect_headers(&pending.headers_mp);
    assert!(!hdrs.contains_key("x-vertebra-mtls-subject"));
    assert!(!hdrs.contains_key("x-goog-iap-jwt-assertion"));
    assert_eq!(pending.peer_addr, Some("198.51.100.42:0".parse().unwrap()));
    pending
        .reply
        .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
        .unwrap();
    assert_eq!(task.await.unwrap().unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn validate_multipart_request_returns_exact_statuses_for_valid_and_invalid_uploads() {
    use crate::multipart::MultipartLimits;

    let mut table = RouteTable::new();
    table.insert("POST", "/upload");
    let router = Router::from_table(table).unwrap();
    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let (collector_tx, mut collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(ServerConfig {
            multipart_limits: MultipartLimits {
                max_fields: 4,
                max_file_size: 8,
                max_total_size: 256,
            },
            ..ServerConfig::default()
        }),
        vec![collector_tx],
    ));

    let boundary = "----VertebraMultipartBoundary";
    let ct = format!("multipart/form-data; boundary={boundary}");
    let make_body = |payload: &str| {
        Bytes::from(format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\
             Content-Type: text/plain\r\n\r\n\
             {payload}\r\n\
             --{boundary}--\r\n"
        ))
    };

    // Valid upload -> reaches worker -> 200
    let valid_req = Request::builder()
        .method(Method::POST)
        .uri("/upload")
        .header(header::CONTENT_TYPE, &ct)
        .body(make_body("12345678"))
        .unwrap();
    let task = tokio::spawn(handle_buffered(valid_req, Arc::clone(&state)));
    let pending = collector_rx.recv().await.unwrap();
    pending
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    let resp = task.await.unwrap().unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Oversized file (> 8 bytes) -> 413
    let oversized_file_req = Request::builder()
        .method(Method::POST)
        .uri("/upload")
        .header(header::CONTENT_TYPE, &ct)
        .body(make_body("123456789"))
        .unwrap();
    let resp = handle_buffered(oversized_file_req, Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Oversized total (> 256 bytes) -> 413
    let oversized_total_req = Request::builder()
        .method(Method::POST)
        .uri("/upload")
        .header(header::CONTENT_TYPE, &ct)
        .body(Bytes::from(vec![b'x'; 300]))
        .unwrap();
    let resp = handle_buffered(oversized_total_req, Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Missing boundary -> 400
    let bad_boundary_req = Request::builder()
        .method(Method::POST)
        .uri("/upload")
        .header(header::CONTENT_TYPE, "multipart/form-data")
        .body(make_body("ok"))
        .unwrap();
    let resp = handle_buffered(bad_boundary_req, Arc::clone(&state))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(collector_rx.try_recv().is_err());
}

#[tokio::test]
async fn build_response_with_offloads_preserves_inline_frame_receiver_without_channel() {
    use std::collections::VecDeque;

    let mut frames = VecDeque::new();
    frames.push_back(hyper::body::Frame::data(Bytes::from_static(b"chunk-a")));
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    frames.push_back(hyper::body::Frame::trailers(trailers));

    let pending = PendingResponse {
        status: 200,
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        stream_rx: Some(FrameReceiver::from_frames(frames)),
    };
    let resp = build_response(pending);
    assert_eq!(resp.status(), StatusCode::OK);
    let collected = resp.into_body().collect().await.unwrap();
    assert_eq!(
        collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert_eq!(collected.to_bytes(), Bytes::from_static(b"chunk-a"));
}

#[tokio::test]
async fn half_open_circuit_does_not_wedge_on_404_405_sse_ws_or_cancelled_requests() {
    use crate::backpressure::{CircuitBreakerConfig, CircuitState};

    let mut table = RouteTable::new();
    table.insert("GET", "/ok");
    let router = Router::from_table(table).unwrap();
    let (mut dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    dispatcher = dispatcher.with_backpressure(BackpressureConfig {
        max_in_flight: 8,
        max_queue_depth: 4,
        max_queue_time: Duration::from_millis(50),
        circuit_breaker: CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            min_samples: 4,
            window: Duration::from_millis(200),
            half_open_probe_count: 2,
        },
        ..BackpressureConfig::default()
    });
    let cfg = ServerConfig {
        enable_public_realtime: true,
        ..ServerConfig::default()
    };
    let (collector_tx, mut collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(router),
        Arc::new(dispatcher),
        Arc::new(cfg),
        vec![collector_tx],
    ));
    let bp = state
        .dispatcher
        .backpressure()
        .expect("backpressure configured");

    // Trip the circuit open, then advance past cooldown into HalfOpen.
    for _ in 0..4 {
        bp.record_failure();
    }
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Open);
    bp.advance_circuit_clock_for_test(Duration::from_millis(220));
    assert_eq!(bp.snapshot().circuit_state, CircuitState::HalfOpen);

    // Paths that acquire a permit without recording a routed outcome must refund their probes.
    for _ in 0..4 {
        let not_found = handle_buffered(
            Request::get("/missing").body(Bytes::new()).unwrap(),
            Arc::clone(&state),
        )
        .await
        .unwrap();
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        let method_not_allowed = handle_buffered(
            Request::post("/ok").body(Bytes::new()).unwrap(),
            Arc::clone(&state),
        )
        .await
        .unwrap();
        assert_eq!(method_not_allowed.status(), StatusCode::METHOD_NOT_ALLOWED);

        let sse = handle_buffered(
            Request::get("/__vertebra/sse/news")
                .body(Bytes::new())
                .unwrap(),
            Arc::clone(&state),
        )
        .await
        .unwrap();
        assert_eq!(sse.status(), StatusCode::OK);
        drop(sse);

        let ws_upgrade_no_socket = handle_buffered(
            Request::get("/__vertebra/ws/chat")
                .header(header::UPGRADE, "websocket")
                .header(header::CONNECTION, "Upgrade")
                .header(header::SEC_WEBSOCKET_VERSION, "13")
                .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
                .body(Bytes::new())
                .unwrap(),
            Arc::clone(&state),
        )
        .await
        .unwrap();
        assert_eq!(ws_upgrade_no_socket.status(), StatusCode::UPGRADE_REQUIRED);
    }

    // Cancelled routed requests dropped while awaiting a worker reply must also refund probes.
    for _ in 0..3 {
        let task = tokio::spawn(handle_buffered(
            Request::get("/ok").body(Bytes::new()).unwrap(),
            Arc::clone(&state),
        ));
        let pending = collector_rx.recv().await.expect("routed pending request");
        task.abort();
        let _ = task.await;
        drop(pending);
    }

    assert_eq!(bp.snapshot().circuit_state, CircuitState::HalfOpen);

    // Two routed 200 responses must now be admitted and close the circuit cleanly.
    for _ in 0..2 {
        let task = tokio::spawn(handle_buffered(
            Request::get("/ok").body(Bytes::new()).unwrap(),
            Arc::clone(&state),
        ));
        let pending = collector_rx.recv().await.expect("probe reached worker");
        pending
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::from_static(b"ok"),
            ))
            .unwrap();
        let resp = task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    assert_eq!(bp.snapshot().circuit_state, CircuitState::Closed);
}

#[tokio::test]
async fn realtime_and_asgi_ws_return_429_when_circuit_is_open() {
    use crate::asgi_ws::handle_asgi_websocket_upgrade;
    use crate::backpressure::{CircuitBreakerConfig, CircuitState};
    use crate::config::RealtimeMountConfig;
    use crate::realtime::{GrantStore, LocalGrantTable, RealtimeIngress, handle_realtime_upgrade};

    let mut table = RouteTable::new();
    table.insert("GET", "/ws/echo");
    let router = Router::from_table(table).unwrap();
    let (mut dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    dispatcher = dispatcher.with_backpressure(BackpressureConfig {
        circuit_breaker: CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            min_samples: 2,
            window: Duration::from_secs(10),
            half_open_probe_count: 1,
        },
        ..BackpressureConfig::default()
    });
    let rt_cfg = RealtimeMountConfig {
        path_prefix: "/rt".to_owned(),
        socket_credentials: true,
        allow_insecure_loopback: true,
        ..RealtimeMountConfig::default()
    };
    let realtime = Arc::new(RealtimeIngress::new(
        std::slice::from_ref(&rt_cfg),
        Arc::new(GrantStore::Local(LocalGrantTable::new(8))),
    ));
    let cfg = ServerConfig {
        realtime_mounts: vec![rt_cfg],
        ..ServerConfig::default()
    };
    let (collector_tx, _collector_rx) = mpsc::channel(4);
    let state = Arc::new(
        ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(cfg),
            vec![collector_tx],
        )
        .with_realtime(realtime),
    );
    let bp = state
        .dispatcher
        .backpressure()
        .expect("backpressure configured");
    bp.record_failure();
    bp.record_failure();
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Open);

    let mut rt_req = Request::get("/rt/demo")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .header(header::AUTHORIZATION, "Bearer demo-token")
        .body(Bytes::new())
        .unwrap();
    let rt_upgrade = hyper::upgrade::on(&mut rt_req);
    let (rt_parts, _) = rt_req.into_parts();
    let rt_mount = state
        .realtime
        .as_ref()
        .and_then(|rt| rt.match_mount("/rt/demo"))
        .expect("realtime mount matched")
        .0;
    let rt_resp = handle_realtime_upgrade(
        &rt_parts,
        Some(rt_upgrade),
        std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
        false,
        rt_mount,
        "demo",
        &state,
    )
    .await;
    assert_eq!(rt_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(rt_resp.headers()[header::RETRY_AFTER], "1");

    let mut asgi_req = Request::get("/ws/echo")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .body(Bytes::new())
        .unwrap();
    let asgi_upgrade = hyper::upgrade::on(&mut asgi_req);
    let (asgi_parts, _) = asgi_req.into_parts();
    let asgi_resp = handle_asgi_websocket_upgrade(
        &asgi_parts,
        Some(asgi_upgrade),
        SocketAddr::from((Ipv4Addr::LOCALHOST, 12345)),
        false,
        false,
        &state,
    )
    .await;
    assert_eq!(asgi_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(asgi_resp.headers()[header::RETRY_AFTER], "1");

    // HalfOpen worker failure in ASGI WS reopens the circuit; cancelled handshake refunds probe.
    bp.advance_circuit_clock_for_test(Duration::from_secs(11));
    assert_eq!(bp.snapshot().circuit_state, CircuitState::HalfOpen);

    let mut asgi_fail_req = Request::get("/ws/echo")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .body(Bytes::new())
        .unwrap();
    let asgi_fail_upgrade = hyper::upgrade::on(&mut asgi_fail_req);
    let (asgi_fail_parts, _) = asgi_fail_req.into_parts();
    // Direct dispatcher has no worker draining batch_rx -> Unavailable -> records failure -> Open.
    drop(_batch_rx);
    let fail_resp = handle_asgi_websocket_upgrade(
        &asgi_fail_parts,
        Some(asgi_fail_upgrade),
        SocketAddr::from((Ipv4Addr::LOCALHOST, 12345)),
        false,
        false,
        &state,
    )
    .await;
    assert_eq!(fail_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Open);
}

#[tokio::test]
async fn repeated_slash_path_normalization_enforces_ingress_policies_and_mcp_boundaries() {
    use crate::compression::{CompressionBackend, CompressionOffloadConfig};
    use crate::config::AllowedHostsOffloadConfig;
    use crate::jwks::JwksConfig;
    use crate::tls::{IpCidr, TrustedProxyConfig};

    // 1. AllowedHosts exclude_paths, JWKS protected_prefixes, and static mount exclusions
    // must match collapsed repeated-slash paths consistently with the router.
    let mut table = RouteTable::new();
    table.insert("GET", "/healthz");
    table.insert("GET", "/api/secret");
    table.insert("POST", "/mcp");
    table.insert("POST", "/mcp-other");

    let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    let (collector_tx, mut collector_rx) = mpsc::channel(16);
    let state = Arc::new(ServerState::new(
        Arc::new(Router::from_table(table).unwrap()),
        Arc::new(dispatcher),
        Arc::new(ServerConfig {
            allowed_hosts: Some(AllowedHostsOffloadConfig {
                allowed_hosts: vec!["good.example".to_string()],
                exclude_paths: vec!["/healthz".to_string()],
                www_redirect: false,
                redirect_domains: Vec::new(),
            }),
            jwks: Some(JwksConfig {
                static_jwks_json: Some(
                    r#"{"keys":[{"kty":"oct","k":"c2VjcmV0LWtleS1mb3ItdGVzdC1vbmx5LTAxMjM0NTY3ODk","alg":"HS256","use":"sig","kid":"k1"}]}"#
                        .to_string(),
                ),
                algorithms: vec!["HS256".to_string()],
                protected_prefixes: vec!["/api".to_string()],
                required: true,
                ..JwksConfig::default()
            }),
            zpages: ZPagesConfig {
                enabled: true,
                bearer_token: None,
            },
            trusted_proxies: TrustedProxyConfig {
                trusted_cidrs: vec![IpCidr::parse("10.0.0.0/8").unwrap()],
            },
            ..ServerConfig::default()
        }),
        vec![collector_tx],
    ));

    // `//api/secret` must NOT bypass JWKS verification.
    let jwks_bypass = handle_buffered(
        Request::get("//api/secret")
            .header(header::HOST, "good.example")
            .body(Bytes::new())
            .unwrap(),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(jwks_bypass.status(), StatusCode::UNAUTHORIZED);

    // `//taskz` with `X-Real-IP` must be denied even on loopback bind when unauthenticated.
    let zpages_x_real_ip = handle_buffered_with_peer(
        Request::get("//taskz")
            .header(header::HOST, "good.example")
            .header("x-real-ip", "203.0.113.42")
            .body(Bytes::new())
            .unwrap(),
        SocketAddr::from((Ipv4Addr::LOCALHOST, 5555)),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(zpages_x_real_ip.status(), StatusCode::UNAUTHORIZED);

    // `X-Forwarded-For` from untrusted peer gets stripped before zpages runs, yet pre-strip
    // `had_forwarded_header` still blocks unauthenticated loopback access.
    let zpages_stripped_xff = handle_buffered_with_peer(
        Request::get("/taskz")
            .header(header::HOST, "good.example")
            .header("x-forwarded-for", "203.0.113.7")
            .body(Bytes::new())
            .unwrap(),
        SocketAddr::from((Ipv4Addr::LOCALHOST, 5556)),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(zpages_stripped_xff.status(), StatusCode::UNAUTHORIZED);

    // Conflicting duplicate Content-Type returns 400 Bad Request before routing.
    let bad_ct = handle_buffered(
        Request::post("/mcp")
            .header(header::HOST, "good.example")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_TYPE, "multipart/form-data; boundary=abc")
            .body(Bytes::from_static(b"{}"))
            .unwrap(),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(bad_ct.status(), StatusCode::BAD_REQUEST);

    // Conflicting duplicate Content-Encoding returns 415 Unsupported Media Type.
    let bad_ce = handle_buffered(
        Request::post("/mcp")
            .header(header::HOST, "good.example")
            .header(header::CONTENT_ENCODING, "gzip")
            .header(header::CONTENT_ENCODING, "br")
            .body(Bytes::from_static(b"data"))
            .unwrap(),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(bad_ce.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // `/mcp-other` must NOT match `/mcp` segment boundary, while `//mcp` MUST.
    let mcp_other_task = tokio::spawn(handle_buffered(
        Request::post("/mcp-other")
            .header(header::HOST, "good.example")
            .header("x-mcp-method", "spoofed")
            .body(Bytes::from_static(
                br#"{"method":"tools/call","params":{"name":"search"}}"#,
            ))
            .unwrap(),
        Arc::clone(&state),
    ));
    let pending_other = collector_rx.recv().await.expect("routed /mcp-other");
    let other_hdrs: Vec<(String, String)> = iter_raw_headers(&pending_other.headers_mp)
        .map(|(k, v)| {
            (
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            )
        })
        .collect();
    assert!(
        other_hdrs
            .iter()
            .any(|(k, v)| k == "x-mcp-method" && v == "spoofed"),
        "/mcp-other should not be treated as /mcp"
    );
    pending_other
        .reply
        .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
        .unwrap();
    let _ = mcp_other_task.await.unwrap().unwrap();

    let mcp_norm_task = tokio::spawn(handle_buffered(
        Request::post("//mcp")
            .header(header::HOST, "good.example")
            .header("x-mcp-method", "spoofed")
            .body(Bytes::from_static(
                br#"{"method":"tools/call","params":{"name":"search"}}"#,
            ))
            .unwrap(),
        Arc::clone(&state),
    ));
    let pending_mcp = collector_rx.recv().await.expect("routed //mcp");
    let mcp_hdrs: Vec<(String, String)> = iter_raw_headers(&pending_mcp.headers_mp)
        .map(|(k, v)| {
            (
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            )
        })
        .collect();
    assert!(
        mcp_hdrs
            .iter()
            .any(|(k, v)| k == "x-mcp-method" && v == "tools/call")
    );
    assert!(
        mcp_hdrs
            .iter()
            .any(|(k, v)| k == "x-mcp-name" && v == "search")
    );
    pending_mcp
        .reply
        .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
        .unwrap();
    let _ = mcp_norm_task.await.unwrap().unwrap();

    // Compression exclusion normalizes repeated and trailing slashes.
    let comp = CompressionOffloadConfig {
        backend: CompressionBackend::Gzip,
        minimum_size: 16,
        excluded_paths: vec!["/raw".to_string()],
        exclude_patterns: vec!["/metrics/".to_string()],
        ..CompressionOffloadConfig::default()
    };
    assert!(comp.is_path_excluded("//raw/"));
    assert!(comp.is_path_excluded("//metrics"));
    assert!(comp.is_path_excluded("//metrics/cpu"));
    assert!(!comp.is_path_excluded("/metrics-other"));

    // Streaming MCP observability parser handles objects, non-strings, arrays, and bad JSON.
    let valid_mcp = extract_mcp_observability_headers(
        br#"{"jsonrpc":"2.0","method":"tools/call","params":{"name":"lookup","nested":[1,{"a":true}]}}"#,
    )
    .expect("valid json");
    assert_eq!(valid_mcp.mcp_method.as_deref(), Some("tools/call"));
    assert_eq!(valid_mcp.mcp_name.as_deref(), Some("lookup"));

    let non_string_mcp =
        extract_mcp_observability_headers(br#"{"method":123,"params":[1,2,3]}"#).unwrap();
    assert_eq!(non_string_mcp, McpObservabilityHeaders::default());
    assert_eq!(
        extract_mcp_observability_headers(br#"[1,2]"#),
        Some(McpObservabilityHeaders::default())
    );
    assert_eq!(extract_mcp_observability_headers(b"{invalid"), None);
}

#[tokio::test]
async fn cross_origin_isolation_applies_on_repeated_slash_frontend_paths() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
    std::fs::write(
        directory.path().join("worker.js"),
        "self.onmessage = () => {};",
    )
    .unwrap();

    // Both frontend_assets fallback and static_mounts must apply COOP/COEP/CORP on `//site/...`.
    let fallback_state = isolation_state(
        ServerConfig {
            frontend_asset_dir: Some(directory.path().to_string_lossy().into_owned()),
            cross_origin_isolation: CrossOriginIsolationPolicy {
                mode: CrossOriginIsolationMode::RequireCorp,
                frontend_prefix: "/site".into(),
                worker_paths: vec!["/site/worker.js".into()],
                shared_asset_prefixes: Vec::new(),
            },
            ..ServerConfig::default()
        },
        &[],
    );
    let mount_state = isolation_state(
        ServerConfig {
            cross_origin_isolation: CrossOriginIsolationPolicy {
                mode: CrossOriginIsolationMode::RequireCorp,
                frontend_prefix: "/site".into(),
                worker_paths: vec!["/site/worker.js".into()],
                shared_asset_prefixes: Vec::new(),
            },
            static_mounts: vec![StaticMountConfig {
                path_prefix: "/site".into(),
                directories: vec![directory.path().to_string_lossy().into_owned()],
                html_mode: true,
                ..StaticMountConfig::default()
            }],
            ..ServerConfig::default()
        },
        &[],
    );

    for state in [&fallback_state, &mount_state] {
        let doc_req = Request::get("//site/index.html")
            .header(header::ACCEPT, "text/html")
            .body(Bytes::new())
            .unwrap();
        let doc_resp = handle_buffered(doc_req, Arc::clone(state)).await.unwrap();
        assert_eq!(doc_resp.status(), StatusCode::OK);
        assert_eq!(
            doc_resp.headers()["cross-origin-opener-policy"],
            "same-origin"
        );
        assert_eq!(
            doc_resp.headers()["cross-origin-embedder-policy"],
            "require-corp"
        );
        assert_eq!(
            doc_resp.headers()["cross-origin-resource-policy"],
            "same-origin"
        );

        let worker_req = Request::get("//site//worker.js")
            .header("sec-fetch-dest", "empty")
            .body(Bytes::new())
            .unwrap();
        let worker_resp = handle_buffered(worker_req, Arc::clone(state))
            .await
            .unwrap();
        assert_eq!(worker_resp.status(), StatusCode::OK);
        assert_eq!(
            worker_resp.headers()["cross-origin-embedder-policy"],
            "require-corp"
        );
        assert_eq!(
            worker_resp.headers()["cross-origin-resource-policy"],
            "same-origin"
        );
    }
}

#[tokio::test]
async fn websocket_upgrade_handlers_normalize_slashes_for_backpressure_priority_routes() {
    use crate::asgi_ws::handle_asgi_websocket_upgrade;
    use crate::config::RealtimeMountConfig;
    use crate::realtime::{GrantStore, LocalGrantTable, RealtimeIngress, handle_realtime_upgrade};

    let mut table = RouteTable::new();
    table.insert("GET", "/ws/priority");
    let router = Router::from_table(table).unwrap();
    let (mut dispatcher, _batch_rx) = Dispatcher::new_direct(16);
    dispatcher = dispatcher.with_backpressure(BackpressureConfig {
        max_in_flight: 1,
        max_queue_depth: 0,
        priority_routes: vec![
            "/rt/priority".to_owned(),
            "/ws/priority".to_owned(),
            "/__vertebra/ws/priority".to_owned(),
        ],
        ..BackpressureConfig::default()
    });
    let rt_cfg = RealtimeMountConfig {
        path_prefix: "/rt".to_owned(),
        socket_credentials: true,
        allow_insecure_loopback: true,
        ..RealtimeMountConfig::default()
    };
    let realtime = Arc::new(RealtimeIngress::new(
        std::slice::from_ref(&rt_cfg),
        Arc::new(GrantStore::Local(LocalGrantTable::new(8))),
    ));
    let cfg = ServerConfig {
        enable_public_realtime: true,
        realtime_mounts: vec![rt_cfg],
        ..ServerConfig::default()
    };
    let (collector_tx, _collector_rx) = mpsc::channel(4);
    let state = Arc::new(
        ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(cfg),
            vec![collector_tx],
        )
        .with_realtime(realtime),
    );
    let bp = state
        .dispatcher
        .backpressure()
        .expect("backpressure configured");
    let _held = bp.try_acquire().await.expect("saturate single unary slot");
    // Drop receiver so admitted dispatches fail with Unavailable (503) instead of waiting,
    // while non-priority admission shedding hits Saturated immediately with Retry-After.
    drop(_batch_rx);

    let mut rt_req = Request::get("//rt//priority")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .header(header::AUTHORIZATION, "Bearer demo-token")
        .body(Bytes::new())
        .unwrap();
    let rt_upgrade = hyper::upgrade::on(&mut rt_req);
    let (rt_parts, _) = rt_req.into_parts();
    let rt_mount = state
        .realtime
        .as_ref()
        .and_then(|rt| rt.match_mount("/rt/priority"))
        .expect("realtime mount matched")
        .0;
    let rt_resp = handle_realtime_upgrade(
        &rt_parts,
        Some(rt_upgrade),
        std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
        false,
        rt_mount,
        "priority",
        &state,
    )
    .await;
    assert!(
        rt_resp.headers().get(header::RETRY_AFTER).is_none(),
        "collapsed //rt//priority must bypass backpressure shedding"
    );

    let mut asgi_req = Request::get("//ws//priority")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .body(Bytes::new())
        .unwrap();
    let asgi_upgrade = hyper::upgrade::on(&mut asgi_req);
    let (asgi_parts, _) = asgi_req.into_parts();
    let asgi_resp = handle_asgi_websocket_upgrade(
        &asgi_parts,
        Some(asgi_upgrade),
        SocketAddr::from((Ipv4Addr::LOCALHOST, 12345)),
        false,
        false,
        &state,
    )
    .await;
    assert!(
        asgi_resp.headers().get(header::RETRY_AFTER).is_none(),
        "collapsed //ws//priority must bypass backpressure shedding"
    );

    let mut pubsub_req = Request::get("//__vertebra//ws//priority")
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .body(Bytes::new())
        .unwrap();
    let pubsub_upgrade = hyper::upgrade::on(&mut pubsub_req);
    let (pubsub_parts, _) = pubsub_req.into_parts();
    let ws_mount =
        super::ws_upgrade::match_ws_mount("/__vertebra/ws/priority", &state).expect("ws mount");
    let pubsub_resp = super::ws_upgrade::handle_ws_upgrade(
        &pubsub_parts,
        Some(pubsub_upgrade),
        ws_mount,
        false,
        Some(bp),
        &state,
    )
    .await;
    assert_eq!(pubsub_resp.status(), StatusCode::SWITCHING_PROTOCOLS);
}

#[tokio::test]
async fn response_body_variants_unsync_boxed_drop_guard_and_unary_413() {
    use std::cell::Cell;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    use crate::backpressure::{
        BackpressureConfig, BackpressureController, CircuitBreakerConfig, CircuitState,
    };
    use crate::body::{
        BoxError, PermitGuardBody, ResponseBody, boxed_body, full_body, stream_body,
    };
    use http_body_util::BodyExt;
    use hyper::body::{Body, Frame};
    use tokio::sync::mpsc;

    struct UnsyncChunkBody {
        chunks: Vec<Result<Frame<Bytes>, BoxError>>,
        polled: Cell<usize>,
    }

    impl Body for UnsyncChunkBody {
        type Data = Bytes;
        type Error = BoxError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            self.polled.set(self.polled.get() + 1);
            if self.chunks.is_empty() {
                Poll::Ready(None)
            } else {
                Poll::Ready(Some(self.chunks.remove(0)))
            }
        }
    }

    let full = full_body(Bytes::from_static(b"unary"));
    assert!(matches!(full, ResponseBody::Full(_)));
    assert_eq!(
        full.collect().await.unwrap().to_bytes(),
        Bytes::from_static(b"unary")
    );

    let (tx, rx) = mpsc::channel(2);
    tx.send(Ok(Frame::data(Bytes::from_static(b"part1"))))
        .await
        .unwrap();
    tx.send(Ok(Frame::data(Bytes::from_static(b"part2"))))
        .await
        .unwrap();
    drop(tx);
    let stream = stream_body(rx);
    assert!(matches!(stream, ResponseBody::Stream(_)));
    assert_eq!(
        stream.collect().await.unwrap().to_bytes(),
        Bytes::from_static(b"part1part2")
    );

    let dropped = Arc::new(AtomicBool::new(false));
    let dropped_flag = Arc::clone(&dropped);
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    let unsync = UnsyncChunkBody {
        chunks: vec![
            Ok(Frame::data(Bytes::from_static(b"boxed"))),
            Ok(Frame::trailers(trailers)),
        ],
        polled: Cell::new(0),
    };
    let guarded = boxed_body(unsync).with_drop_guard(move || {
        dropped_flag.store(true, Ordering::Release);
    });
    assert!(matches!(guarded, ResponseBody::Boxed(_)));
    let collected = guarded.collect().await.unwrap();
    assert!(dropped.load(Ordering::Acquire));
    assert_eq!(
        collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .unwrap(),
        "0"
    );
    assert_eq!(collected.to_bytes(), Bytes::from_static(b"boxed"));

    let mut dup_grpc_headers = http::HeaderMap::new();
    dup_grpc_headers.append("grpc-status", HeaderValue::from_static("0"));
    dup_grpc_headers.append("grpc-status", HeaderValue::from_static("13"));
    assert!(PermitGuardBody::has_nonzero_grpc_status(&dup_grpc_headers));

    let bp = Arc::new(BackpressureController::new(BackpressureConfig {
        max_in_flight: 4,
        max_queue_depth: 0,
        circuit_breaker: CircuitBreakerConfig {
            failure_rate_threshold: 0.5,
            min_samples: 3,
            window: Duration::from_secs(10),
            half_open_probe_count: 1,
        },
        ..BackpressureConfig::default()
    }));

    // Dropping an unconsumed PermitGuardBody releases the permit without recording success/failure.
    let p_drop = bp.try_acquire_owned_for_path("/svc/rpc").await.unwrap();
    assert_eq!(bp.snapshot().in_flight, 1);
    let dropped_body = PermitGuardBody::new(
        boxed_body(UnsyncChunkBody {
            chunks: vec![Ok(Frame::data(Bytes::from_static(b"never-polled")))],
            polled: Cell::new(0),
        }),
        p_drop,
        false,
    );
    drop(dropped_body);
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Closed);

    // Dropping PermitGuardBody immediately after receiving grpc-status: 0 trailers (Hyper H2
    // PipeToSendStream behavior without polling None) records success.
    let p_trailer_ok = bp.try_acquire_owned_for_path("/svc/rpc").await.unwrap();
    let mut ok_trailers = http::HeaderMap::new();
    ok_trailers.insert("grpc-status", HeaderValue::from_static("0"));
    let mut trailer_ok_body = PermitGuardBody::new(
        boxed_body(UnsyncChunkBody {
            chunks: vec![
                Ok(Frame::trailers(ok_trailers)),
                Ok(Frame::data(Bytes::from_static(b"unpolled"))),
            ],
            polled: Cell::new(0),
        }),
        p_trailer_ok,
        false,
    );
    let first_frame = trailer_ok_body.frame().await.unwrap().unwrap();
    assert!(first_frame.is_trailers());
    drop(trailer_ok_body);
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Closed);

    let p1 = bp.try_acquire_owned_for_path("/svc/rpc").await.unwrap();
    assert_eq!(bp.snapshot().in_flight, 1);
    let mut fail_trailers = http::HeaderMap::new();
    fail_trailers.insert("grpc-status", HeaderValue::from_static("13"));
    let fail_body = PermitGuardBody::new(
        boxed_body(UnsyncChunkBody {
            chunks: vec![Ok(Frame::trailers(fail_trailers))],
            polled: Cell::new(0),
        }),
        p1,
        false,
    );
    let _ = fail_body.collect().await.unwrap();
    assert_eq!(bp.snapshot().in_flight, 0);

    let p2 = bp.try_acquire_owned_for_path("/svc/rpc").await.unwrap();
    let err_body = PermitGuardBody::new(
        boxed_body(UnsyncChunkBody {
            chunks: vec![Err("boom".into())],
            polled: Cell::new(0),
        }),
        p2,
        false,
    );
    assert!(err_body.collect().await.is_err());
    assert_eq!(bp.snapshot().in_flight, 0);
    assert_eq!(bp.snapshot().circuit_state, CircuitState::Open);

    let mut rt = RouteTable::new();
    rt.insert("POST", "/unary");
    let router = Arc::new(Router::from_table(rt).unwrap());
    let (tx, _rx) = mpsc::channel(4);
    let (dispatcher_raw, _batch_rx) = Dispatcher::new_direct(4);
    let dispatcher = Arc::new(dispatcher_raw);
    let mut cfg = ServerConfig::default();
    cfg.payload_limits.max_body_size = 16;
    let state = Arc::new(ServerState::new(
        router,
        dispatcher,
        Arc::new(cfg),
        vec![tx],
    ));
    let req = Request::builder()
        .method(Method::POST)
        .uri("/unary")
        .header(header::CONTENT_LENGTH, "32")
        .body(Bytes::from(vec![b'a'; 32]))
        .unwrap();
    let resp = handle_buffered(req, state).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}
