//! Integration tests for the HMR control endpoints.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use vertebra_http::{
    config::ServerConfig,
    dispatcher::Dispatcher,
    hmr::HmrState,
    routing::{RouteTable, Router},
    server::{self, ServerState},
};

fn http_client() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

async fn spawn_hmr_server(dev_mode: bool) -> (std::net::SocketAddr, oneshot::Sender<()>) {
    spawn_hmr_server_with_state(dev_mode, HmrState::default()).await
}

async fn spawn_hmr_server_with_state(
    dev_mode: bool,
    hmr: HmrState,
) -> (std::net::SocketAddr, oneshot::Sender<()>) {
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher, _direct_rx) = Dispatcher::new_direct(4);
    let dispatcher = Arc::new(dispatcher);
    let (collector_tx, _collector_rx) = tokio::sync::mpsc::channel(4);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let config = Arc::new(ServerConfig {
        bind: addr,
        dev_mode,
        ..ServerConfig::default()
    });

    let mut state = ServerState::new(router, dispatcher, config, vec![collector_tx]);
    state.hmr = Arc::new(hmr);
    tokio::spawn(async move {
        server::run_with_listener_state(listener, state, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    (addr, shutdown_tx)
}

#[tokio::test]
async fn test_hmr_status_endpoint_reports_state() {
    let (addr, _shutdown) = spawn_hmr_server(true).await;
    let client = http_client();

    let response = client
        .get(format!("http://{addr}/__vertebra/hmr"))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["ok"], true);
    assert_eq!(body["event"], "vertebra:types-changed");
    assert_eq!(body["generation"], 0);
    assert_eq!(body["connected_clients"], 0);
    assert_eq!(body["websocket"], true);
}

#[tokio::test]
async fn test_hmr_signal_endpoint_advances_generation() {
    let (addr, _shutdown) = spawn_hmr_server(true).await;
    let client = http_client();

    let response = client
        .post(format!("http://{addr}/__vertebra/hmr/signal"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);

    let status: Value = client
        .get(format!("http://{addr}/__vertebra/hmr"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["generation"], 1);
}

#[tokio::test]
async fn test_hmr_websocket_receives_signal_events() {
    let (addr, _shutdown) = spawn_hmr_server(true).await;
    let (mut websocket, _) = connect_async(format!("ws://{addr}/__vertebra/hmr"))
        .await
        .unwrap();

    let client = http_client();
    let response = client
        .post(format!("http://{addr}/__vertebra/hmr/signal"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);

    let next = timeout(Duration::from_secs(2), websocket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let payload: Value = serde_json::from_str(next.to_text().unwrap()).unwrap();
    assert_eq!(payload["event"], "vertebra:types-changed");
    assert_eq!(payload["generation"], 1);
}

#[tokio::test]
async fn test_hmr_endpoints_are_disabled_outside_dev_mode() {
    let (addr, _shutdown) = spawn_hmr_server(false).await;
    let client = http_client();

    let response = client
        .get(format!("http://{addr}/__vertebra/hmr"))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_hmr_signal_reaches_every_websocket_in_order() {
    let (addr, _shutdown) = spawn_hmr_server(true).await;
    let url = format!("ws://{addr}/__vertebra/hmr");
    let (first, _) = connect_async(&url).await.unwrap();
    let (second, _) = connect_async(&url).await.unwrap();
    let mut sockets = [first, second];
    let client = http_client();
    let signals = [
        serde_json::json!({"type":"full-reload", "reason":"src/app.ts"}),
        serde_json::json!({"type":"css-update", "path":"src/app.css"}),
        serde_json::json!({"type":"update", "updates":["src/a.css","src/b.ts"]}),
        serde_json::json!({"type":"types-update", "version":"abc123"}),
    ];
    for (index, signal) in signals.iter().enumerate() {
        let response = client
            .post(format!("http://{addr}/__vertebra/hmr/signal"))
            .json(signal)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
        for socket in &mut sockets {
            let message = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let frame: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
            assert_eq!(frame["generation"], index + 1);
            assert_eq!(frame["type"], signal["type"]);
            match index {
                0 => {
                    assert_eq!(frame["event"], "full-reload");
                    assert_eq!(frame["reason"], "src/app.ts");
                }
                1 => assert_eq!(frame["path"], "src/app.css"),
                2 => assert_eq!(
                    frame["updates"],
                    serde_json::json!([
                        {"path":"src/a.css","timestamp":3},
                        {"path":"src/b.ts","timestamp":3},
                    ])
                ),
                _ => assert_eq!(frame["version"], "abc123"),
            }
        }
    }
}

#[tokio::test]
async fn test_hmr_rejected_signals_leave_generation_unchanged() {
    let (addr, _shutdown) = spawn_hmr_server(true).await;
    let client = http_client();
    let url = format!("http://{addr}/__vertebra/hmr");
    for (input, expected) in [
        ("{not json", "invalid signal payload"),
        ("[]", "invalid signal payload"),
        (r#"{"type":"explode"}"#, "unsupported hmr event type"),
    ] {
        let response = client
            .post(format!("{url}/signal"))
            .body(input)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert_eq!(response.text().await.unwrap(), expected);
    }
    let response = client
        .post(format!("{url}/signal"))
        .body(vec![b' '; 65537])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    let status: Value = client.get(&url).send().await.unwrap().json().await.unwrap();
    assert_eq!(status["generation"], 0);
}

#[tokio::test]
async fn test_hmr_boot_script_serves_only_dev_get_and_head() {
    let client = http_client();
    let (addr, _shutdown) = spawn_hmr_server(true).await;
    let url = format!("http://{addr}/__vertebra/hmr-boot.js");
    let response = client.get(&url).send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body = response.text().await.unwrap();
    assert_eq!(
        body,
        "import { initHotReload } from \"/__vertebra/client/hmr/index.js\";\ninitHotReload();\n"
    );
    let head = client.head(&url).send().await.unwrap();
    assert_eq!(head.status(), reqwest::StatusCode::OK);
    assert_eq!(head.headers()["cache-control"], "no-store");
    assert_eq!(
        head.headers()["content-type"],
        "application/javascript; charset=utf-8"
    );
    assert_eq!(head.headers()["content-length"], body.len().to_string());
    assert!(head.bytes().await.unwrap().is_empty());
    let post = client.post(&url).send().await.unwrap();
    assert_eq!(post.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(post.headers()["allow"], "GET, HEAD");

    let (disabled, _shutdown) = spawn_hmr_server(false).await;
    let response = client
        .get(format!("http://{disabled}/__vertebra/hmr-boot.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_hmr_websocket_receives_keepalive_pings() {
    let interval = Duration::from_millis(50);
    let hmr = HmrState::with_keepalive_interval(interval);
    let (addr, _shutdown) = spawn_hmr_server_with_state(true, hmr).await;
    let start = tokio::time::Instant::now();
    let (mut websocket, _) = connect_async(format!("ws://{addr}/__vertebra/hmr"))
        .await
        .unwrap();
    for _ in 0..2 {
        let frame = timeout(Duration::from_millis(500), websocket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(start.elapsed() >= interval);
        assert!(frame.is_text());
        let ping: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(ping["type"], "ping");
        assert!(ping["timestamp"].as_u64().unwrap() > 0);
        websocket
            .send(Message::Text(r#"{"type":"pong"}"#.into()))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn test_hmr_client_modules_and_chunks_are_confined_to_the_dev_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bundle");
    std::fs::create_dir_all(root.join("hmr")).unwrap();
    let entry = "export {initHotReload} from '../chunk-ABCD.js';";
    let chunk = "export function initHotReload() {}";
    std::fs::write(root.join("hmr/index.js"), entry).unwrap();
    std::fs::write(root.join("chunk-ABCD.js"), chunk).unwrap();
    std::fs::write(root.join("hmr/index.js.map"), "source").unwrap();
    std::fs::write(dir.path().join("outside.js"), "outside").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(dir.path().join("outside.js"), root.join("link.js")).unwrap();

    let state = || HmrState::default().with_client_dir(Some(root.to_str().unwrap().to_owned()));
    let (addr, _shutdown) = spawn_hmr_server_with_state(true, state()).await;
    let client = http_client();
    let base = format!("http://{addr}/__vertebra/client");
    for (path, body) in [("hmr/index.js", entry), ("chunk-ABCD.js", chunk)] {
        let url = format!("{base}/{path}");
        let get = client.get(&url).send().await.unwrap();
        assert_eq!(get.status(), reqwest::StatusCode::OK);
        assert_eq!(get.headers()["content-type"], "application/javascript");
        assert_eq!(get.headers()["cache-control"], "no-store");
        assert_eq!(get.text().await.unwrap(), body);
        let head = client.head(&url).send().await.unwrap();
        assert_eq!(head.status(), reqwest::StatusCode::OK);
        assert_eq!(head.headers()["content-length"], body.len().to_string());
        assert!(head.bytes().await.unwrap().is_empty());
    }
    for path in [
        "missing.js",
        "hmr/index.js.map",
        "link.js",
        "%2e%2e%2foutside.js",
        "/chunk-ABCD.js",
    ] {
        let response = client.get(format!("{base}/{path}")).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND, "{path}");
    }
    let post = client
        .post(format!("{base}/hmr/index.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(post.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(post.headers()["allow"], "GET, HEAD");

    let (disabled, _shutdown) = spawn_hmr_server_with_state(false, state()).await;
    let response = client
        .get(format!("http://{disabled}/__vertebra/client/hmr/index.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
}
