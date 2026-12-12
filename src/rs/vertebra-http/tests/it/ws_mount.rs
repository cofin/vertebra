use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, HeaderValue, Method, StatusCode, Version, header};
use http_body_util::BodyExt;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::protocol::Message;
use vertebra_http::config::WsMountConfig;
use vertebra_http::hmr::{HmrEvent, HmrEventKind};
use vertebra_http::ws_mount::{
    WebSocketHandshakeDecision, WsConfig, WsConnectionRegistry, WsIncoming, WsOutgoing,
    build_handshake_response, is_websocket_upgrade_parts, negotiate_subprotocol, run_ws_connection,
};

#[test]
fn detects_valid_rfc6455_upgrade_on_any_application_path() {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONNECTION,
        HeaderValue::from_static("keep-alive, Upgrade"),
    );
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(
        header::SEC_WEBSOCKET_VERSION,
        HeaderValue::from_static("13"),
    );
    headers.insert(
        header::SEC_WEBSOCKET_KEY,
        HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="),
    );

    assert!(is_websocket_upgrade_parts(
        &Method::GET,
        Version::HTTP_11,
        &headers
    ));
    assert!(!is_websocket_upgrade_parts(
        &Method::POST,
        Version::HTTP_11,
        &headers
    ));
}

#[test]
fn negotiates_first_matching_subprotocol() {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static("chat.v2, json.v1, Binary"),
    );
    let supported = ["json.v1", "chat.v1"];
    assert_eq!(
        negotiate_subprotocol(&headers, &supported),
        Some("json.v1".to_string())
    );
}

#[tokio::test]
async fn pre_upgrade_reject_decision_returns_custom_http_response_without_101() {
    let decision = WebSocketHandshakeDecision::Reject {
        status: 403,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: Bytes::from_static(br#"{"detail":"forbidden"}"#),
    };

    let resp = build_handshake_response("dGhlIHNhbXBsZSBub25jZQ==", false, decision);
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert!(resp.headers().get(header::SEC_WEBSOCKET_ACCEPT).is_none());
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from_static(br#"{"detail":"forbidden"}"#));
}

#[tokio::test]
async fn ws_connection_registry_and_watchdog_manage_full_lifecycle() {
    let registry = Arc::new(WsConnectionRegistry::new());
    let config = WsConfig {
        max_frame_size: 4096,
        max_message_size: 8192,
        ping_interval: Duration::from_millis(40),
        idle_timeout: Duration::from_millis(150),
        enable_permessage_deflate: true,
        fast_connect: false,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let reg_clone = Arc::clone(&registry);
    let server_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let ws_stream = tokio_tungstenite::accept_async(tcp).await.unwrap();
        let (in_tx, mut in_rx) = tokio::sync::mpsc::channel::<WsIncoming>(32);
        let (out_tx, out_rx) = tokio::sync::mpsc::channel::<WsOutgoing>(32);

        let echo_task = tokio::spawn(async move {
            while let Some(msg) = in_rx.recv().await {
                match msg {
                    WsIncoming::Text(t) => {
                        let _ = out_tx.send(WsOutgoing::Text(format!("echo:{t}"))).await;
                    }
                    WsIncoming::Binary(b) => {
                        let _ = out_tx.send(WsOutgoing::Binary(b)).await;
                    }
                    WsIncoming::Close(_, _) => break,
                }
            }
        });

        run_ws_connection(
            ws_stream,
            "/ws/chat".to_string(),
            Some("json.v1".to_string()),
            config,
            reg_clone,
            in_tx,
            out_rx,
        )
        .await;
        echo_task.abort();
    });

    let (mut client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws/chat"))
        .await
        .unwrap();

    client_ws.send(Message::Text("hello".into())).await.unwrap();
    let reply = client_ws.next().await.unwrap().unwrap();
    assert_eq!(reply, Message::Text("echo:hello".into()));
    assert_eq!(registry.active_count(), 1);

    registry.close_all(1001, "server shutdown").await;
    let _ = server_task.await;
    assert_eq!(registry.active_count(), 0);
}

#[test]
fn hmr_event_serialize_includes_type_and_event_fields() {
    let ev = HmrEvent::new(HmrEventKind::CssUpdate, "/static/app.css", 7);
    let json: serde_json::Value = serde_json::from_str(&ev.serialize()).unwrap();
    assert_eq!(json["type"], "css-update");
    assert_eq!(json["event"], "css-update");
    assert_eq!(json["path"], "/static/app.css");
    assert_eq!(json["generation"], 7);
}

#[tokio::test]
async fn ws_mount_upgrades_forwards_pubsub_and_closes_on_server_shutdown() {
    use tokio::sync::oneshot;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use vertebra_http::batcher::{BatchLimit, RequestBatcher};
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::routing::{RouteTable, Router};
    use vertebra_http::server::{self, ServerState, WsMount};

    for enable_h2c_prior_knowledge in [false, true] {
        let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
        let (dispatcher, _direct_rx) = Dispatcher::new_direct(8);
        let dispatcher = Arc::new(dispatcher);
        let (_collector, collector_tx) =
            RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);

        let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let addr = listener.local_addr().unwrap();
        let config = Arc::new(ServerConfig {
            bind: addr,
            enable_h2c_prior_knowledge,
            enable_public_realtime: true,
            drain_timeout: Duration::from_millis(200),
            ..ServerConfig::default()
        });

        let mut custom_mount = WsMount::new("/ws");
        custom_mount.allowed_origins = vec!["https://app.example.com".to_string()];
        custom_mount.supported_subprotocols = vec!["json.v1".to_string()];

        let state = ServerState::new(router, dispatcher, config, vec![collector_tx])
            .with_ws_allowed_origins(vec!["https://app.example.com".to_string()])
            .with_ws_supported_subprotocols(vec!["json.v1".to_string(), "chat.v1".to_string()])
            .with_ws_mount(custom_mount);

        let pubsub = Arc::clone(&state.pubsub_broker);
        let ws_registry = Arc::clone(&state.ws_registry);
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let server_handle = tokio::spawn(async move {
            server::run_with_listener_state(listener, state, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
        });

        let mut bad_origin_req = format!("ws://{addr}/__vertebra/ws/alerts")
            .into_client_request()
            .unwrap();
        bad_origin_req
            .headers_mut()
            .insert("Origin", "https://evil.example.com".parse().unwrap());
        let bad_err = tokio_tungstenite::connect_async(bad_origin_req)
            .await
            .unwrap_err();
        match bad_err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status(), StatusCode::FORBIDDEN);
            }
            other => panic!("expected HTTP 403 rejection, got: {other:?}"),
        }

        let mut req = format!("ws://{addr}/__vertebra/ws/alerts")
            .into_client_request()
            .unwrap();
        req.headers_mut()
            .insert("Origin", "https://app.example.com".parse().unwrap());
        req.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            "chat.v2, json.v1".parse().unwrap(),
        );

        let (mut client_ws, upgrade_resp) = tokio_tungstenite::connect_async(req).await.unwrap();
        assert_eq!(upgrade_resp.status(), StatusCode::SWITCHING_PROTOCOLS);
        assert_eq!(
            upgrade_resp
                .headers()
                .get("sec-websocket-protocol")
                .and_then(|v| v.to_str().ok()),
            Some("json.v1")
        );

        let mut custom_req = format!("ws://{addr}/ws/alerts")
            .into_client_request()
            .unwrap();
        custom_req
            .headers_mut()
            .insert("Origin", "https://app.example.com".parse().unwrap());
        let (mut custom_ws, custom_resp) =
            tokio_tungstenite::connect_async(custom_req).await.unwrap();
        assert_eq!(custom_resp.status(), StatusCode::SWITCHING_PROTOCOLS);

        let event_id = pubsub
            .pubsub_publish("alerts", Bytes::from_static(br#"{"ok":true}"#), None)
            .expect("published event id");
        assert_eq!(event_id, 1);

        let msg1 = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
            .await
            .expect("timed out waiting for ws pubsub message")
            .unwrap()
            .unwrap();
        assert_eq!(msg1, Message::Text(r#"{"ok":true}"#.into()));

        let msg2 = tokio::time::timeout(Duration::from_secs(2), custom_ws.next())
            .await
            .expect("timed out waiting for custom ws mount message")
            .unwrap()
            .unwrap();
        assert_eq!(msg2, Message::Text(r#"{"ok":true}"#.into()));

        tokio::time::timeout(Duration::from_secs(2), async {
            while ws_registry.active_count() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both upgraded connections registered in ws_registry");

        let _ = shutdown_tx.send(());
        server_handle.await.unwrap();

        let close1 = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
            .await
            .expect("timed out waiting for close frame")
            .unwrap()
            .unwrap();
        match close1 {
            Message::Close(Some(frame)) => {
                assert_eq!(frame.code, CloseCode::Away);
                assert_eq!(frame.reason, "Server shutting down");
            }
            other => panic!("expected Close(1001) frame, got: {other:?}"),
        }

        let close2 = tokio::time::timeout(Duration::from_secs(2), custom_ws.next())
            .await
            .expect("timed out waiting for custom mount close frame")
            .unwrap()
            .unwrap();
        assert!(matches!(close2, Message::Close(Some(_))));

        tokio::time::timeout(Duration::from_secs(2), async {
            while ws_registry.active_count() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ws_registry drained to zero on shutdown");
    }
}

fn encode_out_record(kind: u8, is_final: bool, payload: &[u8]) -> Bytes {
    use vertebra_http::asgi_ws::CHUNK_FLAG_FINAL;
    let mut out = Vec::with_capacity(6 + payload.len());
    out.push(kind);
    out.push(if is_final { CHUNK_FLAG_FINAL } else { 0 });
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    Bytes::from(out)
}

#[tokio::test]
async fn asgi_websocket_http1_echo_chunked_peer_addr_rejection_and_h2_connect() {
    use hyper::body::Frame;
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::sync::Mutex;
    use tokio::sync::{mpsc, oneshot};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use vertebra_http::asgi_ws::{
        CHUNK_FLAG_FINAL, OP_BINARY, OP_CLOSE, OP_OPEN, OP_TEXT, OUT_BINARY, OUT_TEXT,
    };
    use vertebra_http::batcher::{BatchLimit, RequestBatcher};
    use vertebra_http::body::PendingResponse;
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::response::encode_response_headers;
    use vertebra_http::routing::{RouteTable, Router, WEBSOCKET_HANDLER_ID};
    use vertebra_http::server::{self, ServerState};

    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher, mut direct_rx) = Dispatcher::new_direct(32);
    let dispatcher = Arc::new(dispatcher);
    let (_collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);

    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        enable_h2c_prior_knowledge: true,
        enable_public_realtime: false,
        drain_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    });
    let state = ServerState::new(router, dispatcher, config, vec![collector_tx]);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let server_handle = tokio::spawn(async move {
        server::run_with_listener_state(listener, state, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    let seen_close: Arc<Mutex<Vec<(u16, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_peers: Arc<Mutex<Vec<Option<std::net::SocketAddr>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let worker_close = Arc::clone(&seen_close);
    let worker_peers = Arc::clone(&seen_peers);

    let worker_handle = tokio::spawn(async move {
        let mut senders: HashMap<u64, mpsc::Sender<Result<Frame<Bytes>, Infallible>>> =
            HashMap::new();
        let mut pending_chunks: HashMap<u64, Vec<u8>> = HashMap::new();
        while let Some(batch) = direct_rx.recv().await {
            for req in batch.requests {
                assert_eq!(req.handler_id, WEBSOCKET_HANDLER_ID);
                let body = req.body.as_ref();
                let op = body[0];
                let conn_id = u64::from_le_bytes(body[1..9].try_into().unwrap());
                match op {
                    OP_OPEN => {
                        worker_peers.lock().unwrap().push(req.peer_addr);
                        if req.path() == "/chat/reject" {
                            let hdrs = encode_response_headers(&[
                                (b"content-type".to_vec(), b"application/json".to_vec()),
                                (b"x-reason".to_vec(), b"denied".to_vec()),
                            ]);
                            let _ = req.reply.send(PendingResponse::unary(
                                403,
                                hdrs,
                                Bytes::from_static(br#"{"error":"forbidden"}"#),
                            ));
                        } else {
                            let (tx, rx) = mpsc::channel(32);
                            senders.insert(conn_id, tx);
                            let hdrs = encode_response_headers(&[
                                (b"sec-websocket-protocol".to_vec(), b"json.v1".to_vec()),
                                (b"x-ws-custom".to_vec(), b"yes".to_vec()),
                            ]);
                            let _ = req.reply.send(PendingResponse::streaming(101, hdrs, rx));
                        }
                    }
                    OP_TEXT | OP_BINARY => {
                        let flags = body[9];
                        let buf = pending_chunks.entry(conn_id).or_default();
                        buf.extend_from_slice(&body[10..]);
                        if (flags & CHUNK_FLAG_FINAL) != 0 {
                            let full = std::mem::take(buf);
                            if let Some(tx) = senders.get(&conn_id) {
                                let out_kind = if op == OP_TEXT { OUT_TEXT } else { OUT_BINARY };
                                let mid = full.len() / 2;
                                if full.len() > 16 {
                                    let _ = tx
                                        .send(Ok(Frame::data(encode_out_record(
                                            out_kind,
                                            false,
                                            &full[..mid],
                                        ))))
                                        .await;
                                    let _ = tx
                                        .send(Ok(Frame::data(encode_out_record(
                                            out_kind,
                                            true,
                                            &full[mid..],
                                        ))))
                                        .await;
                                } else {
                                    let _ = tx
                                        .send(Ok(Frame::data(encode_out_record(
                                            out_kind, true, &full,
                                        ))))
                                        .await;
                                }
                            }
                        }
                        let _ =
                            req.reply
                                .send(PendingResponse::unary(204, Bytes::new(), Bytes::new()));
                    }
                    OP_CLOSE => {
                        let code = u16::from_le_bytes(body[9..11].try_into().unwrap());
                        let reason = String::from_utf8_lossy(&body[11..]).into_owned();
                        worker_close.lock().unwrap().push((code, reason));
                        senders.remove(&conn_id);
                        pending_chunks.remove(&conn_id);
                        let _ =
                            req.reply
                                .send(PendingResponse::unary(204, Bytes::new(), Bytes::new()));
                    }
                    other => panic!("unexpected op {other}"),
                }
            }
        }
    });

    // 1. Disabled public realtime path stays 404 without hitting ASGI WebSocket worker.
    let disabled_err =
        tokio_tungstenite::connect_async(format!("ws://{addr}/__vertebra/ws/alerts"))
            .await
            .unwrap_err();
    match disabled_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }
        other => panic!("expected 404 for disabled public realtime, got {other:?}"),
    }
    assert!(seen_peers.lock().unwrap().is_empty());

    // 2. Pre-upgrade HTTP rejection carries status, headers, and body without upgrading.
    let reject_err = tokio_tungstenite::connect_async(format!("ws://{addr}/chat/reject"))
        .await
        .unwrap_err();
    match reject_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN);
            assert_eq!(
                resp.headers().get("x-reason").and_then(|v| v.to_str().ok()),
                Some("denied")
            );
            assert_eq!(
                resp.body().as_deref(),
                Some(&br#"{"error":"forbidden"}"#[..])
            );
        }
        other => panic!("expected 403 pre-upgrade rejection, got {other:?}"),
    }

    // 3. Accepted HTTP/1.1 WebSocket negotiates subprotocol, custom headers, echoes text/binary & 40 KiB chunked payload.
    let mut req = format!("ws://{addr}/chat/echo?room=general")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        "json.v1, chat.v1".parse().unwrap(),
    );
    let (mut ws, upgrade_resp) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(upgrade_resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(
        upgrade_resp
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("json.v1")
    );
    assert_eq!(
        upgrade_resp
            .headers()
            .get("x-ws-custom")
            .and_then(|v| v.to_str().ok()),
        Some("yes")
    );

    ws.send(Message::Text("hello".into())).await.unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Text("hello".into())
    );

    let big_bin = vec![0xABu8; 40 * 1024];
    ws.send(Message::Binary(big_bin.clone().into()))
        .await
        .unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Binary(big_bin.into())
    );

    ws.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
        code: CloseCode::Normal,
        reason: "done".into(),
    }))
    .await
    .unwrap();
    let _ = ws.next().await;

    tokio::time::timeout(Duration::from_secs(2), async {
        while seen_close.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker receives OP_CLOSE");
    assert_eq!(seen_close.lock().unwrap()[0], (1000, "done".to_owned()));

    // Verify real non-zero ephemeral peer SocketAddr reached the worker on OP_OPEN.
    let peers = seen_peers.lock().unwrap().clone();
    assert_eq!(peers.len(), 2);
    for peer in peers {
        let p = peer.expect("peer_addr populated");
        assert!(p.ip().is_loopback());
        assert_ne!(p.port(), 0);
    }

    // 4. Verify RFC 8441 HTTP/2 extended CONNECT `:protocol: websocket` over h2c prior knowledge.
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut h2_send, h2_conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(tcp),
    )
    .await
    .unwrap();
    let h2_driver = tokio::spawn(async move {
        let _ = h2_conn.await;
    });
    let mut connect_req = http::Request::builder()
        .method(http::Method::CONNECT)
        .uri(format!("http://{addr}/chat/h2"))
        .version(http::Version::HTTP_2)
        .header("sec-websocket-version", "13")
        .header("sec-websocket-protocol", "json.v1")
        .body(http_body_util::Empty::<Bytes>::new())
        .unwrap();
    connect_req
        .extensions_mut()
        .insert(hyper::ext::Protocol::from_static("websocket"));
    let h2_resp = h2_send.send_request(connect_req).await.unwrap();
    assert_eq!(h2_resp.status(), StatusCode::OK);
    assert_eq!(
        h2_resp
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("json.v1")
    );
    let upgraded = hyper::upgrade::on(h2_resp).await.unwrap();
    let mut h2_ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
        hyper_util::rt::TokioIo::new(upgraded),
        tokio_tungstenite::tungstenite::protocol::Role::Client,
        None,
    )
    .await;
    h2_ws.send(Message::Text("over-h2".into())).await.unwrap();
    assert_eq!(
        h2_ws.next().await.unwrap().unwrap(),
        Message::Text("over-h2".into())
    );
    let _ = h2_ws.close(None).await;
    drop(h2_send);
    h2_driver.abort();

    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
    worker_handle.abort();
}

#[test]
fn ws_mount_config_into_ws_mount_normalizes_path_inherits_defaults_and_applies_overrides() {
    let base_config = WsConfig {
        max_frame_size: 4 * 1024 * 1024,
        max_message_size: 16 * 1024 * 1024,
        ping_interval: Duration::from_secs(15),
        idle_timeout: Duration::from_secs(45),
        enable_permessage_deflate: true,
        fast_connect: false,
    };
    let default_origins = vec!["https://app.example.test".to_string()];
    let default_subprotocols = vec!["json.v1".to_string()];

    let inherited_cfg = WsMountConfig {
        path_prefix: "/ws/chat/".to_string(),
        topic: Some("chat.global".to_string()),
        ..Default::default()
    };
    let inherited =
        inherited_cfg.into_ws_mount(&base_config, &default_origins, &default_subprotocols);
    assert_eq!(inherited.path_prefix, "/ws/chat");
    assert_eq!(inherited.topic.as_deref(), Some("chat.global"));
    assert_eq!(inherited.allowed_origins, default_origins);
    assert_eq!(inherited.supported_subprotocols, default_subprotocols);
    assert_eq!(inherited.config.max_frame_size, 4 * 1024 * 1024);
    assert_eq!(inherited.config.max_message_size, 16 * 1024 * 1024);
    assert_eq!(inherited.config.ping_interval, Duration::from_secs(15));
    assert_eq!(inherited.config.idle_timeout, Duration::from_secs(45));
    assert!(inherited.config.enable_permessage_deflate);
    assert!(!inherited.config.fast_connect);

    let overridden_cfg = WsMountConfig {
        path_prefix: "///ws/events///".to_string(),
        topic: None,
        allowed_origins: vec!["https://events.example.test".to_string()],
        supported_subprotocols: vec!["msgpack.v1".to_string()],
        max_frame_size: Some(65_536),
        max_message_size: Some(262_144),
        ping_interval_secs: Some(5),
        idle_timeout_secs: Some(30),
        enable_permessage_deflate: Some(false),
        fast_connect: Some(true),
    };
    let overridden =
        overridden_cfg.into_ws_mount(&base_config, &default_origins, &default_subprotocols);
    assert_eq!(overridden.path_prefix, "/ws/events");
    assert_eq!(overridden.topic, None);
    assert_eq!(
        overridden.allowed_origins,
        vec!["https://events.example.test".to_string()]
    );
    assert_eq!(
        overridden.supported_subprotocols,
        vec!["msgpack.v1".to_string()]
    );
    assert_eq!(overridden.config.max_frame_size, 65_536);
    assert_eq!(overridden.config.max_message_size, 262_144);
    assert_eq!(overridden.config.ping_interval, Duration::from_secs(5));
    assert_eq!(overridden.config.idle_timeout, Duration::from_secs(30));
    assert!(!overridden.config.enable_permessage_deflate);
    assert!(overridden.config.fast_connect);
}

#[tokio::test]
async fn server_config_ws_mounts_populate_state_enforce_origin_and_negotiate_subprotocol() {
    use tokio::sync::oneshot;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use vertebra_http::batcher::{BatchLimit, RequestBatcher};
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::routing::{RouteTable, Router};
    use vertebra_http::server::{self, ServerState};

    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher, _direct_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher);
    let (_collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);

    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        drain_timeout: Duration::from_millis(200),
        ws_config: WsConfig {
            max_frame_size: 2 * 1024 * 1024,
            ..WsConfig::default()
        },
        ws_allowed_origins: vec!["https://default.example.test".to_string()],
        ws_supported_subprotocols: vec!["default.v1".to_string()],
        ws_mounts: vec![
            WsMountConfig {
                path_prefix: "/ws".to_string(),
                topic: Some("ws.general".to_string()),
                ..Default::default()
            },
            WsMountConfig {
                path_prefix: "/ws/alerts/".to_string(),
                topic: Some("alerts.priority".to_string()),
                allowed_origins: vec!["https://alerts.example.test".to_string()],
                supported_subprotocols: vec!["alerts.v2".to_string()],
                ..Default::default()
            },
        ],
        ..ServerConfig::default()
    });

    let state = ServerState::new(router, dispatcher, config, vec![collector_tx]);
    assert_eq!(state.ws_config.max_frame_size, 2 * 1024 * 1024);
    assert_eq!(
        state.ws_allowed_origins,
        vec!["https://default.example.test".to_string()]
    );
    assert_eq!(
        state.ws_supported_subprotocols,
        vec!["default.v1".to_string()]
    );
    assert_eq!(state.ws_mounts.len(), 2);
    assert_eq!(state.ws_mounts[0].path_prefix, "/ws/alerts");
    assert_eq!(state.ws_mounts[0].topic.as_deref(), Some("alerts.priority"));
    assert_eq!(state.ws_mounts[1].path_prefix, "/ws");
    assert_eq!(state.ws_mounts[1].topic.as_deref(), Some("ws.general"));

    let pubsub = Arc::clone(&state.pubsub_broker);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server::run_with_listener_state(listener, state, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    let mut bad_origin_req = format!("ws://{addr}/ws/alerts/live")
        .into_client_request()
        .unwrap();
    bad_origin_req
        .headers_mut()
        .insert("Origin", "https://evil.example.test".parse().unwrap());
    let bad_err = tokio_tungstenite::connect_async(bad_origin_req)
        .await
        .unwrap_err();
    match bad_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        }
        other => panic!("expected 403 Forbidden for disallowed origin, got {other:?}"),
    }

    let mut ok_req = format!("ws://{addr}/ws/alerts/live")
        .into_client_request()
        .unwrap();
    ok_req
        .headers_mut()
        .insert("Origin", "https://alerts.example.test".parse().unwrap());
    ok_req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        "other.v1, alerts.v2".parse().unwrap(),
    );
    let (mut client_ws, upgrade_resp) = tokio_tungstenite::connect_async(ok_req).await.unwrap();
    assert_eq!(upgrade_resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(
        upgrade_resp
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("alerts.v2")
    );

    assert!(
        pubsub
            .pubsub_publish(
                "alerts.priority",
                Bytes::from_static(b"priority-ping"),
                None
            )
            .is_some()
    );
    let msg = tokio::time::timeout(Duration::from_secs(2), client_ws.next())
        .await
        .expect("timed out waiting for pubsub message")
        .expect("stream open")
        .expect("valid ws frame");
    assert_eq!(msg, Message::Text("priority-ping".into()));

    let _ = client_ws.close(None).await;
    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
}
