//! End-to-end pure-Rust OTLP gRPC export test against a zero-new-dev-dep Hyper HTTP/2 mock collector.

#![cfg(feature = "otel-otlp")]

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::layer::SubscriberExt;

use vertebra_core::telemetry::W3cTraceContext;
use vertebra_http::config::ServerConfig;
use vertebra_http::dispatcher::Dispatcher;
use vertebra_http::grpc::{
    DEFAULT_MAX_GRPC_MESSAGE_SIZE, FLAG_TRAILERS, GrpcFrame, GrpcStatus, GrpcWireFormat,
    build_grpc_response_with_trailers, decode_grpc_frames,
};
use vertebra_http::otlp::{OtlpConfig, build_otlp_layer};
use vertebra_http::response::handle_buffered;
use vertebra_http::routing::{RouteTable, Router};
use vertebra_http::server::ServerState;

struct CapturedExport {
    path: String,
    headers: HeaderMap,
    payloads: Vec<Bytes>,
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_otlp_export_preserves_w3c_trace_and_parent_span_ids() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector_addr = listener.local_addr().unwrap();

    let captured = Arc::new(Mutex::new(Vec::<CapturedExport>::new()));
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let captured_srv = Arc::clone(&captured);
    let collector_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let cap = Arc::clone(&captured_srv);
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let cap_inner = Arc::clone(&cap);
                            async move {
                                let (parts, body) = req.into_parts();
                                let raw = body.collect().await.unwrap().to_bytes();
                                let mut buf = BytesMut::from(raw.as_ref());
                                let decoded = decode_grpc_frames(
                                    &mut buf,
                                    DEFAULT_MAX_GRPC_MESSAGE_SIZE,
                                )
                                .expect("valid gRPC LPM frames from OTLP exporter");
                                let payloads = decoded.into_iter().map(|f| f.payload).collect();
                                cap_inner.lock().unwrap().push(CapturedExport {
                                    path: parts.uri.path().to_owned(),
                                    headers: parts.headers,
                                    payloads,
                                });
                                let resp = build_grpc_response_with_trailers(
                                    GrpcWireFormat::Proto,
                                    vec![GrpcFrame {
                                        compressed: false,
                                        payload: Bytes::new(),
                                    }],
                                    GrpcStatus::Ok,
                                    None,
                                    FLAG_TRAILERS,
                                );
                                Ok::<_, Infallible>(resp)
                            }
                        });
                        let _ = http2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            }
        }
    });

    let otlp_cfg = OtlpConfig {
        endpoint: format!("http://{collector_addr}"),
        service_name: "vertebra-http-test".to_owned(),
        headers: vec![("x-otlp-test".to_owned(), "verified".to_owned())],
        export_timeout: Duration::from_secs(5),
    };
    let (otlp_layer, otlp_guard) = build_otlp_layer(&otlp_cfg).expect("build OTLP layer");
    let subscriber = tracing_subscriber::registry().with(otlp_layer);

    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let expected_ctx = W3cTraceContext::parse_traceparent(traceparent).unwrap();

    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher_raw, _batch_rx) = Dispatcher::new_direct(4);
    let dispatcher = Arc::new(dispatcher_raw);
    let (collector_tx, _collector_rx) = mpsc::channel(4);
    let state = Arc::new(ServerState::new(
        router,
        dispatcher,
        Arc::new(ServerConfig::default()),
        vec![collector_tx],
    ));

    let req = Request::builder()
        .method(Method::GET)
        .uri("/healthz")
        .header("traceparent", traceparent)
        .body(Bytes::new())
        .unwrap();
    let resp = handle_buffered(req, state)
        .with_subscriber(subscriber)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    tokio::task::spawn_blocking(move || {
        otlp_guard.force_flush().expect("force_flush must succeed");
        otlp_guard.shutdown();
    })
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while captured.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    {
        let exports = captured.lock().unwrap();
        assert!(
            !exports.is_empty(),
            "mock OTLP collector must receive at least one TraceService/Export call"
        );
        assert!(exports.iter().any(|e| {
            e.path == "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
                && e.headers.get("x-otlp-test").and_then(|v| v.to_str().ok()) == Some("verified")
        }));

        let combined: Vec<u8> = exports
            .iter()
            .flat_map(|e| e.payloads.iter().flat_map(|p| p.iter().copied()))
            .collect();
        assert!(
            contains_subslice(&combined, &expected_ctx.trace_id),
            "exported OTLP protobuf payload must contain exact 16-byte W3C trace_id"
        );
        assert!(
            contains_subslice(&combined, &expected_ctx.span_id),
            "exported OTLP protobuf payload must contain exact 8-byte W3C parent_span_id"
        );
        assert!(
            contains_subslice(&combined, b"http.server.request"),
            "exported OTLP protobuf payload must contain http.server.request span name"
        );
        assert!(
            contains_subslice(&combined, b"vertebra-http-test"),
            "exported OTLP protobuf payload must contain configured service.name resource attribute"
        );
    }

    let _ = shutdown_tx.send(());
    collector_task.abort();
    let _ = collector_task.await;
}
