use std::convert::Infallible;
use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body_util::{Either, Full};
use hyper::body::Frame;
use tempfile::NamedTempFile;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use vertebra_core::bridge::BatchBridge;
use vertebra_core::tls::TlsProfile;
use vertebra_http::batcher::PendingRequest;
use vertebra_http::body::{FrameReceiver, PendingResponse};
use vertebra_http::config::{ServerConfig, TlsConfig, Topology};
use vertebra_http::dispatcher::{DEFAULT_STREAM_QUEUE_DEPTH, Dispatcher};
use vertebra_http::http3::{
    Http3Config, build_quic_server_config, format_alt_svc_header, inject_alt_svc_header,
    serve_http3_endpoint, serve_http3_with_webtransport, strip_hop_by_hop_headers,
};
use vertebra_http::payload::PayloadLimits;
use vertebra_http::routing::{RouteTable, Router};
use vertebra_http::server;
use vertebra_http::webtransport::{
    WEBTRANSPORT_BI_STREAM_TYPE, WEBTRANSPORT_UNI_STREAM_TYPE, WebTransportSession,
    decode_quarter_stream_datagram, decode_varint, encode_bidi_stream_header,
    encode_quarter_stream_datagram, encode_uni_stream_header,
};

async fn connect_h3_client(
    addr: SocketAddr,
    cert_der: &[u8],
) -> (
    quinn::Endpoint,
    h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    tokio::task::JoinHandle<()>,
) {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(cert_der.to_vec()))
        .unwrap();
    let mut client_tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"h3".to_vec()];

    let quic_client_cfg = quinn::crypto::rustls::QuicClientConfig::try_from(client_tls).unwrap();
    let mut client_endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    client_endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quic_client_cfg)));

    let conn = client_endpoint
        .connect(addr, "localhost")
        .unwrap()
        .await
        .unwrap();
    let (mut driver, send_req) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .unwrap();
    let driver_task = tokio::spawn(async move {
        let _ = futures_util::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });
    (client_endpoint, send_req, driver_task)
}

#[test]
fn test_alt_svc_and_hop_by_hop_header_helpers() {
    assert_eq!(
        format_alt_svc_header(8443, 86_400),
        "h3=\":8443\"; ma=86400"
    );

    let mut headers = HeaderMap::new();
    inject_alt_svc_header(&mut headers, 8443, 86_400);
    assert_eq!(
        headers.get("alt-svc").unwrap(),
        &HeaderValue::from_static("h3=\":8443\"; ma=86400")
    );
    inject_alt_svc_header(&mut headers, 9443, 60);
    assert_eq!(
        headers.get("alt-svc").unwrap(),
        &HeaderValue::from_static("h3=\":8443\"; ma=86400"),
        "inject_alt_svc_header must preserve an existing alt-svc value"
    );

    headers.insert("connection", HeaderValue::from_static("keep-alive"));
    headers.insert("keep-alive", HeaderValue::from_static("timeout=5"));
    headers.insert("transfer-encoding", HeaderValue::from_static("chunked"));
    headers.insert("x-custom", HeaderValue::from_static("kept"));
    strip_hop_by_hop_headers(&mut headers);
    assert!(headers.get("connection").is_none());
    assert!(headers.get("keep-alive").is_none());
    assert!(headers.get("transfer-encoding").is_none());
    assert_eq!(headers.get("x-custom").unwrap(), "kept");
}

#[tokio::test]
async fn test_http3_quic_unary_and_streaming_roundtrip() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let cert_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = cert_params.self_signed(&key_pair).unwrap();
    let cert_der = rustls::pki_types::CertificateDer::from(cert.der().to_vec());
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(
        rustls::pki_types::PrivatePkcs8KeyDer::from(key_pair.serialize_der()),
    );

    let tls_config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert_der.clone()], key_der)
    .unwrap();

    let h3_cfg = Http3Config {
        enabled: true,
        alt_svc_max_age: 86_400,
        max_concurrent_bidi_streams: 128,
        keep_alive_interval_ms: 5_000,
        ..Default::default()
    };

    let quic_server_config = build_quic_server_config(tls_config, &h3_cfg).unwrap();
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let endpoint = quinn::Endpoint::server(quic_server_config, bind_addr).unwrap();
    let local_addr = endpoint.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handler = Arc::new(|req: Request<Bytes>| async move {
        if req.uri().path() == "/stream" {
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(8);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(Frame::data(Bytes::from_static(b"chunk-1|"))))
                    .await;
                let _ = tx
                    .send(Ok(Frame::data(Bytes::from_static(b"chunk-2"))))
                    .await;
                let mut trailers = HeaderMap::new();
                trailers.insert("x-stream-status", HeaderValue::from_static("complete"));
                let _ = tx.send(Ok(Frame::trailers(trailers))).await;
            });
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/plain")
                .body(Either::Right(FrameReceiver::new(rx)))
                .unwrap()
        } else {
            let mut body = b"echo:".to_vec();
            body.extend_from_slice(req.body());
            Response::builder()
                .status(StatusCode::OK)
                .header("x-protocol", "h3")
                .header("connection", "keep-alive")
                .body(Either::Left(Full::new(Bytes::from(body))))
                .unwrap()
        }
    });

    let server_task = tokio::spawn(async move {
        serve_http3_endpoint(
            endpoint,
            local_addr.port(),
            h3_cfg,
            16,
            handler,
            shutdown_rx,
        )
        .await
        .unwrap();
    });

    let (client_endpoint, mut send_req, driver_task) =
        connect_h3_client(local_addr, cert_der.as_ref()).await;

    let unary_req = Request::builder()
        .method("POST")
        .uri("https://localhost/echo")
        .body(())
        .unwrap();
    let mut unary_stream = send_req.send_request(unary_req).await.unwrap();
    unary_stream
        .send_data(Bytes::from_static(b"hello-quic"))
        .await
        .unwrap();
    unary_stream.finish().await.unwrap();

    let unary_resp = unary_stream.recv_response().await.unwrap();
    assert_eq!(unary_resp.status(), StatusCode::OK);
    assert_eq!(unary_resp.headers().get("x-protocol").unwrap(), "h3");
    assert!(unary_resp.headers().get("alt-svc").is_some());
    assert!(
        unary_resp.headers().get("connection").is_none(),
        "hop-by-hop connection header must be stripped on HTTP/3"
    );

    let mut received = Vec::new();
    while let Some(mut chunk) = unary_stream.recv_data().await.unwrap() {
        use bytes::Buf as _;
        received.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(received, b"echo:hello-quic");

    let stream_req = Request::builder()
        .method("GET")
        .uri("https://localhost/stream")
        .body(())
        .unwrap();
    let mut h3_stream = send_req.send_request(stream_req).await.unwrap();
    h3_stream.finish().await.unwrap();

    let stream_resp = h3_stream.recv_response().await.unwrap();
    assert_eq!(stream_resp.status(), StatusCode::OK);
    let mut streamed_bytes = Vec::new();
    while let Some(mut chunk) = h3_stream.recv_data().await.unwrap() {
        use bytes::Buf as _;
        streamed_bytes.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(streamed_bytes, b"chunk-1|chunk-2");
    let trailers = h3_stream
        .recv_trailers()
        .await
        .unwrap()
        .expect("trailers expected");
    assert_eq!(trailers.get("x-stream-status").unwrap(), "complete");

    let oversized_cl_req = Request::builder()
        .method("POST")
        .uri("https://localhost/echo")
        .header("content-length", "128")
        .body(())
        .unwrap();
    let mut oversized_cl_stream = send_req.send_request(oversized_cl_req).await.unwrap();
    let oversized_cl_resp = oversized_cl_stream.recv_response().await.unwrap();
    assert_eq!(oversized_cl_resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let streamed_oversized_req = Request::builder()
        .method("POST")
        .uri("https://localhost/echo")
        .body(())
        .unwrap();
    let mut streamed_oversized = send_req.send_request(streamed_oversized_req).await.unwrap();
    let _ = streamed_oversized
        .send_data(Bytes::from(vec![b'z'; 32]))
        .await;
    let _ = streamed_oversized.finish().await;
    let streamed_oversized_resp = streamed_oversized.recv_response().await.unwrap();
    assert_eq!(
        streamed_oversized_resp.status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );

    drop(send_req);
    client_endpoint.close(0u32.into(), b"done");
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("serve_http3_endpoint must drain within timeout");
    let _ = driver_task.await;
}

fn generate_test_tls_files() -> (NamedTempFile, NamedTempFile, Vec<u8>) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = cert_params.self_signed(&key_pair).unwrap();

    let mut cert_file = NamedTempFile::new().unwrap();
    cert_file.write_all(cert.pem().as_bytes()).unwrap();
    cert_file.flush().unwrap();

    let mut key_file = NamedTempFile::new().unwrap();
    key_file
        .write_all(key_pair.serialize_pem().as_bytes())
        .unwrap();
    key_file.flush().unwrap();

    (cert_file, key_file, cert.der().to_vec())
}

/// Bind a TCP listener on an ephemeral port whose same-numbered UDP port is also free.
///
/// `run_with_listener` binds QUIC on the TCP listener's port so Alt-Svc can advertise
/// it. The kernel picks TCP and UDP ephemeral ports independently, so a UDP socket held
/// by a QUIC client endpoint in this or a sibling test process can already own that
/// number. Probing the UDP twin before handing out the listener skips those ports.
async fn bind_tcp_with_free_udp_twin() -> TcpListener {
    for _ in 0..64 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        if server::bind_udp_listener(addr, false).is_ok() {
            return listener;
        }
    }
    panic!("no ephemeral TCP port with a free UDP twin after 64 attempts");
}

fn spawn_echo_and_stream_worker() -> mpsc::Sender<PendingRequest> {
    let (tx, mut rx) = mpsc::channel::<PendingRequest>(32);
    tokio::spawn(async move {
        while let Some(pending) = rx.recv().await {
            let path = pending.path_and_query.path();
            if path == "/stream" {
                let (frame_tx, frame_rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(8);
                tokio::spawn(async move {
                    let _ = frame_tx
                        .send(Ok(Frame::data(Bytes::from_static(b"stream-1|"))))
                        .await;
                    let _ = frame_tx
                        .send(Ok(Frame::data(Bytes::from_static(b"stream-2"))))
                        .await;
                    let mut trailers = HeaderMap::new();
                    trailers.insert("x-stream-done", HeaderValue::from_static("yes"));
                    let _ = frame_tx.send(Ok(Frame::trailers(trailers))).await;
                });
                let _ = pending
                    .reply
                    .send(PendingResponse::streaming(200, Bytes::new(), frame_rx));
            } else {
                let mut out = b"h3-worker:".to_vec();
                out.extend_from_slice(&pending.body);
                let _ =
                    pending
                        .reply
                        .send(PendingResponse::unary(200, Bytes::new(), Bytes::from(out)));
            }
        }
    });
    tx
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_run_with_listener_serves_live_http3_and_advertises_alt_svc() {
    let _guard = crate::lock_bridge();
    let (cert_file, key_file, cert_der) = generate_test_tls_files();

    let mut table = RouteTable::new();
    table.insert("POST", "/echo");
    table.insert("GET", "/stream");
    let router = Arc::new(Router::from_table(table).unwrap());
    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
    let collector_tx = spawn_echo_and_stream_worker();

    let listener = bind_tcp_with_free_udp_twin().await;
    let addr = listener.local_addr().unwrap();

    let config = Arc::new(ServerConfig {
        bind: addr,
        enable_public_realtime: true,
        payload_limits: PayloadLimits {
            max_body_size: 64,
            max_decompressed_size: 128,
        },
        tls: Some(TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            ..Default::default()
        }),
        http3: Http3Config {
            enabled: true,
            alt_svc_max_age: 7200,
            max_concurrent_bidi_streams: 64,
            keep_alive_interval_ms: 5_000,
            ..Default::default()
        },
        ..ServerConfig::default()
    });

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

    let reqwest_cert = reqwest::Certificate::from_der(&cert_der).unwrap();
    let https_client = reqwest::Client::builder()
        .add_root_certificate(reqwest_cert)
        .resolve("localhost", addr)
        .no_proxy()
        .build()
        .unwrap();

    let tcp_resp = https_client
        .post(format!("https://localhost:{}/echo", addr.port()))
        .body("via-tcp")
        .send()
        .await
        .unwrap();
    assert_eq!(tcp_resp.status(), reqwest::StatusCode::OK);
    let expected_alt_svc = format!("h3=\":{}\"; ma=7200", addr.port());
    assert_eq!(
        tcp_resp.headers().get("alt-svc").unwrap().to_str().unwrap(),
        expected_alt_svc
    );
    assert_eq!(
        tcp_resp.bytes().await.unwrap().as_ref(),
        b"h3-worker:via-tcp"
    );

    let (client_endpoint, mut send_req, driver_task) = connect_h3_client(addr, &cert_der).await;

    let unary_req = Request::builder()
        .method("POST")
        .uri("https://localhost/echo")
        .body(())
        .unwrap();
    let mut unary_stream = send_req.send_request(unary_req).await.unwrap();
    unary_stream
        .send_data(Bytes::from_static(b"via-h3"))
        .await
        .unwrap();
    unary_stream.finish().await.unwrap();

    let unary_resp = unary_stream.recv_response().await.unwrap();
    assert_eq!(unary_resp.status(), StatusCode::OK);
    assert_eq!(
        unary_resp.headers().get("alt-svc").unwrap(),
        expected_alt_svc.as_str()
    );
    let mut received = Vec::new();
    while let Some(mut chunk) = unary_stream.recv_data().await.unwrap() {
        use bytes::Buf as _;
        received.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(received, b"h3-worker:via-h3");

    let stream_req = Request::builder()
        .method("GET")
        .uri("https://localhost/stream")
        .body(())
        .unwrap();
    let mut h3_stream = send_req.send_request(stream_req).await.unwrap();
    h3_stream.finish().await.unwrap();

    let stream_resp = h3_stream.recv_response().await.unwrap();
    assert_eq!(stream_resp.status(), StatusCode::OK);
    let mut streamed = Vec::new();
    while let Some(mut chunk) = h3_stream.recv_data().await.unwrap() {
        use bytes::Buf as _;
        streamed.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(streamed, b"stream-1|stream-2");
    let trailers = h3_stream
        .recv_trailers()
        .await
        .unwrap()
        .expect("stream trailers expected");
    assert_eq!(trailers.get("x-stream-done").unwrap(), "yes");

    let sse_req = Request::builder()
        .method("GET")
        .uri("https://localhost/__vertebra/sse/news")
        .body(())
        .unwrap();
    let sse_stream = send_req.send_request(sse_req).await.unwrap();
    let (mut sse_stream, ()) = (sse_stream, ());
    sse_stream.finish().await.unwrap();
    let sse_resp = sse_stream.recv_response().await.unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert!(
        sse_resp.headers().get("connection").is_none(),
        "SSE HTTP/3 response must strip hop-by-hop connection header"
    );
    drop(sse_stream);

    drop(send_req);
    client_endpoint.close(0u32.into(), b"done");
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("server must drain cleanly on shutdown")
        .unwrap();
    let _ = driver_task.await;
}

/// Build a QUIC client endpoint that trusts `cert_der` and offers TLS 1.3 with `provider`.
fn quic_client_endpoint(
    cert_der: &[u8],
    provider: rustls::crypto::CryptoProvider,
) -> quinn::Endpoint {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(cert_der.to_vec()))
        .unwrap();
    let mut client_tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"h3".to_vec()];

    let quic_client_cfg = quinn::crypto::rustls::QuicClientConfig::try_from(client_tls).unwrap();
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quic_client_cfg)));
    endpoint
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_strict_tls_profile_restricts_http3_key_exchange_groups() {
    use rustls::crypto::aws_lc_rs::{default_provider, kx_group};

    let _guard = crate::lock_bridge();
    let (cert_file, key_file, cert_der) = generate_test_tls_files();

    let mut table = RouteTable::new();
    table.insert("POST", "/echo");
    let router = Arc::new(Router::from_table(table).unwrap());
    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
    let collector_tx = spawn_echo_and_stream_worker();

    let listener = bind_tcp_with_free_udp_twin().await;
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        tls: Some(TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            profile: TlsProfile::Strict,
            ..Default::default()
        }),
        http3: Http3Config {
            enabled: true,
            ..Default::default()
        },
        ..ServerConfig::default()
    });

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

    for rejected_group in [kx_group::X25519, kx_group::SECP256R1] {
        let endpoint = quic_client_endpoint(
            &cert_der,
            rustls::crypto::CryptoProvider {
                kx_groups: vec![rejected_group],
                ..default_provider()
            },
        );
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            endpoint.connect(addr, "localhost").unwrap(),
        )
        .await
        .expect("strict QUIC endpoint must answer the handshake")
        .expect_err("strict QUIC endpoint must refuse groups outside its list");
        assert!(
            matches!(&err, quinn::ConnectionError::ConnectionClosed(close) if close.error_code == quinn::TransportErrorCode::crypto(0x28)),
            "{:?}-only client must receive a handshake_failure alert, got {err:?}",
            rejected_group.name()
        );
    }

    for accepted_provider in [
        TlsProfile::Strict.crypto_provider(),
        rustls::crypto::CryptoProvider {
            kx_groups: vec![kx_group::SECP384R1],
            ..default_provider()
        },
    ] {
        let endpoint = quic_client_endpoint(&cert_der, accepted_provider);
        let conn = tokio::time::timeout(
            Duration::from_secs(5),
            endpoint.connect(addr, "localhost").unwrap(),
        )
        .await
        .expect("strict QUIC handshake must finish")
        .expect("strict QUIC endpoint must accept its own groups");
        let (mut driver, mut send_req) = h3::client::new(h3_quinn::Connection::new(conn))
            .await
            .unwrap();
        let driver_task = tokio::spawn(async move {
            let _ = futures_util::future::poll_fn(|cx| driver.poll_close(cx)).await;
        });

        let request = Request::builder()
            .method("POST")
            .uri("https://localhost/echo")
            .body(())
            .unwrap();
        let mut stream = send_req.send_request(request).await.unwrap();
        stream
            .send_data(Bytes::from_static(b"strict"))
            .await
            .unwrap();
        stream.finish().await.unwrap();
        let response = stream.recv_response().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut received = Vec::new();
        while let Some(mut chunk) = stream.recv_data().await.unwrap() {
            use bytes::Buf as _;
            received.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
        }
        assert_eq!(received, b"h3-worker:strict");

        drop(send_req);
        endpoint.close(0u32.into(), b"done");
        let _ = driver_task.await;
    }

    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("server must drain cleanly on shutdown")
        .unwrap();
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_http3_shutdown_drains_inflight_request() {
    let _guard = crate::lock_bridge();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (cert_file, key_file, cert_der) = generate_test_tls_files();

    let mut table = RouteTable::new();
    table.insert("GET", "/drain");
    let router = Arc::new(Router::from_table(table).unwrap());
    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));

    let (collector_tx, mut collector_rx) = mpsc::channel::<PendingRequest>(8);
    let started_tx = Arc::new(Notify::new());
    let release_tx = Arc::new(Notify::new());
    let started_worker = Arc::clone(&started_tx);
    let release_worker = Arc::clone(&release_tx);
    tokio::spawn(async move {
        while let Some(pending) = collector_rx.recv().await {
            started_worker.notify_one();
            release_worker.notified().await;
            let _ = pending.reply.send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::from_static(b"drained-ok"),
            ));
        }
    });

    let listener = bind_tcp_with_free_udp_twin().await;
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        tls: Some(TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            ..Default::default()
        }),
        http3: Http3Config {
            enabled: true,
            ..Default::default()
        },
        ..ServerConfig::default()
    });
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

    let (client_endpoint, mut send_req, driver_task) = connect_h3_client(addr, &cert_der).await;
    let req = Request::builder()
        .method("GET")
        .uri("https://localhost/drain")
        .body(())
        .unwrap();
    let mut stream = send_req.send_request(req).await.unwrap();
    stream.finish().await.unwrap();

    started_tx.notified().await;
    let _ = shutdown_tx.send(());
    release_tx.notify_one();

    let resp = tokio::time::timeout(Duration::from_secs(5), stream.recv_response())
        .await
        .expect("in-flight HTTP/3 response timed out during shutdown")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        use bytes::Buf as _;
        body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(body, b"drained-ok");

    drop(send_req);
    client_endpoint.close(0u32.into(), b"done");
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("server must finish draining after in-flight HTTP/3 request")
        .unwrap();
    let _ = driver_task.await;
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_run_with_listener_omits_alt_svc_when_http3_disabled_and_fails_loud_without_tls() {
    let _guard = crate::lock_bridge();
    let (cert_file, key_file, cert_der) = generate_test_tls_files();

    let mut table = RouteTable::new();
    table.insert("POST", "/echo");
    let router = Arc::new(Router::from_table(table).unwrap());
    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
    let collector_tx = spawn_echo_and_stream_worker();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let disabled_cfg = Arc::new(ServerConfig {
        bind: addr,
        tls: Some(TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            ..Default::default()
        }),
        http3: Http3Config {
            enabled: false,
            ..Default::default()
        },
        ..ServerConfig::default()
    });

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server::run_with_listener(
            listener,
            disabled_cfg,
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

    let reqwest_cert = reqwest::Certificate::from_der(&cert_der).unwrap();
    let https_client = reqwest::Client::builder()
        .add_root_certificate(reqwest_cert)
        .resolve("localhost", addr)
        .no_proxy()
        .build()
        .unwrap();

    let tcp_resp = https_client
        .post(format!("https://localhost:{}/echo", addr.port()))
        .body("no-h3")
        .send()
        .await
        .unwrap();
    assert_eq!(tcp_resp.status(), reqwest::StatusCode::OK);
    assert!(
        tcp_resp.headers().get("alt-svc").is_none(),
        "alt-svc must be omitted when http3.enabled is false"
    );
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("server must shut down within timeout")
        .unwrap();

    let fail_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let invalid_cfg = Arc::new(ServerConfig {
        bind: fail_listener.local_addr().unwrap(),
        tls: None,
        http3: Http3Config {
            enabled: true,
            ..Default::default()
        },
        ..ServerConfig::default()
    });
    let mut table = RouteTable::new();
    table.insert("POST", "/echo");
    let router = Arc::new(Router::from_table(table).unwrap());
    let (tx, _rx) = mpsc::channel(4);
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        server::run_with_listener(
            fail_listener,
            invalid_cfg,
            router,
            Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH)),
            vec![tx],
            std::future::pending::<()>(),
        ),
    )
    .await
    .expect("invalid HTTP/3 config without TLS must fail immediately");
    let err = res.expect_err("http3.enabled=true with tls=None must fail loud");
    assert!(
        err.to_string().contains("TLS"),
        "expected error mentioning TLS, got: {err}"
    );
}

fn build_test_tls_server_config() -> (
    rustls::ServerConfig,
    rustls::pki_types::CertificateDer<'static>,
) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = cert_params.self_signed(&key_pair).unwrap();
    let cert_der = rustls::pki_types::CertificateDer::from(cert.der().to_vec());
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(
        rustls::pki_types::PrivatePkcs8KeyDer::from(key_pair.serialize_der()),
    );
    let tls_config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert_der.clone()], key_der)
    .unwrap();
    (tls_config, cert_der)
}

async fn connect_webtransport_h3_client(
    addr: SocketAddr,
    cert_der: &[u8],
) -> (
    quinn::Endpoint,
    quinn::Connection,
    h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    tokio::task::JoinHandle<()>,
) {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(cert_der.to_vec()))
        .unwrap();
    let mut client_tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"h3".to_vec()];

    let quic_client_cfg = quinn::crypto::rustls::QuicClientConfig::try_from(client_tls).unwrap();
    let mut transport = quinn::TransportConfig::default();
    transport.datagram_receive_buffer_size(Some(65_536));
    transport.datagram_send_buffer_size(65_536);

    let mut quinn_client_cfg = quinn::ClientConfig::new(Arc::new(quic_client_cfg));
    quinn_client_cfg.transport_config(Arc::new(transport));

    let mut client_endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    client_endpoint.set_default_client_config(quinn_client_cfg);

    let conn = client_endpoint
        .connect(addr, "localhost")
        .unwrap()
        .await
        .unwrap();
    let (mut driver, send_req) = h3::client::builder()
        .enable_extended_connect(true)
        .enable_datagram(true)
        .build(h3_quinn::Connection::new(conn.clone()))
        .await
        .unwrap();
    let driver_task = tokio::spawn(async move {
        while futures_util::future::poll_fn(|cx| driver.inner.poll_control(cx))
            .await
            .is_ok()
        {}
    });
    (client_endpoint, conn, send_req, driver_task)
}

#[tokio::test]
async fn test_webtransport_connect_bidi_streams_datagrams_and_concurrent_h3() {
    use bytes::Buf as _;

    let (tls_config, cert_der) = build_test_tls_server_config();
    let h3_cfg = Http3Config {
        enabled: true,
        enable_webtransport: true,
        max_webtransport_sessions: 16,
        ..Default::default()
    };
    let quic_server_config = build_quic_server_config(tls_config, &h3_cfg).unwrap();
    let endpoint =
        quinn::Endpoint::server(quic_server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
    let local_addr = endpoint.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (session_closed_tx, session_closed_rx) = oneshot::channel::<()>();
    let session_closed_tx = Arc::new(std::sync::Mutex::new(Some(session_closed_tx)));

    let http_handler = Arc::new(|req: Request<Bytes>| async move {
        let mut out = b"h3-ok:".to_vec();
        out.extend_from_slice(req.body());
        Response::builder()
            .status(StatusCode::OK)
            .body(Either::<Full<Bytes>, FrameReceiver>::Left(Full::new(
                Bytes::from(out),
            )))
            .unwrap()
    });

    let wt_handler = Arc::new(move |session: WebTransportSession| {
        let session_closed_tx = Arc::clone(&session_closed_tx);
        tokio::spawn(async move {
            assert_eq!(session.path(), "/wt?room=1");
            assert!(
                session
                    .headers()
                    .iter()
                    .any(|(k, v)| k == b"x-wt-client" && v == b"yes")
            );
            for forged in [
                b"x-vertebra-mtls-subject".as_slice(),
                b"x-vertebra-mtls-sha256".as_slice(),
                b"x-client-ssl-san-uri".as_slice(),
            ] {
                assert!(
                    !session
                        .headers()
                        .iter()
                        .any(|(k, _)| k.as_slice() == forged),
                    "unverified identity header must be stripped when ingress_state is None"
                );
            }
            let session = Arc::new(session);

            let push_stream = session.open_bi().await.unwrap();
            push_stream.send(b"server-push").await.unwrap();
            push_stream.finish().await.unwrap();

            let s_bidi = Arc::clone(&session);
            let bidi_task = tokio::spawn(async move {
                while let Ok(stream) = s_bidi.accept_bi().await {
                    let payload = stream.recv(1024).await.unwrap();
                    let mut reply = b"echo:".to_vec();
                    reply.extend_from_slice(&payload);
                    stream.send(&reply).await.unwrap();
                    stream.finish().await.unwrap();
                }
            });

            let s_dgram = Arc::clone(&session);
            let dgram_task = tokio::spawn(async move {
                while let Ok(payload) = s_dgram.recv_datagram().await {
                    let mut reply = b"dgram:".to_vec();
                    reply.extend_from_slice(&payload);
                    let _ = s_dgram.send_datagram(&reply);
                }
            });

            let _ = tokio::join!(bidi_task, dgram_task);
            if let Some(tx) = session_closed_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
        });
    });

    let server_task = tokio::spawn(async move {
        serve_http3_with_webtransport(
            endpoint,
            h3_cfg,
            4096,
            http_handler,
            Some(wt_handler),
            shutdown_rx,
        )
        .await
        .unwrap();
    });

    let (client_endpoint, conn, mut send_req, driver_task) =
        connect_webtransport_h3_client(local_addr, cert_der.as_ref()).await;

    let mut connect_req = Request::builder()
        .method(http::Method::CONNECT)
        .uri("https://localhost/wt?room=1")
        .header("x-wt-client", "yes")
        .header("x-vertebra-mtls-subject", "CN=spoofed")
        .header("x-vertebra-mtls-sha256", "deadbeef")
        .header("x-client-ssl-san-uri", "spiffe://spoof/evil")
        .body(())
        .unwrap();
    connect_req
        .extensions_mut()
        .insert(h3::ext::Protocol::WEB_TRANSPORT);

    let mut connect_stream = send_req.send_request(connect_req).await.unwrap();
    let resp = connect_stream.recv_response().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let session_id = connect_stream.id().into_inner();

    let (mut client_send, mut client_recv) = conn.open_bi().await.unwrap();
    let hdr = encode_bidi_stream_header(session_id).unwrap();
    client_send.write_all(&hdr).await.unwrap();
    client_send.write_all(b"ping-bidi").await.unwrap();
    client_send.finish().unwrap();
    let echoed = client_recv.read_to_end(1024).await.unwrap();
    assert_eq!(echoed, b"echo:ping-bidi");

    let (_srv_send, mut srv_recv) = tokio::time::timeout(Duration::from_secs(5), conn.accept_bi())
        .await
        .expect("server-initiated bidi stream must arrive")
        .unwrap();
    let srv_raw = srv_recv.read_to_end(1024).await.unwrap();
    let mut srv_buf = Bytes::from(srv_raw);
    assert_eq!(
        decode_varint(&mut srv_buf).unwrap(),
        WEBTRANSPORT_BI_STREAM_TYPE
    );
    assert_eq!(decode_varint(&mut srv_buf).unwrap(), session_id);
    assert_eq!(srv_buf.as_ref(), b"server-push");

    let dgram = encode_quarter_stream_datagram(session_id, b"ping-dgram").unwrap();
    conn.send_datagram(dgram).unwrap();
    let echoed_dgram = tokio::time::timeout(Duration::from_secs(5), conn.read_datagram())
        .await
        .expect("echoed datagram must arrive")
        .unwrap();
    let (echoed_sid, echoed_payload) = decode_quarter_stream_datagram(echoed_dgram).unwrap();
    assert_eq!(echoed_sid, session_id);
    assert_eq!(echoed_payload.as_ref(), b"dgram:ping-dgram");

    let h3_req = Request::builder()
        .method("POST")
        .uri("https://localhost/echo")
        .body(())
        .unwrap();
    let mut h3_stream = send_req.send_request(h3_req).await.unwrap();
    h3_stream
        .send_data(Bytes::from_static(b"concurrent"))
        .await
        .unwrap();
    h3_stream.finish().await.unwrap();
    let h3_resp = h3_stream.recv_response().await.unwrap();
    assert_eq!(h3_resp.status(), StatusCode::OK);
    let mut h3_body = Vec::new();
    while let Some(mut chunk) = h3_stream.recv_data().await.unwrap() {
        h3_body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
    }
    assert_eq!(h3_body, b"h3-ok:concurrent");

    connect_stream.finish().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), session_closed_rx)
        .await
        .expect("WebTransport session task must exit after CONNECT stream finishes")
        .unwrap();

    drop(send_req);
    let _ = shutdown_tx.send(true);
    client_endpoint.close(0u32.into(), b"done");
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server must shut down cleanly")
        .unwrap();
    let _ = driver_task.await;
}

#[tokio::test]
async fn test_webtransport_connect_returns_501_when_disabled_or_unattached() {
    for enable_wt in [false, true] {
        let (tls_config, cert_der) = build_test_tls_server_config();
        let h3_cfg = Http3Config {
            enabled: true,
            enable_webtransport: enable_wt,
            ..Default::default()
        };
        let quic_server_config = build_quic_server_config(tls_config, &h3_cfg).unwrap();
        let endpoint =
            quinn::Endpoint::server(quic_server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
        let local_addr = endpoint.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let http_handler = Arc::new(|_req: Request<Bytes>| async move {
            Response::builder()
                .status(StatusCode::OK)
                .body(Either::<Full<Bytes>, FrameReceiver>::Left(Full::new(
                    Bytes::new(),
                )))
                .unwrap()
        });

        let wt_handler = enable_wt
            .then_some(None::<Arc<fn(WebTransportSession)>>)
            .flatten();
        let server_task = if !enable_wt {
            let sink = Arc::new(|_s: WebTransportSession| {});
            tokio::spawn(async move {
                serve_http3_with_webtransport(
                    endpoint,
                    h3_cfg,
                    1024,
                    http_handler,
                    Some(sink),
                    shutdown_rx,
                )
                .await
                .unwrap();
            })
        } else {
            tokio::spawn(async move {
                serve_http3_with_webtransport(
                    endpoint,
                    h3_cfg,
                    1024,
                    http_handler,
                    wt_handler,
                    shutdown_rx,
                )
                .await
                .unwrap();
            })
        };

        let (client_endpoint, _conn, mut send_req, driver_task) =
            connect_webtransport_h3_client(local_addr, cert_der.as_ref()).await;

        let mut connect_req = Request::builder()
            .method(http::Method::CONNECT)
            .uri("https://localhost/wt")
            .body(())
            .unwrap();
        connect_req
            .extensions_mut()
            .insert(h3::ext::Protocol::WEB_TRANSPORT);
        let mut connect_stream = send_req.send_request(connect_req).await.unwrap();
        let resp = connect_stream.recv_response().await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);

        drop(connect_stream);
        drop(send_req);
        let _ = shutdown_tx.send(true);
        client_endpoint.close(0u32.into(), b"done");
        tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server must shut down cleanly")
            .unwrap();
        let _ = driver_task.await;
    }
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_server_webtransport_connect_guards_shm_and_bridges_embedded_sink() {
    let _guard = crate::lock_bridge();
    let _ = BatchBridge::init(1);
    if let Some(bridge) = BatchBridge::get() {
        bridge.clear_webtransport_sink();
    }

    for topology in [Topology::Shm, Topology::Embedded] {
        let (cert_file, key_file, cert_der) = generate_test_tls_files();
        let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
        let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
        let collector_tx = spawn_echo_and_stream_worker();

        let listener = bind_tcp_with_free_udp_twin().await;
        let addr = listener.local_addr().unwrap();
        let config = Arc::new(ServerConfig {
            bind: addr,
            topology,
            tls: Some(TlsConfig {
                cert_path: cert_file.path().to_path_buf(),
                key_path: key_file.path().to_path_buf(),
                ..Default::default()
            }),
            http3: Http3Config {
                enabled: true,
                enable_webtransport: true,
                ..Default::default()
            },
            ..ServerConfig::default()
        });

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

        let (client_endpoint, _conn, mut send_req, driver_task) =
            connect_webtransport_h3_client(addr, cert_der.as_ref()).await;

        let mut connect_req = Request::builder()
            .method(http::Method::CONNECT)
            .uri("https://localhost/wt")
            .body(())
            .unwrap();
        connect_req
            .extensions_mut()
            .insert(h3::ext::Protocol::WEB_TRANSPORT);
        let mut connect_stream = send_req.send_request(connect_req).await.unwrap();
        let resp = connect_stream.recv_response().await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);

        drop(connect_stream);
        drop(send_req);
        let _ = shutdown_tx.send(());
        client_endpoint.close(0u32.into(), b"done");
        tokio::time::timeout(Duration::from_secs(5), server_handle)
            .await
            .expect("server must shut down cleanly")
            .unwrap();
        let _ = driver_task.await;
    }

    let bridge = BatchBridge::get().expect("bridge initialized");
    bridge.set_webtransport_sink(Arc::new(|session| {
        tokio::spawn(async move {
            let s_bidi = Arc::clone(&session);
            let bidi_task = tokio::spawn(async move {
                if let Ok(stream) = s_bidi.accept_bi().await {
                    let payload = Arc::clone(&stream).recv(1024).await.unwrap();
                    let mut reply = b"bridge:".to_vec();
                    reply.extend_from_slice(&payload);
                    Arc::clone(&stream).send(Bytes::from(reply)).await.unwrap();
                    stream.finish().await.unwrap();
                }
            });
            let s_dgram = Arc::clone(&session);
            let dgram_task = tokio::spawn(async move {
                if let Ok(payload) = Arc::clone(&s_dgram).recv_datagram().await {
                    let mut reply = b"bridge-dg:".to_vec();
                    reply.extend_from_slice(&payload);
                    let _ = s_dgram.send_datagram(&reply);
                }
            });
            let _ = tokio::join!(bidi_task, dgram_task);
        });
    }));

    let (cert_file, key_file, cert_der) = generate_test_tls_files();
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
    let collector_tx = spawn_echo_and_stream_worker();

    let listener = bind_tcp_with_free_udp_twin().await;
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        topology: Topology::Embedded,
        tls: Some(TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            ..Default::default()
        }),
        http3: Http3Config {
            enabled: true,
            enable_webtransport: true,
            ..Default::default()
        },
        ..ServerConfig::default()
    });

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

    let (client_endpoint, conn, mut send_req, driver_task) =
        connect_webtransport_h3_client(addr, cert_der.as_ref()).await;

    let mut connect_req = Request::builder()
        .method(http::Method::CONNECT)
        .uri("https://localhost/wt-bridge")
        .body(())
        .unwrap();
    connect_req
        .extensions_mut()
        .insert(h3::ext::Protocol::WEB_TRANSPORT);
    let mut connect_stream = send_req.send_request(connect_req).await.unwrap();
    let resp = connect_stream.recv_response().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let session_id = connect_stream.id().into_inner();

    let (mut client_send, mut client_recv) = conn.open_bi().await.unwrap();
    let hdr = encode_bidi_stream_header(session_id).unwrap();
    client_send.write_all(&hdr).await.unwrap();
    client_send.write_all(b"ping").await.unwrap();
    client_send.finish().unwrap();
    let echoed = client_recv.read_to_end(1024).await.unwrap();
    assert_eq!(echoed, b"bridge:ping");

    let dgram = encode_quarter_stream_datagram(session_id, b"dg").unwrap();
    conn.send_datagram(dgram).unwrap();
    let echoed_dgram = tokio::time::timeout(Duration::from_secs(5), conn.read_datagram())
        .await
        .expect("bridge datagram echo must arrive")
        .unwrap();
    let (echoed_sid, echoed_payload) = decode_quarter_stream_datagram(echoed_dgram).unwrap();
    assert_eq!(echoed_sid, session_id);
    assert_eq!(echoed_payload.as_ref(), b"bridge-dg:dg");

    bridge.clear_webtransport_sink();
    drop(connect_stream);
    drop(send_req);
    let _ = shutdown_tx.send(());
    client_endpoint.close(0u32.into(), b"done");
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("server must shut down cleanly")
        .unwrap();
    let _ = driver_task.await;
}

#[tokio::test]
async fn http3_disconnect_drops_streaming_response_body_promptly() {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = cert_params.self_signed(&key_pair).unwrap();
    let cert_der = rustls::pki_types::CertificateDer::from(cert.der().to_vec());
    let key_der = rustls::pki_types::PrivateKeyDer::try_from(key_pair.serialize_der()).unwrap();

    let mut tls_config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .unwrap();
    tls_config.alpn_protocols = vec![b"h3".to_vec()];

    let h3_cfg = Http3Config {
        enabled: true,
        alt_svc_max_age: 86_400,
        max_concurrent_bidi_streams: 128,
        keep_alive_interval_ms: 5_000,
        ..Default::default()
    };

    let quic_server_config = build_quic_server_config(tls_config, &h3_cfg).unwrap();
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let endpoint = quinn::Endpoint::server(quic_server_config, bind_addr).unwrap();
    let local_addr = endpoint.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
    let dropped_tx = Arc::new(std::sync::Mutex::new(Some(dropped_tx)));
    let handler = Arc::new(move |_req: Request<Bytes>| {
        let dropped_tx = Arc::clone(&dropped_tx);
        async move {
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(8);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(Frame::data(Bytes::from_static(b"first-chunk"))))
                    .await;
                tx.closed().await;
                if let Some(signal) = dropped_tx.lock().unwrap().take() {
                    let _ = signal.send(());
                }
            });
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/plain")
                .body(Either::<Full<Bytes>, FrameReceiver>::Right(
                    FrameReceiver::new(rx),
                ))
                .unwrap()
        }
    });

    let server_task = tokio::spawn(async move {
        serve_http3_endpoint(
            endpoint,
            local_addr.port(),
            h3_cfg,
            16,
            handler,
            shutdown_rx,
        )
        .await
        .unwrap();
    });

    let (client_endpoint, mut send_req, driver_task) =
        connect_h3_client(local_addr, cert_der.as_ref()).await;
    let req = Request::builder()
        .method("GET")
        .uri("https://localhost/slow-stream")
        .body(())
        .unwrap();
    let mut h3_stream = send_req.send_request(req).await.unwrap();
    h3_stream.finish().await.unwrap();

    let resp = h3_stream.recv_response().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let first = h3_stream.recv_data().await.unwrap().unwrap();
    use bytes::Buf as _;
    let mut first_buf = first;
    assert_eq!(
        first_buf.copy_to_bytes(first_buf.remaining()).as_ref(),
        b"first-chunk"
    );

    drop(h3_stream);
    drop(send_req);
    client_endpoint.close(0u32.into(), b"client-disconnect");

    tokio::time::timeout(Duration::from_millis(250), dropped_rx)
        .await
        .expect("HTTP/3 QUIC disconnect must drop streaming FrameReceiver promptly")
        .unwrap();

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    let _ = driver_task.await;
}

async fn accept_wt_uni_stream(
    conn: &quinn::Connection,
    session_id: u64,
    retained_ctrl_streams: &mut Vec<quinn::RecvStream>,
) -> quinn::RecvStream {
    async fn read_quic_varint(recv: &mut quinn::RecvStream) -> u64 {
        let mut first = [0u8; 1];
        recv.read_exact(&mut first).await.unwrap();
        let len = 1usize << (first[0] >> 6);
        let mut raw = [0u8; 8];
        raw[8 - len] = first[0] & 0x3f;
        if len > 1 {
            recv.read_exact(&mut raw[(8 - len + 1)..]).await.unwrap();
        }
        u64::from_be_bytes(raw)
    }

    loop {
        let mut stream = tokio::time::timeout(Duration::from_secs(3), conn.accept_uni())
            .await
            .expect("uni stream accept timed out")
            .unwrap();
        let stream_type = read_quic_varint(&mut stream).await;
        if stream_type == WEBTRANSPORT_UNI_STREAM_TYPE {
            let decoded_sid = read_quic_varint(&mut stream).await;
            assert_eq!(decoded_sid, session_id);
            return stream;
        }
        retained_ctrl_streams.push(stream);
    }
}

async fn connect_webtransport_h3_client_raw_uni(
    addr: SocketAddr,
    cert_der: &[u8],
) -> (
    quinn::Endpoint,
    quinn::Connection,
    h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(cert_der.to_vec()))
        .unwrap();
    let mut client_tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    client_tls.alpn_protocols = vec![b"h3".to_vec()];

    let quic_client_cfg = quinn::crypto::rustls::QuicClientConfig::try_from(client_tls).unwrap();
    let mut transport = quinn::TransportConfig::default();
    transport.datagram_receive_buffer_size(Some(65_536));
    transport.datagram_send_buffer_size(65_536);

    let mut quinn_client_cfg = quinn::ClientConfig::new(Arc::new(quic_client_cfg));
    quinn_client_cfg.transport_config(Arc::new(transport));

    let mut client_endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    client_endpoint.set_default_client_config(quinn_client_cfg);

    let conn = client_endpoint
        .connect(addr, "localhost")
        .unwrap()
        .await
        .unwrap();
    let (driver, send_req) = h3::client::builder()
        .enable_extended_connect(true)
        .enable_datagram(true)
        .build(h3_quinn::Connection::new(conn.clone()))
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let driver_task = tokio::spawn(async move {
        let _keep_alive = driver;
        let _ = stop_rx.await;
    });
    (client_endpoint, conn, send_req, stop_tx, driver_task)
}

#[tokio::test]
async fn test_webtransport_unidirectional_streams_roundtrip_and_controls() {
    let (tls_config, cert_der) = build_test_tls_server_config();
    let h3_cfg = Http3Config {
        enabled: true,
        enable_webtransport: true,
        max_webtransport_sessions: 16,
        ..Default::default()
    };
    let quic_server_config = build_quic_server_config(tls_config, &h3_cfg).unwrap();
    let endpoint =
        quinn::Endpoint::server(quic_server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
    let local_addr = endpoint.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let stop_tx = Arc::new(std::sync::Mutex::new(Some(stop_tx)));
    let (reset_go_tx, reset_go_rx) = oneshot::channel::<()>();
    let reset_go_rx = Arc::new(tokio::sync::Mutex::new(Some(reset_go_rx)));

    let http_handler = Arc::new(|_req: Request<Bytes>| async move {
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Either::<Full<Bytes>, FrameReceiver>::Left(Full::new(
                Bytes::new(),
            )))
            .unwrap()
    });

    let wt_handler = Arc::new(move |session: WebTransportSession| {
        let stop_tx = Arc::clone(&stop_tx);
        let reset_go_rx = Arc::clone(&reset_go_rx);
        tokio::spawn(async move {
            let client_uni = session.accept_uni().await.unwrap();
            let first = client_uni.recv(1024).await.unwrap();
            let eof = client_uni.recv(1024).await.unwrap();
            assert!(eof.is_empty());

            let server_uni = session.open_uni().await.unwrap();
            let mut reply = b"uni-echo:".to_vec();
            reply.extend_from_slice(&first);
            server_uni.send(&reply).await.unwrap();
            server_uni.finish().await.unwrap();

            let stopped_uni = session.accept_uni().await.unwrap();
            let partial = stopped_uni.recv(1024).await.unwrap();
            assert_eq!(partial.as_ref(), b"partial");
            stopped_uni.stop_sending(0x2a).await;
            if let Some(tx) = stop_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }

            let reset_uni = session.open_uni().await.unwrap();
            reset_uni.send(b"before-reset").await.unwrap();
            if let Some(rx) = reset_go_rx.lock().await.take() {
                let _ = rx.await;
            }
            reset_uni.reset(0x3b).await;

            let _ = session.accept_uni().await;
        });
    });

    let server_task = tokio::spawn(async move {
        serve_http3_with_webtransport(
            endpoint,
            h3_cfg,
            4096,
            http_handler,
            Some(wt_handler),
            shutdown_rx,
        )
        .await
        .unwrap();
    });

    let (client_endpoint, conn, mut send_req, driver_stop_tx, driver_task) =
        connect_webtransport_h3_client_raw_uni(local_addr, cert_der.as_ref()).await;

    let mut connect_req = Request::builder()
        .method(http::Method::CONNECT)
        .uri("https://localhost/wt-uni")
        .body(())
        .unwrap();
    connect_req
        .extensions_mut()
        .insert(h3::ext::Protocol::WEB_TRANSPORT);
    let mut connect_stream = send_req.send_request(connect_req).await.unwrap();
    let resp = connect_stream.recv_response().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let session_id = connect_stream.id().into_inner();

    let mut client_uni = conn.open_uni().await.unwrap();
    let hdr = encode_uni_stream_header(session_id).unwrap();
    client_uni.write_all(&hdr).await.unwrap();
    client_uni.write_all(b"hello-uni").await.unwrap();
    client_uni.finish().unwrap();

    let mut retained_ctrl_streams = Vec::new();
    let mut srv_uni = accept_wt_uni_stream(&conn, session_id, &mut retained_ctrl_streams).await;
    let srv_raw = tokio::time::timeout(Duration::from_secs(3), srv_uni.read_to_end(1024))
        .await
        .expect("server uni read_to_end must complete")
        .unwrap();
    assert_eq!(srv_raw.as_slice(), b"uni-echo:hello-uni");

    let mut client_uni_stop = conn.open_uni().await.unwrap();
    client_uni_stop.write_all(&hdr[..2]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    client_uni_stop.write_all(&hdr[2..]).await.unwrap();
    client_uni_stop.write_all(b"partial").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), stop_rx)
        .await
        .unwrap()
        .unwrap();
    let stop_res = tokio::time::timeout(Duration::from_secs(3), client_uni_stop.stopped())
        .await
        .expect("client must observe stop_sending")
        .unwrap();
    assert!(stop_res.is_some());

    let mut srv_uni_reset =
        accept_wt_uni_stream(&conn, session_id, &mut retained_ctrl_streams).await;
    let mut prefix_buf = [0u8; 12];
    srv_uni_reset.read_exact(&mut prefix_buf).await.unwrap();
    assert_eq!(&prefix_buf, b"before-reset");
    let _ = reset_go_tx.send(());
    let reset_err = tokio::time::timeout(Duration::from_secs(3), srv_uni_reset.read_to_end(1024))
        .await
        .expect("reset server uni read_to_end must complete")
        .expect_err("reset server uni stream must yield ReadError::Reset");
    assert_eq!(
        reset_err,
        quinn::ReadToEndError::Read(quinn::ReadError::Reset(0x3bu32.into()))
    );

    drop(connect_stream);
    drop(send_req);
    let _ = driver_stop_tx.send(());
    let _ = shutdown_tx.send(true);
    client_endpoint.close(0u32.into(), b"done");
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server must shut down cleanly")
        .unwrap();
    let _ = driver_task.await;
}

#[tokio::test]
async fn test_server_webtransport_shm_multiworker_streams_and_datagrams() {
    use std::collections::{HashMap, HashSet};
    use tokio_util::sync::CancellationToken;
    use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
    use vertebra_core::router::WEBTRANSPORT_HANDLER_ID;
    use vertebra_core::transport::Transport;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};
    use vertebra_core::webtransport_ipc::{
        WT_OUT_OPEN_BI, WT_OUT_OPEN_UNI, WtInboundOp, decode_wt_in_op, encode_wt_out_close,
        encode_wt_out_datagram, encode_wt_out_open_stream, encode_wt_out_stream_data,
    };
    use vertebra_http::dispatcher::ShmDispatcher;
    use vertebra_http::dispatcher::shm_reader::ResponseReaderRegistry;

    struct WorkerSession {
        open_request_id: u64,
        bidi_streams: HashSet<u64>,
        uni_buffers: HashMap<u64, Vec<u8>>,
        pending_uni_reply: Option<Vec<u8>>,
    }

    fn spawn_mock_wt_shm_worker(
        pair: Arc<RingPair>,
        worker_idx: usize,
        handled_by: Arc<std::sync::Mutex<Vec<(usize, String)>>>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        tokio::task::spawn_blocking(move || {
            let transport = Transport::new_shared_memory(pair);
            let mut sessions: HashMap<u64, WorkerSession> = HashMap::new();
            let mut uni_seq: u64 = 1;
            let mut bi_seq: u64 = 1;
            let mut uni_req_to_conn: HashMap<u64, u64> = HashMap::new();
            let mut bi_req_to_conn: HashMap<u64, u64> = HashMap::new();

            while !shutdown.is_cancelled() {
                let Some(batch) = transport.poll_batch(Duration::from_millis(20)) else {
                    continue;
                };
                for idx in 0..batch.len() {
                    let node = batch.node(idx);
                    if node.handler_id != WEBTRANSPORT_HANDLER_ID {
                        let _ =
                            transport.send_response_blocking(node.correlation_id, 404, b"", b"");
                        let _ = transport.notify_response();
                        continue;
                    }
                    let req_id = node.correlation_id;
                    let path = batch.path(idx).to_string();
                    let body = batch.body(idx);
                    match decode_wt_in_op(body) {
                        Some(WtInboundOp::Open { wt_conn_id, .. }) => {
                            handled_by.lock().unwrap().push((worker_idx, path.clone()));
                            if path == "/wt-reject" {
                                let _ = transport.send_response_blocking(
                                    req_id,
                                    501,
                                    b"",
                                    b"Not Implemented",
                                );
                                let _ = transport.notify_response();
                                continue;
                            }
                            let _ = transport.send_stream_frame_blocking(
                                req_id,
                                200,
                                FLAG_STREAMING | FLAG_HEADERS_SENT,
                                b"",
                                b"",
                            );
                            let _ = transport.notify_response();
                            sessions.insert(
                                wt_conn_id,
                                WorkerSession {
                                    open_request_id: req_id,
                                    bidi_streams: HashSet::new(),
                                    uni_buffers: HashMap::new(),
                                    pending_uni_reply: None,
                                },
                            );
                            bi_seq += 1;
                            bi_req_to_conn.insert(bi_seq, wt_conn_id);
                            let open_bi = encode_wt_out_open_stream(WT_OUT_OPEN_BI, bi_seq);
                            let _ = transport.send_stream_frame_blocking(
                                req_id,
                                200,
                                FLAG_STREAMING,
                                b"",
                                &open_bi,
                            );
                            let _ = transport.notify_response();
                        }
                        Some(WtInboundOp::BiOpen {
                            wt_conn_id,
                            stream_id,
                        }) => {
                            if let Some(sess) = sessions.get_mut(&wt_conn_id) {
                                sess.bidi_streams.insert(stream_id);
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::UniOpen {
                            wt_conn_id,
                            stream_id,
                        }) => {
                            if let Some(sess) = sessions.get_mut(&wt_conn_id) {
                                sess.uni_buffers.insert(stream_id, Vec::new());
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::StreamData {
                            wt_conn_id,
                            stream_id,
                            fin,
                            data,
                        }) => {
                            if let Some(sess) = sessions.get_mut(&wt_conn_id) {
                                if sess.bidi_streams.contains(&stream_id) {
                                    let payload = if data.is_empty() {
                                        Vec::new()
                                    } else {
                                        let mut p = b"shm-bi:".to_vec();
                                        p.extend_from_slice(data);
                                        p
                                    };
                                    let frame = encode_wt_out_stream_data(stream_id, fin, &payload);
                                    let _ = transport.send_stream_frame_blocking(
                                        sess.open_request_id,
                                        200,
                                        FLAG_STREAMING,
                                        b"",
                                        &frame,
                                    );
                                    let _ = transport.notify_response();
                                } else if let Some(buf) = sess.uni_buffers.get_mut(&stream_id) {
                                    buf.extend_from_slice(data);
                                    if fin {
                                        let collected =
                                            sess.uni_buffers.remove(&stream_id).unwrap_or_default();
                                        let mut reply = b"shm-uni:".to_vec();
                                        reply.extend_from_slice(&collected);
                                        sess.pending_uni_reply = Some(reply);
                                        uni_seq += 1;
                                        uni_req_to_conn.insert(uni_seq, wt_conn_id);
                                        let open_uni =
                                            encode_wt_out_open_stream(WT_OUT_OPEN_UNI, uni_seq);
                                        let _ = transport.send_stream_frame_blocking(
                                            sess.open_request_id,
                                            200,
                                            FLAG_STREAMING,
                                            b"",
                                            &open_uni,
                                        );
                                        let _ = transport.notify_response();
                                    }
                                }
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::ServerBiOpened {
                            wt_conn_id,
                            req_seq_id,
                            stream_id,
                            ok,
                            ..
                        }) => {
                            if ok
                                && bi_req_to_conn.remove(&req_seq_id) == Some(wt_conn_id)
                                && let Some(sess) = sessions.get(&wt_conn_id)
                            {
                                let frame =
                                    encode_wt_out_stream_data(stream_id, true, b"shm-srv-bi");
                                let _ = transport.send_stream_frame_blocking(
                                    sess.open_request_id,
                                    200,
                                    FLAG_STREAMING,
                                    b"",
                                    &frame,
                                );
                                let _ = transport.notify_response();
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::ServerUniOpened {
                            wt_conn_id,
                            req_seq_id,
                            stream_id,
                            ok,
                            ..
                        }) => {
                            if ok
                                && uni_req_to_conn.remove(&req_seq_id) == Some(wt_conn_id)
                                && let Some(sess) = sessions.get_mut(&wt_conn_id)
                            {
                                let data = sess.pending_uni_reply.take().unwrap_or_default();
                                let frame = encode_wt_out_stream_data(stream_id, true, &data);
                                let _ = transport.send_stream_frame_blocking(
                                    sess.open_request_id,
                                    200,
                                    FLAG_STREAMING,
                                    b"",
                                    &frame,
                                );
                                let _ = transport.notify_response();
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::Datagram {
                            wt_conn_id,
                            payload,
                        }) => {
                            if let Some(sess) = sessions.get(&wt_conn_id) {
                                let mut reply = b"shm-dg:".to_vec();
                                reply.extend_from_slice(payload);
                                let frame = encode_wt_out_datagram(&reply);
                                let _ = transport.send_stream_frame_blocking(
                                    sess.open_request_id,
                                    200,
                                    FLAG_STREAMING,
                                    b"",
                                    &frame,
                                );
                                let _ = transport.notify_response();
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::Close { wt_conn_id, .. }) => {
                            if let Some(sess) = sessions.remove(&wt_conn_id) {
                                let close = encode_wt_out_close(0, "");
                                let _ = transport.send_stream_frame_blocking(
                                    sess.open_request_id,
                                    200,
                                    FLAG_STREAMING | FLAG_FINAL,
                                    b"",
                                    &close,
                                );
                                let _ = transport.notify_response();
                            }
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                        Some(WtInboundOp::StreamReset { .. }) | None => {
                            let _ = transport.send_response_blocking(req_id, 204, b"", b"");
                        }
                    }
                    let _ = transport.notify_response();
                }
            }
        })
    }

    let pair0 = Arc::new(RingPair::create(RingPairConfig::compact()).unwrap());
    let pair1 = Arc::new(RingPair::create(RingPairConfig::compact()).unwrap());
    let shm = ShmDispatcher::new(
        vec![Arc::clone(&pair0), Arc::clone(&pair1)],
        64,
        DEFAULT_STREAM_QUEUE_DEPTH,
    );
    let dispatcher = Arc::new(Dispatcher::from_shm(Arc::clone(&shm)));
    let shm_shutdown = CancellationToken::new();
    let _shm_drop_guard = shm_shutdown.clone().drop_guard();
    let readers = ResponseReaderRegistry::spawn_all(
        vec![Arc::clone(&pair0), Arc::clone(&pair1)],
        Arc::clone(&dispatcher),
        shm_shutdown.clone(),
    );
    let handled_by = Arc::new(std::sync::Mutex::new(Vec::new()));
    let w0 = spawn_mock_wt_shm_worker(pair0, 0, Arc::clone(&handled_by), shm_shutdown.clone());
    let w1 = spawn_mock_wt_shm_worker(pair1, 1, Arc::clone(&handled_by), shm_shutdown.clone());

    let (cert_file, key_file, cert_der) = generate_test_tls_files();
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let listener = bind_tcp_with_free_udp_twin().await;
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        topology: Topology::Shm,
        tls: Some(TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            ..Default::default()
        }),
        http3: Http3Config {
            enabled: true,
            enable_webtransport: true,
            ..Default::default()
        },
        ..ServerConfig::default()
    });

    let (server_shutdown_tx, server_shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server::run_with_listener(
            listener,
            config,
            router,
            dispatcher,
            Vec::new(),
            async move {
                let _ = server_shutdown_rx.await;
            },
        )
        .await
        .unwrap();
    });

    let (client_endpoint, conn, mut send_req, driver_stop_tx, driver_task) =
        connect_webtransport_h3_client_raw_uni(addr, cert_der.as_ref()).await;

    let mut reject_req = Request::builder()
        .method(http::Method::CONNECT)
        .uri("https://localhost/wt-reject")
        .body(())
        .unwrap();
    reject_req
        .extensions_mut()
        .insert(h3::ext::Protocol::WEB_TRANSPORT);
    let mut reject_stream = send_req.send_request(reject_req).await.unwrap();
    let reject_resp = reject_stream.recv_response().await.unwrap();
    assert_eq!(reject_resp.status(), StatusCode::NOT_IMPLEMENTED);
    drop(reject_stream);

    let mut connect_req = Request::builder()
        .method(http::Method::CONNECT)
        .uri("https://localhost/wt-shm")
        .body(())
        .unwrap();
    connect_req
        .extensions_mut()
        .insert(h3::ext::Protocol::WEB_TRANSPORT);
    let mut connect_stream = send_req.send_request(connect_req).await.unwrap();
    let resp = connect_stream.recv_response().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let session_id = connect_stream.id().into_inner();

    let (_srv_bi_send, mut srv_bi_recv) =
        tokio::time::timeout(Duration::from_secs(5), conn.accept_bi())
            .await
            .expect("SHM server bidi stream must arrive")
            .unwrap();
    let srv_bi_raw = srv_bi_recv.read_to_end(1024).await.unwrap();
    let mut srv_bi_buf = Bytes::from(srv_bi_raw);
    assert_eq!(
        decode_varint(&mut srv_bi_buf).unwrap(),
        WEBTRANSPORT_BI_STREAM_TYPE
    );
    assert_eq!(decode_varint(&mut srv_bi_buf).unwrap(), session_id);
    assert_eq!(srv_bi_buf.as_ref(), b"shm-srv-bi");

    let (mut client_send, mut client_recv) = conn.open_bi().await.unwrap();
    let bi_hdr = encode_bidi_stream_header(session_id).unwrap();
    client_send.write_all(&bi_hdr).await.unwrap();
    client_send.write_all(b"ping").await.unwrap();
    client_send.finish().unwrap();
    let bi_echoed = client_recv.read_to_end(1024).await.unwrap();
    assert_eq!(bi_echoed, b"shm-bi:ping");

    let mut client_uni = conn.open_uni().await.unwrap();
    let uni_hdr = encode_uni_stream_header(session_id).unwrap();
    client_uni.write_all(&uni_hdr).await.unwrap();
    client_uni.write_all(b"hello").await.unwrap();
    client_uni.finish().unwrap();

    let mut retained_ctrl_streams = Vec::new();
    let mut srv_uni_recv =
        accept_wt_uni_stream(&conn, session_id, &mut retained_ctrl_streams).await;
    let srv_uni_raw = tokio::time::timeout(Duration::from_secs(3), srv_uni_recv.read_to_end(1024))
        .await
        .expect("SHM server uni read_to_end must complete")
        .unwrap();
    assert_eq!(srv_uni_raw.as_slice(), b"shm-uni:hello");

    let dgram = encode_quarter_stream_datagram(session_id, b"dg").unwrap();
    conn.send_datagram(dgram).unwrap();
    let echoed_dgram = tokio::time::timeout(Duration::from_secs(5), conn.read_datagram())
        .await
        .expect("SHM datagram echo must arrive")
        .unwrap();
    let (echoed_sid, echoed_payload) = decode_quarter_stream_datagram(echoed_dgram).unwrap();
    assert_eq!(echoed_sid, session_id);
    assert_eq!(echoed_payload.as_ref(), b"shm-dg:dg");

    let distinct_workers: HashSet<usize> =
        handled_by.lock().unwrap().iter().map(|(w, _)| *w).collect();
    assert_eq!(
        distinct_workers.len(),
        2,
        "2 WebTransport sessions should pin across both SHM workers: {:?}",
        *handled_by.lock().unwrap()
    );

    drop(connect_stream);
    drop(send_req);
    let _ = driver_stop_tx.send(());
    let _ = server_shutdown_tx.send(());
    client_endpoint.close(0u32.into(), b"done");
    tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("server must shut down cleanly")
        .unwrap();
    let _ = driver_task.await;
    shm_shutdown.cancel();
    readers.stop_and_join_all().await;
    let _ = w0.await;
    let _ = w1.await;
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_shared_max_connections_does_not_starve_tcp_or_http3() {
    use bytes::Buf as _;

    let _guard = crate::lock_bridge();
    let (cert_file, key_file, cert_der) = generate_test_tls_files();

    // max_connections == 1 with HTTP/3 enabled must not starve either HTTP/3 or TCP.
    {
        let mut table = RouteTable::new();
        table.insert("POST", "/echo");
        let router = Arc::new(Router::from_table(table).unwrap());
        let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
        let collector_tx = spawn_echo_and_stream_worker();

        let listener = bind_tcp_with_free_udp_twin().await;
        let addr = listener.local_addr().unwrap();
        let config = Arc::new(ServerConfig {
            bind: addr,
            max_connections: 1,
            tls: Some(TlsConfig {
                cert_path: cert_file.path().to_path_buf(),
                key_path: key_file.path().to_path_buf(),
                ..Default::default()
            }),
            http3: Http3Config {
                enabled: true,
                alt_svc_max_age: 3600,
                max_concurrent_bidi_streams: 16,
                keep_alive_interval_ms: 0,
                ..Default::default()
            },
            ..ServerConfig::default()
        });
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

        let (h3_ep, mut send_req, driver_task) =
            tokio::time::timeout(Duration::from_secs(5), connect_h3_client(addr, &cert_der))
                .await
                .expect("HTTP/3 client must connect when max_connections=1");
        let req = Request::builder()
            .method("POST")
            .uri("https://localhost/echo")
            .body(())
            .unwrap();
        let mut stream = send_req.send_request(req).await.unwrap();
        stream.send_data(Bytes::from_static(b"h3-1")).await.unwrap();
        stream.finish().await.unwrap();
        let resp = stream.recv_response().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let mut body = Vec::new();
        while let Some(mut chunk) = stream.recv_data().await.unwrap() {
            body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
        }
        assert_eq!(body, b"h3-worker:h3-1");
        drop(send_req);
        h3_ep.close(0u32.into(), b"done");
        let _ = driver_task.await;

        let reqwest_cert = reqwest::Certificate::from_der(&cert_der).unwrap();
        let https_client = reqwest::Client::builder()
            .add_root_certificate(reqwest_cert)
            .resolve("localhost", addr)
            .http1_only()
            .no_proxy()
            .build()
            .unwrap();
        let tcp_resp = tokio::time::timeout(
            Duration::from_secs(5),
            https_client
                .post(format!("https://localhost:{}/echo", addr.port()))
                .header("connection", "close")
                .body("tcp-1")
                .send(),
        )
        .await
        .expect("TCP HTTPS client must connect when max_connections=1")
        .unwrap();
        assert_eq!(tcp_resp.status(), reqwest::StatusCode::OK);
        assert_eq!(tcp_resp.bytes().await.unwrap().as_ref(), b"h3-worker:tcp-1");

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), server_handle)
            .await
            .expect("server must shut down cleanly")
            .unwrap();
    }

    // max_connections == 2 with HTTP/3 enabled allows 2 concurrent connections on either listener.
    {
        let mut table = RouteTable::new();
        table.insert("POST", "/echo");
        table.insert("GET", "/hold");
        let router = Arc::new(Router::from_table(table).unwrap());
        let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
        let (collector_tx, mut collector_rx) = mpsc::channel::<PendingRequest>(16);
        let worker_handle = tokio::spawn(async move {
            let mut held: Vec<PendingRequest> = Vec::new();
            while let Some(pending) = collector_rx.recv().await {
                if pending.path_and_query.path() == "/hold" {
                    held.push(pending);
                    if held.len() == 2 {
                        for req in held.drain(..) {
                            let _ = req.reply.send(PendingResponse::unary(
                                200,
                                Bytes::new(),
                                Bytes::from_static(b"held-ok"),
                            ));
                        }
                    }
                } else {
                    let _ = pending.reply.send(PendingResponse::unary(
                        200,
                        Bytes::new(),
                        Bytes::from_static(b"ok"),
                    ));
                }
            }
        });

        let listener = bind_tcp_with_free_udp_twin().await;
        let addr = listener.local_addr().unwrap();
        let config = Arc::new(ServerConfig {
            bind: addr,
            max_connections: 2,
            tls: Some(TlsConfig {
                cert_path: cert_file.path().to_path_buf(),
                key_path: key_file.path().to_path_buf(),
                ..Default::default()
            }),
            http3: Http3Config {
                enabled: true,
                alt_svc_max_age: 3600,
                max_concurrent_bidi_streams: 16,
                keep_alive_interval_ms: 0,
                ..Default::default()
            },
            ..ServerConfig::default()
        });
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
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

        let (h3_ep1, mut send_req1, driver1) =
            tokio::time::timeout(Duration::from_secs(5), connect_h3_client(addr, &cert_der))
                .await
                .expect("1st H3 connection must succeed");
        let (h3_ep2, mut send_req2, driver2) =
            tokio::time::timeout(Duration::from_secs(5), connect_h3_client(addr, &cert_der))
                .await
                .expect("2nd concurrent H3 connection must succeed");

        for send_req in [&mut send_req1, &mut send_req2] {
            let req = Request::builder()
                .method("POST")
                .uri("https://localhost/echo")
                .body(())
                .unwrap();
            let mut stream = send_req.send_request(req).await.unwrap();
            stream.finish().await.unwrap();
            let resp = stream.recv_response().await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            while let Some(mut chunk) = stream.recv_data().await.unwrap() {
                let _ = chunk.copy_to_bytes(chunk.remaining());
            }
        }

        let h3_ep3 = quic_client_endpoint(&cert_der, rustls::crypto::aws_lc_rs::default_provider());
        let refused = tokio::time::timeout(
            Duration::from_secs(3),
            h3_ep3.connect(addr, "localhost").unwrap(),
        )
        .await
        .expect("3rd QUIC connect must resolve with refusal, not hang");
        assert!(
            refused.is_err(),
            "3rd concurrent QUIC connection must be refused when max_connections=2"
        );
        h3_ep3.close(0u32.into(), b"done");

        drop(send_req1);
        drop(send_req2);
        h3_ep1.close(0u32.into(), b"done");
        h3_ep2.close(0u32.into(), b"done");
        let _ = driver1.await;
        let _ = driver2.await;

        let make_tcp_client = || {
            let cert = reqwest::Certificate::from_der(&cert_der).unwrap();
            reqwest::Client::builder()
                .add_root_certificate(cert)
                .resolve("localhost", addr)
                .http1_only()
                .no_proxy()
                .build()
                .unwrap()
        };
        let c1 = make_tcp_client();
        let c2 = make_tcp_client();
        let url = format!("https://localhost:{}/hold", addr.port());
        let (r1, r2) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                c1.get(&url).header("connection", "close").send(),
                c2.get(&url).header("connection", "close").send(),
            )
        })
        .await
        .expect("2 concurrent TCP connections must both be admitted while HTTP/3 is idle");
        assert_eq!(r1.unwrap().bytes().await.unwrap().as_ref(), b"held-ok");
        assert_eq!(r2.unwrap().bytes().await.unwrap().as_ref(), b"held-ok");

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), server_handle)
            .await
            .expect("server must shut down cleanly")
            .unwrap();
        worker_handle.abort();
    }
}
