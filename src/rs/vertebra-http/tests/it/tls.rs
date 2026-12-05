//! TLS integration tests using self-signed certificates.
//!
//! Requires the `tls` feature to compile.

#![cfg(feature = "tls")]

use std::io::Write;

use tempfile::NamedTempFile;

use vertebra_http::config::TlsConfig;
use vertebra_http::tls::TlsAcceptor;

fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

fn generate_self_signed() -> (
    NamedTempFile,
    NamedTempFile,
    rcgen::CertifiedKey<rcgen::KeyPair>,
) {
    install_crypto_provider();
    let certified_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();

    let mut cert_file = NamedTempFile::new().unwrap();
    cert_file
        .write_all(certified_key.cert.pem().as_bytes())
        .unwrap();
    cert_file.flush().unwrap();

    let mut key_file = NamedTempFile::new().unwrap();
    key_file
        .write_all(certified_key.signing_key.serialize_pem().as_bytes())
        .unwrap();
    key_file.flush().unwrap();

    (cert_file, key_file, certified_key)
}

#[test]
fn tls_acceptor_from_valid_config() {
    let (cert_file, key_file, _) = generate_self_signed();

    let config = TlsConfig {
        cert_path: cert_file.path().to_path_buf(),
        key_path: key_file.path().to_path_buf(),
        ..Default::default()
    };

    let acceptor = TlsAcceptor::from_config(&config);
    assert!(
        acceptor.is_ok(),
        "TlsAcceptor should build from valid PEM files"
    );
}

#[test]
fn tls_acceptor_missing_cert_file() {
    let (_, key_file, _) = generate_self_signed();

    let config = TlsConfig {
        cert_path: "/nonexistent/cert.pem".into(),
        key_path: key_file.path().to_path_buf(),
        ..Default::default()
    };

    assert!(TlsAcceptor::from_config(&config).is_err());
}

#[test]
fn tls_acceptor_invalid_pem() {
    let mut cert_file = NamedTempFile::new().unwrap();
    cert_file.write_all(b"not a PEM file").unwrap();
    cert_file.flush().unwrap();

    let (_, key_file, _) = generate_self_signed();

    let config = TlsConfig {
        cert_path: cert_file.path().to_path_buf(),
        key_path: key_file.path().to_path_buf(),
        ..Default::default()
    };

    assert!(TlsAcceptor::from_config(&config).is_err());
}

#[tokio::test]
async fn tls_handshake_and_https_request() {
    let (cert_file, key_file, certified_key) = generate_self_signed();

    let config = TlsConfig {
        cert_path: cert_file.path().to_path_buf(),
        key_path: key_file.path().to_path_buf(),
        ..Default::default()
    };

    let acceptor = TlsAcceptor::from_config(&config).unwrap();

    // Bind to random port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Spawn TLS server that responds with "hello"
    let acceptor_clone = acceptor.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut tls_stream = acceptor_clone.accept(stream).await.unwrap();
        // Simple HTTP/1.1 response
        use tokio::io::AsyncWriteExt;
        let response = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
        tls_stream.write_all(response).await.unwrap();
        tls_stream.shutdown().await.unwrap();
    });

    // Build a reqwest client that trusts our self-signed cert
    let ca_cert = reqwest::Certificate::from_pem(certified_key.cert.pem().as_bytes()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .add_root_certificate(ca_cert)
        .build()
        .unwrap();

    let resp = client
        .get(format!("https://localhost:{}", addr.port()))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "hello");
}

/// Serve one `GET /scheme` request and return the flags of the `PendingRequest` the worker saw.
async fn request_flags_for(tls: bool) -> u32 {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use vertebra_http::batcher::{BatchLimit, PendingResponse, RequestBatcher};
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::routing::{RouteTable, Router};
    use vertebra_http::server;

    let (cert_file, key_file, certified_key) = generate_self_signed();
    let mut table = RouteTable::new();
    table.insert("GET", "/scheme");
    let router = Arc::new(Router::from_entries(table.into_entries()).unwrap());
    let (dispatcher, mut direct_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher);
    let (collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);
    let collector_handle = tokio::spawn(collector.run());
    let worker = tokio::spawn(async move {
        let mut batch = direct_rx.recv().await.expect("worker batch");
        let request = batch.requests.pop().expect("one request");
        let flags = request.flags;
        let _ = request.reply.send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ));
        flags
    });

    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        drain_timeout: Duration::from_millis(200),
        tls: tls.then(|| TlsConfig {
            cert_path: cert_file.path().to_path_buf(),
            key_path: key_file.path().to_path_buf(),
            ..Default::default()
        }),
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

    let ca_cert = reqwest::Certificate::from_pem(certified_key.cert.pem().as_bytes()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .add_root_certificate(ca_cert)
        .build()
        .unwrap();
    let scheme = if tls { "https" } else { "http" };
    let response = client
        .get(format!("{scheme}://localhost:{}/scheme", addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let flags = worker.await.unwrap();
    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
    collector_handle.abort();
    flags
}

#[tokio::test]
async fn tls_connections_mark_requests_and_plaintext_does_not() {
    use vertebra_core::protocol::flags::TLS;
    use vertebra_core::transport::{NODE_FLAG_TLS, node_request_flags};

    let tls_flags = request_flags_for(true).await;
    let plain_flags = request_flags_for(false).await;
    assert_eq!(tls_flags & TLS, TLS);
    assert_eq!(plain_flags & TLS, 0);
    assert_eq!(node_request_flags(tls_flags), NODE_FLAG_TLS);
    assert_eq!(node_request_flags(plain_flags), 0);
}
