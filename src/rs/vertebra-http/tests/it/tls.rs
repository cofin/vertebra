//! TLS integration tests using self-signed certificates.
//!
//! Requires the `tls` feature to compile.

#![cfg(feature = "tls")]

use std::io::Write;
use std::sync::Arc;

use rustls::crypto::CryptoProvider;
use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
use rustls::{NamedGroup, PeerIncompatible, ProtocolVersion, SupportedProtocolVersion};
use tempfile::NamedTempFile;

use vertebra_core::tls::TlsProfile;
use vertebra_http::config::TlsConfig;
use vertebra_http::tls::{ClientAuthMode, MtlsConfig, TlsAcceptor};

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

/// Protocol version and key exchange group one side of a finished handshake agreed on.
#[derive(Debug, PartialEq, Eq)]
struct Negotiated {
    version: ProtocolVersion,
    group: NamedGroup,
}

impl Negotiated {
    fn of(state: &rustls::CommonState) -> Self {
        Self {
            version: state
                .protocol_version()
                .expect("a finished handshake has a protocol version"),
            group: state
                .negotiated_key_exchange_group()
                .expect("a full handshake has a key exchange group")
                .name(),
        }
    }
}

/// Client `CryptoProvider` limited to the given key exchange groups.
fn client_provider_offering(
    groups: &[&'static dyn rustls::crypto::SupportedKxGroup],
) -> CryptoProvider {
    CryptoProvider {
        kx_groups: groups.to_vec(),
        ..default_provider()
    }
}

/// Return the `rustls` error carried by a failed `tokio-rustls` handshake.
fn rustls_error(err: &std::io::Error) -> &rustls::Error {
    err.get_ref()
        .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        .unwrap_or_else(|| panic!("handshake failure must carry a rustls error, got {err:?}"))
}

/// Run one handshake between a `TlsAcceptor` built for `server_profile` and `client_auth`, and a
/// client using `client_provider` and `client_versions` without a client certificate.
///
/// Returns the server-side and client-side handshake results.
async fn handshake_with_profile(
    server_profile: TlsProfile,
    client_auth: ClientAuthMode,
    client_provider: CryptoProvider,
    client_versions: &[&'static SupportedProtocolVersion],
) -> (std::io::Result<Negotiated>, std::io::Result<Negotiated>) {
    let (cert_file, key_file, certified_key) = generate_self_signed();
    let acceptor = TlsAcceptor::from_config(&TlsConfig {
        cert_path: cert_file.path().to_path_buf(),
        key_path: key_file.path().to_path_buf(),
        mtls: MtlsConfig {
            mode: client_auth,
            client_ca_path: (client_auth != ClientAuthMode::None)
                .then(|| cert_file.path().to_path_buf()),
        },
        profile: server_profile,
    })
    .expect("acceptor must build for every profile and client auth mode");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        acceptor
            .accept(stream)
            .await
            .map(|tls| Negotiated::of(tls.get_ref().1))
    });

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified_key.cert.der().clone()).unwrap();
    let client_config = rustls::ClientConfig::builder_with_provider(Arc::new(client_provider))
        .with_protocol_versions(client_versions)
        .expect("client provider must support the requested protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let client = connector
        .connect(server_name, stream)
        .await
        .map(|tls| Negotiated::of(tls.get_ref().1));

    (server.await.unwrap(), client)
}

#[tokio::test]
async fn strict_profile_negotiates_tls13_with_the_hybrid_group() {
    let (server, client) = handshake_with_profile(
        TlsProfile::Strict,
        ClientAuthMode::None,
        TlsProfile::Strict.crypto_provider(),
        TlsProfile::Strict.protocol_versions(),
    )
    .await;

    let expected = Negotiated {
        version: ProtocolVersion::TLSv1_3,
        group: NamedGroup::X25519MLKEM768,
    };
    assert_eq!(server.unwrap(), expected);
    assert_eq!(client.unwrap(), expected);
}

#[tokio::test]
async fn strict_profile_prefers_the_hybrid_group_for_a_default_client() {
    let (server, client) = handshake_with_profile(
        TlsProfile::Strict,
        ClientAuthMode::None,
        default_provider(),
        rustls::DEFAULT_VERSIONS,
    )
    .await;

    let expected = Negotiated {
        version: ProtocolVersion::TLSv1_3,
        group: NamedGroup::X25519MLKEM768,
    };
    assert_eq!(server.unwrap(), expected);
    assert_eq!(client.unwrap(), expected);
}

#[tokio::test]
async fn strict_profile_accepts_a_client_offering_only_secp384r1() {
    let (server, client) = handshake_with_profile(
        TlsProfile::Strict,
        ClientAuthMode::None,
        client_provider_offering(&[kx_group::SECP384R1]),
        &[&rustls::version::TLS13],
    )
    .await;

    let expected = Negotiated {
        version: ProtocolVersion::TLSv1_3,
        group: NamedGroup::secp384r1,
    };
    assert_eq!(server.unwrap(), expected);
    assert_eq!(client.unwrap(), expected);
}

#[tokio::test]
async fn strict_profile_rejects_a_tls12_only_client() {
    let (server, client) = handshake_with_profile(
        TlsProfile::Strict,
        ClientAuthMode::None,
        default_provider(),
        &[&rustls::version::TLS12],
    )
    .await;

    let server_err = server.expect_err("strict server must refuse TLS 1.2");
    assert!(
        matches!(
            rustls_error(&server_err),
            rustls::Error::PeerIncompatible(PeerIncompatible::Tls12NotOfferedOrEnabled)
        ),
        "{server_err:?}"
    );
    assert!(
        client.is_err(),
        "TLS 1.2 client must not complete a handshake"
    );
}

#[tokio::test]
async fn strict_profile_rejects_tls13_clients_offering_only_other_groups() {
    for group in [
        kx_group::X25519,
        kx_group::SECP256R1,
        kx_group::MLKEM768,
        kx_group::SECP256R1MLKEM768,
    ] {
        let (server, client) = handshake_with_profile(
            TlsProfile::Strict,
            ClientAuthMode::None,
            client_provider_offering(&[group]),
            &[&rustls::version::TLS13],
        )
        .await;

        let server_err = server.expect_err("strict server must refuse groups outside its list");
        assert!(
            matches!(
                rustls_error(&server_err),
                rustls::Error::PeerIncompatible(PeerIncompatible::NoKxGroupsInCommon)
            ),
            "{:?}: {server_err:?}",
            group.name()
        );
        assert!(
            client.is_err(),
            "{:?}-only client must not complete a handshake",
            group.name()
        );
    }
}

#[tokio::test]
async fn strict_profile_applies_to_mutual_tls_modes() {
    let (server, client) = handshake_with_profile(
        TlsProfile::Strict,
        ClientAuthMode::Optional,
        TlsProfile::Strict.crypto_provider(),
        TlsProfile::Strict.protocol_versions(),
    )
    .await;
    let expected = Negotiated {
        version: ProtocolVersion::TLSv1_3,
        group: NamedGroup::X25519MLKEM768,
    };
    assert_eq!(server.unwrap(), expected);
    assert_eq!(client.unwrap(), expected);

    for client_auth in [ClientAuthMode::Optional, ClientAuthMode::Required] {
        let (server, _) = handshake_with_profile(
            TlsProfile::Strict,
            client_auth,
            client_provider_offering(&[kx_group::X25519]),
            &[&rustls::version::TLS13],
        )
        .await;
        let server_err = server.expect_err("strict mTLS server must refuse X25519-only clients");
        assert!(
            matches!(
                rustls_error(&server_err),
                rustls::Error::PeerIncompatible(PeerIncompatible::NoKxGroupsInCommon)
            ),
            "{client_auth:?}: {server_err:?}"
        );
    }
}

#[tokio::test]
async fn compatible_profile_accepts_tls12_and_classical_groups() {
    let (server, client) = handshake_with_profile(
        TlsProfile::Compatible,
        ClientAuthMode::None,
        default_provider(),
        &[&rustls::version::TLS12],
    )
    .await;
    assert_eq!(server.unwrap().version, ProtocolVersion::TLSv1_2);
    assert_eq!(client.unwrap().version, ProtocolVersion::TLSv1_2);

    let (server, client) = handshake_with_profile(
        TlsProfile::Compatible,
        ClientAuthMode::None,
        client_provider_offering(&[kx_group::X25519]),
        &[&rustls::version::TLS13],
    )
    .await;
    let expected = Negotiated {
        version: ProtocolVersion::TLSv1_3,
        group: NamedGroup::X25519,
    };
    assert_eq!(server.unwrap(), expected);
    assert_eq!(client.unwrap(), expected);
}

#[test]
fn tls_config_defaults_to_the_compatible_profile() {
    assert_eq!(TlsConfig::default().profile, TlsProfile::Compatible);
}
