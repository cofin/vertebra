//! TLS integration tests using self-signed certificates.
//!
//! Requires the `tls` feature to compile.

#![cfg(feature = "tls")]

use std::io::Write;
use std::sync::Arc;

use http::{HeaderMap, HeaderValue};
use rustls::crypto::CryptoProvider;
use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
use rustls::{NamedGroup, PeerIncompatible, ProtocolVersion, SupportedProtocolVersion};
use tempfile::NamedTempFile;

use vertebra_core::tls::TlsProfile;
use vertebra_http::config::TlsConfig;
use vertebra_http::tls::{
    ClientAuthMode, ClientIdentity, IpCidr, MtlsConfig, TlsAcceptor, TrustedProxyConfig,
    apply_ingress_proxy_headers, extract_client_identity_from_der,
    inject_verified_client_identity_headers,
};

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
    let router = Arc::new(Router::from_table(table).unwrap());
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
        alpn_protocols: None,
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

#[test]
fn untrusted_peer_strips_spoofed_mtls_subject_and_sha256_headers() {
    let proxy_config = TrustedProxyConfig {
        trusted_cidrs: vec![IpCidr::parse("10.0.0.0/8").unwrap()],
    };
    let untrusted_peer = "203.0.113.42:54321".parse().unwrap();

    let mut headers = HeaderMap::new();
    headers.insert(
        "x-vertebra-mtls-subject",
        HeaderValue::from_static("CN=spoofed-admin"),
    );
    headers.insert(
        "x-vertebra-mtls-sha256",
        HeaderValue::from_static("deadbeef"),
    );
    headers.insert(
        "x-client-ssl-san-uri",
        HeaderValue::from_static("spiffe://spoof/admin"),
    );
    headers.insert("x-keep-me", HeaderValue::from_static("ok"));

    let outcome =
        apply_ingress_proxy_headers(&mut headers, untrusted_peer, false, &proxy_config, None);
    assert_eq!(outcome.effective_peer, untrusted_peer);
    assert!(!outcome.effective_secure);

    assert!(
        headers.get("x-vertebra-mtls-subject").is_none(),
        "x-vertebra-mtls-subject must be stripped"
    );
    assert!(
        headers.get("x-vertebra-mtls-sha256").is_none(),
        "x-vertebra-mtls-sha256 must be stripped"
    );
    assert!(
        headers.get("x-client-ssl-san-uri").is_none(),
        "x-client-ssl-san-uri must be stripped"
    );
    assert_eq!(
        headers.get("x-keep-me").and_then(|v| v.to_str().ok()),
        Some("ok")
    );
}

#[test]
fn inject_verified_client_identity_headers_overwrites_spoofed_and_filters_uri_sans() {
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "billing-worker");
    params.subject_alt_names = vec![
        rcgen::SanType::DnsName("billing.internal.test".try_into().unwrap()),
        rcgen::SanType::URI(
            "spiffe://prod.example/ns/billing/sa/worker"
                .try_into()
                .unwrap(),
        ),
        rcgen::SanType::URI(
            "spiffe://prod.example/ns/billing/sa/backup"
                .try_into()
                .unwrap(),
        ),
    ];
    let cert = params.self_signed(&key_pair).unwrap();
    let identity =
        extract_client_identity_from_der(cert.der().as_ref()).expect("valid DER certificate");
    assert_eq!(identity.subject_cn.as_deref(), Some("billing-worker"));
    assert!(
        identity
            .subject_alt_names
            .iter()
            .any(|s| s == "billing.internal.test")
    );

    let mut headers = HeaderMap::new();
    headers.insert(
        "x-vertebra-mtls-subject",
        HeaderValue::from_static("CN=spoofed"),
    );
    headers.insert(
        "x-client-ssl-san-uri",
        HeaderValue::from_static("spiffe://spoof/evil"),
    );
    headers.insert(
        "x-vertebra-mtls-sha256",
        HeaderValue::from_static("00000000"),
    );

    inject_verified_client_identity_headers(&mut headers, &identity);

    assert_eq!(
        headers
            .get("x-vertebra-mtls-subject")
            .and_then(|v| v.to_str().ok()),
        Some("CN=billing-worker")
    );
    assert_eq!(
        headers
            .get("x-client-ssl-san-uri")
            .and_then(|v| v.to_str().ok()),
        Some(
            "spiffe://prod.example/ns/billing/sa/worker,spiffe://prod.example/ns/billing/sa/backup"
        )
    );
    assert_eq!(
        headers
            .get("x-vertebra-mtls-sha256")
            .and_then(|v| v.to_str().ok()),
        Some(identity.sha256_fingerprint.as_str())
    );

    // CN containing '=' or ',' is always CN=-prefixed and RFC 4514 escaped; dNSName-only SANs
    // and control-character values are ignored safely without leaving stale headers behind.
    let raw_dn_and_ctrl = ClientIdentity {
        subject_cn: Some("CN=already-dn,O=Vertebra".to_string()),
        subject_alt_names: vec![
            "dns-only.example.test".to_string(),
            "spiffe://bad\r\n/value".to_string(),
        ],
        sha256_fingerprint: "bad\nfp".to_string(),
    };
    inject_verified_client_identity_headers(&mut headers, &raw_dn_and_ctrl);
    assert_eq!(
        headers
            .get("x-vertebra-mtls-subject")
            .and_then(|v| v.to_str().ok()),
        Some(r"CN=CN\=already-dn\,O\=Vertebra")
    );
    assert!(headers.get("x-client-ssl-san-uri").is_none());
    assert!(headers.get("x-vertebra-mtls-sha256").is_none());
}

#[test]
fn inject_xfcc_identity_headers_writes_parsed_trusted_proxy_fields() {
    let proxy_config = TrustedProxyConfig {
        trusted_cidrs: vec![IpCidr::parse("10.0.0.0/8").unwrap()],
    };
    let trusted_peer = "10.1.2.3:443".parse().unwrap();

    let mut headers = HeaderMap::new();
    headers.insert(
        "x-forwarded-client-cert",
        HeaderValue::from_static(
            r#"By=spiffe://mesh/ingress;Hash=abcdef0123456789;Subject="CN=orders-svc,O=Vertebra";URI=spiffe://mesh/ns/prod/sa/orders"#,
        ),
    );

    let outcome =
        apply_ingress_proxy_headers(&mut headers, trusted_peer, true, &proxy_config, None);
    assert_eq!(outcome.effective_peer, trusted_peer);
    assert!(outcome.effective_secure);

    assert_eq!(
        headers
            .get("x-vertebra-mtls-subject")
            .and_then(|v| v.to_str().ok()),
        Some("CN=orders-svc,O=Vertebra")
    );
    assert_eq!(
        headers
            .get("x-client-ssl-san-uri")
            .and_then(|v| v.to_str().ok()),
        Some("spiffe://mesh/ns/prod/sa/orders")
    );
    assert_eq!(
        headers
            .get("x-vertebra-mtls-sha256")
            .and_then(|v| v.to_str().ok()),
        Some("abcdef0123456789")
    );

    // Empty and malformed XFCC fields do not inject canonical identity headers.
    let mut empty_xfcc = HeaderMap::new();
    empty_xfcc.insert(
        "x-forwarded-client-cert",
        HeaderValue::from_static(r#"Subject="";URI=;Hash="#),
    );
    apply_ingress_proxy_headers(&mut empty_xfcc, trusted_peer, true, &proxy_config, None);
    assert!(!empty_xfcc.contains_key("x-vertebra-mtls-subject"));
    assert!(!empty_xfcc.contains_key("x-client-ssl-san-uri"));
    assert!(!empty_xfcc.contains_key("x-vertebra-mtls-sha256"));
}

#[tokio::test]
async fn live_mtls_loopback_delivers_verified_der_identity_and_overrides_forged_headers() {
    use std::collections::HashMap;
    use std::time::Duration;

    use bytes::Bytes;
    use http_body_util::Empty;
    use rustls::pki_types::PrivateKeyDer;
    use vertebra_core::transport::iter_raw_headers;
    use vertebra_http::batcher::{BatchLimit, PendingResponse, RequestBatcher};
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::routing::{RouteTable, Router};
    use vertebra_http::server;

    install_crypto_provider();

    // Generate a CA, a server certificate signed by that CA, and a client certificate signed by that CA.
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "Vertebra Test CA");
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = rcgen::Issuer::new(ca_params, &ca_key);

    let server_key = rcgen::KeyPair::generate().unwrap();
    let server_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let server_cert = server_params.signed_by(&server_key, &ca_issuer).unwrap();

    let client_key = rcgen::KeyPair::generate().unwrap();
    let mut client_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    client_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "payments-worker");
    client_params.subject_alt_names = vec![rcgen::SanType::URI(
        "spiffe://prod.example/ns/payments/sa/worker"
            .try_into()
            .unwrap(),
    )];
    let client_cert = client_params.signed_by(&client_key, &ca_issuer).unwrap();
    let expected_identity =
        extract_client_identity_from_der(client_cert.der().as_ref()).expect("valid client DER");

    let mut ca_file = NamedTempFile::new().unwrap();
    ca_file.write_all(ca_cert.pem().as_bytes()).unwrap();
    ca_file.flush().unwrap();

    let mut server_cert_file = NamedTempFile::new().unwrap();
    server_cert_file
        .write_all(server_cert.pem().as_bytes())
        .unwrap();
    server_cert_file.flush().unwrap();

    let mut server_key_file = NamedTempFile::new().unwrap();
    server_key_file
        .write_all(server_key.serialize_pem().as_bytes())
        .unwrap();
    server_key_file.flush().unwrap();

    let mut table = RouteTable::new();
    table.insert("GET", "/whoami");
    let router = Arc::new(Router::from_table(table).unwrap());
    let (dispatcher, mut direct_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher);
    let (collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);
    let collector_handle = tokio::spawn(collector.run());

    let worker = tokio::spawn(async move {
        let mut batch = direct_rx.recv().await.expect("worker batch");
        let request = batch.requests.pop().expect("one request");
        let headers: HashMap<String, String> = iter_raw_headers(&request.headers_mp)
            .map(|(k, v)| {
                (
                    String::from_utf8_lossy(k).to_ascii_lowercase(),
                    String::from_utf8_lossy(v).into_owned(),
                )
            })
            .collect();
        let _ = request.reply.send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ));
        headers
    });

    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        drain_timeout: Duration::from_millis(200),
        tls: Some(TlsConfig {
            cert_path: server_cert_file.path().to_path_buf(),
            key_path: server_key_file.path().to_path_buf(),
            mtls: MtlsConfig {
                mode: ClientAuthMode::Required,
                client_ca_path: Some(ca_file.path().to_path_buf()),
            },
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

    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca_cert.der().clone()).unwrap();
    let client_key_der = PrivateKeyDer::try_from(client_key.serialize_der()).unwrap();
    let client_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_client_auth_cert(vec![client_cert.der().clone()], client_key_der)
    .unwrap();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let tls_stream = connector.connect(server_name, tcp).await.unwrap();

    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(tls_stream))
            .await
            .unwrap();
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = http::Request::builder()
        .method(http::Method::GET)
        .uri("/whoami")
        .header("host", format!("localhost:{}", addr.port()))
        .header("x-vertebra-mtls-subject", "CN=spoofed-client")
        .header("x-client-ssl-san-uri", "spiffe://spoof/evil")
        .header("x-vertebra-mtls-sha256", "00000000")
        .header(
            "x-forwarded-client-cert",
            r#"By=spiffe://spoof;Subject="CN=spoof";Hash=deadbeef"#,
        )
        .body(Empty::<Bytes>::new())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), http::StatusCode::OK);

    let worker_headers = worker.await.unwrap();
    assert_eq!(
        worker_headers
            .get("x-vertebra-mtls-subject")
            .map(String::as_str),
        Some("CN=payments-worker")
    );
    assert_eq!(
        worker_headers
            .get("x-client-ssl-san-uri")
            .map(String::as_str),
        Some("spiffe://prod.example/ns/payments/sa/worker")
    );
    assert_eq!(
        worker_headers
            .get("x-vertebra-mtls-sha256")
            .map(String::as_str),
        Some(expected_identity.sha256_fingerprint.as_str())
    );

    drop(sender);
    let _ = conn_task.await;
    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
    collector_handle.abort();
}

#[tokio::test]
async fn test_alpn_protocols_default_empty_h2_only_and_postgresql() {
    use vertebra_http::{
        config::ServerConfig,
        dispatcher::Dispatcher,
        routing::{RouteTable, Router},
        server,
    };

    async fn negotiate_alpn(
        acceptor: TlsAcceptor,
        cert_der: rustls::pki_types::CertificateDer<'static>,
        client_alpn: Vec<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(stream).await.unwrap();
            tls.get_ref().1.alpn_protocol().map(|p| p.to_vec())
        });

        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert_der).unwrap();
        let mut client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        client_cfg.alpn_protocols = client_alpn;
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let tls = connector.connect(server_name, tcp).await.unwrap();
        let client_proto = tls.get_ref().1.alpn_protocol().map(|p| p.to_vec());
        let server_proto = server.await.unwrap();
        assert_eq!(client_proto, server_proto);
        client_proto
    }

    let (cert_file, key_file, certified_key) = generate_self_signed();
    let cert_der = certified_key.cert.der().clone();
    let base_cfg = TlsConfig {
        cert_path: cert_file.path().to_path_buf(),
        key_path: key_file.path().to_path_buf(),
        ..TlsConfig::default()
    };

    // 1. Default ALPN (None) negotiates HTTP/2 when offered alongside HTTP/1.1.
    let default_acceptor = TlsAcceptor::from_config(&base_cfg).unwrap();
    assert_eq!(
        negotiate_alpn(
            default_acceptor,
            cert_der.clone(),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        )
        .await
        .as_deref(),
        Some(b"h2".as_slice())
    );

    // 2. Empty ALPN (vec![]) advertises no ALPN even when client offers h2/http1.1.
    let empty_cfg = base_cfg.clone().with_alpn_protocols(vec![]);
    let empty_acceptor = TlsAcceptor::from_config(&empty_cfg).unwrap();
    assert_eq!(
        negotiate_alpn(
            empty_acceptor,
            cert_der.clone(),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        )
        .await,
        None
    );

    // 3. Explicit postgresql ALPN via from_config_with_alpn.
    let pg_acceptor =
        TlsAcceptor::from_config_with_alpn(&base_cfg, vec![b"postgresql".to_vec()]).unwrap();
    assert_eq!(
        negotiate_alpn(pg_acceptor, cert_der.clone(), vec![b"postgresql".to_vec()])
            .await
            .as_deref(),
        Some(b"postgresql".as_slice())
    );

    // 4. Pre-built h2-only TlsAcceptor injected through ServerState::with_tls_acceptor.
    let h2_only = TlsAcceptor::from_config_with_alpn(&base_cfg, vec![b"h2".to_vec()]).unwrap();
    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let config = Arc::new(ServerConfig {
        bind: addr,
        ..ServerConfig::default()
    });
    let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
    let (dispatcher, _direct_rx) = Dispatcher::new_direct(8);
    let (collector_tx, _collector_rx) = tokio::sync::mpsc::channel(8);
    let state = server::ServerState::new(router, Arc::new(dispatcher), config, vec![collector_tx])
        .with_tls_acceptor(h2_only);
    let server_handle = tokio::spawn(async move {
        server::run_with_listener_state(listener, state, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der).unwrap();
    let mut client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    client_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let tls_stream = connector.connect(server_name, tcp).await.unwrap();
    assert_eq!(
        tls_stream.get_ref().1.alpn_protocol(),
        Some(b"h2".as_slice())
    );

    drop(tls_stream);
    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
}
