use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use http::{HeaderMap, HeaderValue};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

use vertebra_http::h2c::{CleartextProtocol, H2C_PREFACE, detect_cleartext_protocol};
use vertebra_http::tls::{
    ClientAuthMode, IpCidr, MtlsConfig, TrustedProxyConfig, apply_ingress_proxy_headers,
    extract_client_identity_from_der,
};

#[tokio::test]
async fn test_detect_cleartext_protocol_prior_knowledge_and_http1() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let client_h2 = tokio::spawn(async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(H2C_PREFACE).await.unwrap();
        stream
    });

    let (server_stream, _) = listener.accept().await.unwrap();
    let _client_stream = client_h2.await.unwrap();
    let proto = detect_cleartext_protocol(&server_stream).await.unwrap();
    assert_eq!(proto, CleartextProtocol::H2cPriorKnowledge);

    let client_h1 = tokio::spawn(async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        stream
    });

    let (server_stream_h1, _) = listener.accept().await.unwrap();
    let _client_stream_h1 = client_h1.await.unwrap();
    let proto_h1 = detect_cleartext_protocol(&server_stream_h1).await.unwrap();
    assert_eq!(proto_h1, CleartextProtocol::Http1);
}

#[test]
fn test_x509_identity_extraction_from_rcgen_certificate() {
    let mtls_cfg = MtlsConfig {
        mode: ClientAuthMode::Required,
        client_ca_path: None,
    };
    assert_eq!(mtls_cfg.mode, ClientAuthMode::Required);

    let mut params = rcgen::CertificateParams::new(vec![
        "worker.internal.example".to_string(),
        "spiffe.internal.example".to_string(),
    ])
    .unwrap();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "vertebra-client-node");
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    let der = cert.der().as_ref();

    let identity = extract_client_identity_from_der(der).expect("valid DER certificate");
    assert_eq!(identity.subject_cn.as_deref(), Some("vertebra-client-node"));
    assert!(
        identity
            .subject_alt_names
            .contains(&"worker.internal.example".to_string())
    );
    assert_eq!(identity.sha256_fingerprint.len(), 64);

    let mut ca_params =
        rcgen::CertificateParams::new(vec!["ca.internal.example".to_string()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "Vertebra Root CA");
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);

    let mut leaf_params =
        rcgen::CertificateParams::new(vec!["leaf.internal.example".to_string()]).unwrap();
    leaf_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "spiffe-leaf-client");
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
    assert!(!ca_cert.der().as_ref().is_empty());

    let leaf_identity =
        extract_client_identity_from_der(leaf_cert.der().as_ref()).expect("valid leaf DER");
    assert_eq!(
        leaf_identity.subject_cn.as_deref(),
        Some("spiffe-leaf-client")
    );
}

#[test]
fn test_trusted_proxy_header_normalization_strips_untrusted_peers() {
    let proxy_cfg = TrustedProxyConfig {
        trusted_cidrs: vec![
            IpCidr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 0)), 8),
            IpCidr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 32),
        ],
    };

    let mut headers = HeaderMap::new();
    headers.insert(
        "x-goog-iap-jwt-assertion",
        HeaderValue::from_static("eyJhbGciOiJFUzI1NiJ9.payload.sig"),
    );
    headers.insert(
        "x-forwarded-client-cert",
        HeaderValue::from_static(
            "By=spiffe://mesh/ns/default/sa/api;Hash=abc123def;Subject=\"CN=mesh-caller\";URI=spiffe://mesh/ns/default/sa/caller",
        ),
    );
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer token-xyz-987"),
    );

    let trusted_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 24, 1, 9)), 44321);
    let trusted_outcome =
        apply_ingress_proxy_headers(&mut headers, trusted_peer, true, &proxy_cfg, None);
    assert_eq!(trusted_outcome.effective_peer, trusted_peer);
    assert!(trusted_outcome.effective_secure);
    assert_eq!(
        headers["x-goog-iap-jwt-assertion"],
        "eyJhbGciOiJFUzI1NiJ9.payload.sig"
    );
    assert_eq!(headers["x-vertebra-mtls-subject"], "CN=mesh-caller");
    assert_eq!(
        headers["x-client-ssl-san-uri"],
        "spiffe://mesh/ns/default/sa/caller"
    );
    assert_eq!(headers["x-vertebra-mtls-sha256"], "abc123def");
    assert_eq!(headers["authorization"], "Bearer token-xyz-987");

    let untrusted_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5)), 51234);
    let untrusted_outcome =
        apply_ingress_proxy_headers(&mut headers, untrusted_peer, false, &proxy_cfg, None);
    assert_eq!(untrusted_outcome.effective_peer, untrusted_peer);
    assert!(!untrusted_outcome.effective_secure);
    assert!(!headers.contains_key("x-goog-iap-jwt-assertion"));
    assert!(!headers.contains_key("x-forwarded-client-cert"));
    assert!(!headers.contains_key("x-vertebra-mtls-subject"));
    assert!(!headers.contains_key("x-client-ssl-san-uri"));
    assert!(!headers.contains_key("x-vertebra-mtls-sha256"));
    assert_eq!(headers["authorization"], "Bearer token-xyz-987");
}
