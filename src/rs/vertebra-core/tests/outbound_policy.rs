//! Outbound address policies ignore environment proxies.
//!
//! This binary sets process-wide proxy variables, so it holds one test and runs in its own process.

#![cfg(feature = "outbound-http")]

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::convert::Infallible;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vertebra_core::TlsProfile;
use vertebra_core::outbound::{
    AddressPolicy, OutboundClient, OutboundClientConfig, OutboundError, OutboundRequest,
};

/// Serve `200 ok` to every connection on a loopback port and count the connections.
fn counting_server() -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            counter.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0_u8; 4096];
            let _ = stream.read(&mut buf);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok");
        }
    });
    (addr, hits)
}

fn client(policy: AddressPolicy) -> Arc<OutboundClient> {
    OutboundClient::new(OutboundClientConfig {
        address_policy: policy,
        trust_env: true,
        ..OutboundClientConfig::default()
    })
    .expect("client")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restricted_policies_ignore_env_proxy_and_enforce_addresses() {
    let (proxy, proxy_hits) = counting_server();
    let (target, target_hits) = counting_server();
    let proxy_url = format!("http://{proxy}");
    // SAFETY: this binary runs a single test, so no other thread reads the environment concurrently.
    unsafe {
        for name in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ] {
            std::env::set_var(name, &proxy_url);
        }
        std::env::remove_var("NO_PROXY");
        std::env::remove_var("no_proxy");
        std::env::remove_var("REQUEST_METHOD");
    }

    let any = client(AddressPolicy::Any)
        .request(OutboundRequest::get("http://upstream.invalid/".into()))
        .await
        .expect("any policy goes through the env proxy");
    assert_eq!(&any.body[..], b"ok");
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 1);

    let public = client(AddressPolicy::Public);
    let resolved = public
        .request(OutboundRequest::get(format!(
            "http://localhost:{}/",
            target.port()
        )))
        .await;
    assert!(
        matches!(resolved, Err(OutboundError::AddressDenied(_))),
        "{resolved:?}"
    );

    let private = client(AddressPolicy::Private);
    let direct = private
        .request(OutboundRequest::get(format!(
            "http://localhost:{}/",
            target.port()
        )))
        .await
        .expect("private policy reaches loopback directly");
    assert_eq!(&direct.body[..], b"ok");
    assert_eq!(target_hits.load(Ordering::SeqCst), 1);
    for url in [
        "http://169.254.169.254/latest/meta-data/",
        "http://[fe80::1]/",
        "http://224.0.0.1/",
        "http://0.0.0.0/",
        "http://255.255.255.255/",
        "http://[::ffff:169.254.169.254]/",
    ] {
        let denied = private.request(OutboundRequest::get(url.into())).await;
        assert!(
            matches!(denied, Err(OutboundError::AddressDenied(_))),
            "{url}: {denied:?}"
        );
    }

    assert_eq!(
        proxy_hits.load(Ordering::SeqCst),
        1,
        "restricted policies never connect to the env proxy"
    );
}

async fn serve_tls_versions(
    versions: &[&'static rustls::SupportedProtocolVersion],
    alpn: Vec<Vec<u8>>,
    body: &'static [u8],
) -> (SocketAddr, Vec<u8>) {
    let certified =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("cert");
    let pem = certified.cert.pem().into_bytes();
    let cert_der = certified.cert.der().clone();
    let key_der =
        rustls::pki_types::PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server config");
    config.alpn_protocols = alpn;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(stream).await else {
                    return;
                };
                let service = service_fn(move |_req| async move {
                    Ok::<_, Infallible>(hyper::Response::new(Full::new(Bytes::from_static(body))))
                });
                let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(tls), service)
                    .await;
            });
        }
    });
    (addr, pem)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_profile_strict_enforces_tls13_and_honors_custom_ca_and_alpn() {
    let (tls12_addr, tls12_pem) = serve_tls_versions(
        &[&rustls::version::TLS12],
        vec![b"http/1.1".to_vec()],
        b"tls12",
    )
    .await;
    let compatible = OutboundClient::new(OutboundClientConfig {
        trust_env: false,
        ca_certificates: Some(tls12_pem.clone()),
        tls_profile: TlsProfile::Compatible,
        ..OutboundClientConfig::default()
    })
    .expect("compatible client");
    let ok_12 = compatible
        .request(OutboundRequest::get(format!(
            "https://localhost:{}/",
            tls12_addr.port()
        )))
        .await
        .expect("compatible allows TLS 1.2");
    assert_eq!(ok_12.status, 200);
    assert_eq!(&ok_12.body[..], b"tls12");

    let strict_against_12 = OutboundClient::new(OutboundClientConfig {
        trust_env: false,
        ca_certificates: Some(tls12_pem),
        tls_profile: TlsProfile::Strict,
        ..OutboundClientConfig::default()
    })
    .expect("strict client");
    let rejected_12 = strict_against_12
        .request(OutboundRequest::get(format!(
            "https://localhost:{}/",
            tls12_addr.port()
        )))
        .await;
    assert!(
        matches!(rejected_12, Err(OutboundError::Connect(_))),
        "strict must reject TLS 1.2-only server: {rejected_12:?}"
    );

    let (tls13_addr, tls13_pem) = serve_tls_versions(
        &[&rustls::version::TLS13],
        vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        b"tls13",
    )
    .await;

    let strict_h2 = OutboundClient::new(OutboundClientConfig {
        trust_env: false,
        http2: true,
        ca_certificates: Some(tls13_pem.clone()),
        tls_profile: TlsProfile::Strict,
        ..OutboundClientConfig::default()
    })
    .expect("strict h2 client");
    assert_eq!(strict_h2.tls_profile(), TlsProfile::Strict);
    let ok_h2 = strict_h2
        .request(OutboundRequest::get(format!(
            "https://localhost:{}/",
            tls13_addr.port()
        )))
        .await
        .expect("strict allows TLS 1.3 with custom CA");
    assert_eq!(ok_h2.status, 200);
    assert_eq!(ok_h2.http_version, "HTTP/2.0");
    assert_eq!(&ok_h2.body[..], b"tls13");

    let strict_h1 = OutboundClient::new(OutboundClientConfig {
        trust_env: false,
        http2: false,
        ca_certificates: Some(tls13_pem),
        tls_profile: TlsProfile::Strict,
        ..OutboundClientConfig::default()
    })
    .expect("strict h1 client");
    let ok_h1 = strict_h1
        .request(OutboundRequest::get(format!(
            "https://localhost:{}/",
            tls13_addr.port()
        )))
        .await
        .expect("strict http2=false negotiates HTTP/1.1");
    assert_eq!(ok_h1.http_version, "HTTP/1.1");
    assert_eq!(&ok_h1.body[..], b"tls13");

    let strict_no_ca = OutboundClient::new(OutboundClientConfig {
        trust_env: false,
        ca_certificates: None,
        tls_profile: TlsProfile::Strict,
        ..OutboundClientConfig::default()
    })
    .expect("strict client without custom CA");
    let untrusted = strict_no_ca
        .request(OutboundRequest::get(format!(
            "https://localhost:{}/",
            tls13_addr.port()
        )))
        .await;
    assert!(
        matches!(untrusted, Err(OutboundError::Connect(_))),
        "strict without custom CA must reject self-signed cert: {untrusted:?}"
    );

    let invalid_ca = OutboundClient::new(OutboundClientConfig {
        trust_env: false,
        ca_certificates: Some(b"not a pem".to_vec()),
        tls_profile: TlsProfile::Strict,
        ..OutboundClientConfig::default()
    });
    assert!(matches!(invalid_ca, Err(OutboundError::InvalidRequest(_))));
}
