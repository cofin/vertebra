//! Outbound address policies ignore environment proxies.

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::convert::Infallible;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vertebra_core::TlsProfile;
use vertebra_core::outbound::{
    AddressPolicy, OutboundClient, OutboundClientConfig, OutboundError, OutboundRequest,
};

const PROXY_CHILD_ENV: &str = "VTB_OUTBOUND_PROXY_CHILD";
const TARGET_PORT_ENV: &str = "VTB_OUTBOUND_TARGET_PORT";

/// Serve `200` with `body` to every connection on a loopback port and count the connections.
fn counting_server(body: &'static [u8]) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let mut response = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            counter.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0_u8; 4096];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(&response);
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

async fn run_restricted_policy_child(target_port: u16) {
    let any = client(AddressPolicy::Any)
        .request(OutboundRequest::get("http://upstream.invalid/".into()))
        .await
        .expect("any policy goes through the env proxy");
    assert_eq!(&any.body[..], b"proxy");

    let public = client(AddressPolicy::Public);
    let resolved = public
        .request(OutboundRequest::get(format!(
            "http://localhost:{target_port}/"
        )))
        .await;
    assert!(
        matches!(resolved, Err(OutboundError::AddressDenied(_))),
        "{resolved:?}"
    );

    let private = client(AddressPolicy::Private);
    let direct = private
        .request(OutboundRequest::get(format!(
            "http://localhost:{target_port}/"
        )))
        .await
        .expect("private policy reaches loopback directly");
    assert_eq!(&direct.body[..], b"ok");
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
}

#[test]
fn restricted_policies_ignore_env_proxy_and_enforce_addresses() {
    let child_target_port = {
        #[cfg(feature = "gcp-auth")]
        let _env_lock = crate::lock_env_blocking();
        std::env::var_os(PROXY_CHILD_ENV).map(|_| {
            std::env::var(TARGET_PORT_ENV)
                .expect("child target port env")
                .parse::<u16>()
                .expect("valid child target port")
        })
    };
    if let Some(target_port) = child_target_port {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build child tokio runtime");
        rt.block_on(run_restricted_policy_child(target_port));
        return;
    }

    // Run the proxy-env assertions in a dedicated child process so `reqwest` reads real proxy
    // environment variables without mutating `environ` via `std::env::set_var` in-process.
    let (proxy, proxy_hits) = counting_server(b"proxy");
    let (target, target_hits) = counting_server(b"ok");
    let proxy_url = format!("http://{proxy}");
    let exe = std::env::current_exe().expect("current_exe");

    let mut cmd = Command::new(&exe);
    cmd.env(PROXY_CHILD_ENV, "1")
        .env(TARGET_PORT_ENV, target.port().to_string())
        .env("HTTP_PROXY", &proxy_url)
        .env("HTTPS_PROXY", &proxy_url)
        .env("ALL_PROXY", &proxy_url)
        .env("http_proxy", &proxy_url)
        .env("https_proxy", &proxy_url)
        .env("all_proxy", &proxy_url)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env_remove("REQUEST_METHOD")
        .arg("--exact")
        .arg("outbound_policy::restricted_policies_ignore_env_proxy_and_enforce_addresses")
        .arg("--nocapture")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let child = {
        #[cfg(feature = "gcp-auth")]
        let _env_lock = crate::lock_env_blocking();
        cmd.spawn().expect("spawn outbound policy child")
    };
    let output = child
        .wait_with_output()
        .expect("wait for outbound policy child");
    assert!(
        output.status.success(),
        "outbound policy child failed ({}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert_eq!(target_hits.load(Ordering::SeqCst), 1);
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
