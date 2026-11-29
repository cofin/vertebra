//! Outbound address policies ignore environment proxies.
//!
//! This binary sets process-wide proxy variables, so it holds one test and runs in its own process.

#![cfg(feature = "outbound-http")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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
