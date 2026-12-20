//! Loopback scripted PostgreSQL wire server helpers for `vertebra-postgres` integration tests.

#![allow(
    dead_code,
    reason = "shared integration test support module is selectively used across test submodules"
)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::net::{TcpListener, TcpStream};

pub use vertebra_test_support::wire::pg::{
    frame_auth_cleartext, frame_auth_gss, frame_auth_kerberos, frame_auth_md5, frame_auth_ok,
    frame_auth_sasl, frame_auth_sasl_continue, frame_auth_sasl_final, frame_auth_sspi,
    frame_backend_key_data, frame_error_response, frame_notice_response, frame_parameter_status,
    frame_ready_for_query, parse_sasl_initial, read_ssl_request, read_startup_packet,
    read_tagged_frontend_frame, scram_verify_and_sign, write_frames,
};

/// Spawn a single-accept loopback TCP server and return `(SocketAddr, Arc<AtomicUsize>, JoinHandle)`.
pub async fn spawn_scripted_server<F, Fut>(
    handler: F,
) -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)
where
    F: FnOnce(TcpStream) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("listener local_addr");
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_clone = Arc::clone(&accepts);
    let handle = tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            accepts_clone.fetch_add(1, Ordering::SeqCst);
            let _ = stream.set_nodelay(true);
            handler(stream).await;
        }
    });
    (addr, accepts, handle)
}
