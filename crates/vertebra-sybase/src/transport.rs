//! TCP/TLS transport stream (`SybaseStream`) and crate-local cancellation state (`SybaseCancelHandle`).

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::config::SybaseClientConfig;
use crate::errors::SybaseError;
use crate::tls;

/// Async byte stream for a Sybase TDS 5.0 connection over plain TCP or TLS.
#[derive(Debug)]
pub enum SybaseStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for SybaseStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for SybaseStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Dial a Sybase ASE TCP endpoint with `connect_timeout`, `TCP_NODELAY`, and optional TLS wrapping.
pub async fn dial(config: &SybaseClientConfig) -> Result<SybaseStream, SybaseError> {
    config.validate()?;
    let tls_cfg = tls::build_rustls_client_config(config)?;
    let addr = (config.host.as_str(), config.port);

    let tcp = tokio::time::timeout(config.connect_timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| {
            SybaseError::connection_failure(format!(
                "Sybase TCP connect to {}:{} timed out after {:?}",
                config.host, config.port, config.connect_timeout
            ))
        })?
        .map_err(|e| {
            SybaseError::connection_failure(format!(
                "Sybase TCP connect to {}:{} failed: {e}",
                config.host, config.port
            ))
        })?;

    tcp.set_nodelay(true).map_err(|e| {
        SybaseError::connection_failure(format!("failed to set TCP_NODELAY on Sybase socket: {e}"))
    })?;

    let Some(client_cfg) = tls_cfg else {
        return Ok(SybaseStream::Plain(tcp));
    };

    let server_name = tls::server_name(config)?;
    let connector = TlsConnector::from(client_cfg);
    let tls_stream =
        tokio::time::timeout(config.connect_timeout, connector.connect(server_name, tcp))
            .await
            .map_err(|_| {
                SybaseError::connection_failure(format!(
                    "Sybase TLS handshake with {}:{} timed out after {:?}",
                    config.host, config.port, config.connect_timeout
                ))
            })?
            .map_err(|e| {
                SybaseError::connection_failure(format!(
                    "Sybase TLS handshake with {}:{} failed: {e}",
                    config.host, config.port
                ))
            })?;

    Ok(SybaseStream::Tls(Box::new(tls_stream)))
}

/// Crate-local atomic cancellation state shared between a [`SybaseCancelHandle`] and its session.
#[derive(Debug, Default)]
pub struct SybaseCancelState {
    armed: AtomicBool,
    notify: Notify,
}

impl SybaseCancelState {
    /// Construct an unarmed [`SybaseCancelState`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            armed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// Arm the cancellation flag and wake any waiting session reader.
    pub fn trigger(&self) {
        self.armed.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Atomically consume and return whether cancellation was armed.
    #[must_use]
    pub fn take_armed(&self) -> bool {
        self.armed.swap(false, Ordering::AcqRel)
    }

    /// Clear any stale armed cancellation flag before starting a new operation.
    pub fn clear(&self) {
        self.armed.store(false, Ordering::Release);
    }

    /// Return a future notified when [`Self::trigger`] is called.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }
}

/// Cheaply cloneable, thread-safe cancellation handle local to `vertebra-sybase`.
#[derive(Clone, Debug)]
pub struct SybaseCancelHandle(Arc<SybaseCancelState>);

impl SybaseCancelHandle {
    /// Wrap a shared [`SybaseCancelState`].
    #[must_use]
    pub fn new(state: Arc<SybaseCancelState>) -> Self {
        Self(state)
    }

    /// Request out-of-band `ATTENTION` cancellation of the active query on the bound session.
    pub fn cancel(&self) {
        self.0.trigger();
    }

    /// Access the underlying [`SybaseCancelState`].
    #[must_use]
    pub fn state(&self) -> &Arc<SybaseCancelState> {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::net::TcpListener;

    use super::*;
    use crate::config::SybaseTlsMode;
    use crate::errors::SybaseErrorKind;

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn cancel_handle_is_send_sync_and_take_armed_resets_flag() {
        assert_send_sync::<SybaseCancelHandle>();
        let state = Arc::new(SybaseCancelState::new());
        let handle = SybaseCancelHandle::new(Arc::clone(&state));
        assert!(!state.take_armed());
        handle.cancel();
        assert!(state.take_armed());
        assert!(!state.take_armed());
    }

    #[tokio::test]
    async fn cancel_notify_wakes_waiter() {
        let state = Arc::new(SybaseCancelState::new());
        let handle = SybaseCancelHandle::new(Arc::clone(&state));
        let waiter = {
            let s = Arc::clone(&state);
            tokio::spawn(async move {
                s.notified().await;
                s.take_armed()
            })
        };
        tokio::task::yield_now().await;
        handle.cancel();
        let armed = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter completed")
            .expect("join ok");
        assert!(armed);
    }

    #[tokio::test]
    async fn plain_dial_connects_to_local_tcp_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let accept_task = tokio::spawn(async move { listener.accept().await });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            tls_mode: SybaseTlsMode::Disable,
            connect_timeout: Duration::from_secs(2),
            ..SybaseClientConfig::default()
        };

        let stream = dial(&cfg).await.expect("plain dial succeeds");
        assert!(matches!(stream, SybaseStream::Plain(_)));
        let _ = accept_task.await;
    }

    #[tokio::test]
    async fn dial_timeout_returns_connection_failure() {
        // Test 1: Non-routable TEST-NET-1 address with 50ms timeout.
        let cfg = SybaseClientConfig {
            host: "192.0.2.1".to_string(),
            port: 5000,
            tls_mode: SybaseTlsMode::Disable,
            connect_timeout: Duration::from_millis(50),
            ..SybaseClientConfig::default()
        };
        let err = dial(&cfg).await.unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::ConnectionFailure);

        // Test 2: Deterministic handshake timeout against a silent local listener.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let _accept = tokio::spawn(async move {
            if let Ok((_sock, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });
        let tls_cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            tls_mode: SybaseTlsMode::Require,
            connect_timeout: Duration::from_millis(50),
            ..SybaseClientConfig::default()
        };
        let tls_err = dial(&tls_cfg).await.unwrap_err();
        assert_eq!(tls_err.kind, SybaseErrorKind::ConnectionFailure);
    }
}
