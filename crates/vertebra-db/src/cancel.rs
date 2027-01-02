//! Shared query cancellation and transport error primitives independent of network/TLS features.

use std::future::Future;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::time::Duration;

/// Boxed `Send` future alias used by [`CancelHandle`] and database transport connections.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Transport error classified by transience and SQLSTATE (`08xxx` / `57014`).
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("I/O transport error: {0}")]
    Io(#[from] io::Error),
    #[error("TLS error: {0}")]
    Tls(String),
    #[error("connection timed out after {0:?}")]
    Timeout(Duration),
    #[error("cloud dialer handshake failed: {0}")]
    Dialer(String),
    #[error("invalid connection configuration: {0}")]
    InvalidConfig(String),
    #[error("operation cancelled")]
    Cancelled,
    #[error("connection closed")]
    Closed,
}

impl TransportError {
    /// Return `true` when retrying on a fresh connection may succeed without caller changes.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Timeout(_) | Self::Closed => true,
            Self::Io(err) => matches!(
                err.kind(),
                ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe
                    | ErrorKind::TimedOut
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::WouldBlock
                    | ErrorKind::Interrupted
            ),
            Self::Tls(_) | Self::Dialer(_) | Self::InvalidConfig(_) | Self::Cancelled => false,
        }
    }

    /// Return the canonical 5-character SQLSTATE code associated with this transport failure.
    pub const fn sqlstate(&self) -> Option<&'static str> {
        match self {
            Self::Io(_) | Self::Timeout(_) | Self::Tls(_) | Self::Dialer(_) => Some("08001"),
            Self::Closed => Some("08006"),
            Self::Cancelled => Some("57014"),
            Self::InvalidConfig(_) => None,
        }
    }
}

/// Out-of-band query cancellation handle safe to invoke concurrently while a connection or stream
/// is active.
pub trait CancelHandle: Send + Sync {
    /// Signal cancellation for the active operation on the parent connection or stream.
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>>;
}
