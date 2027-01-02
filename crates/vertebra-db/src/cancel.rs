//! Shared query cancellation and transport error primitives independent of network/TLS features.

use std::future::Future;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};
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

/// Waker-aware cancellation flag shared between an async stream consumer and its [`CancelHandle`].
///
/// Registering the task waker under the internal mutex before re-checking `cancelled` guarantees
/// zero lost wakeups when [`CancelSignal::mark_cancelled`] runs concurrently with a parked
/// `poll_next_batch` call.
#[derive(Debug, Default)]
pub struct CancelSignal {
    cancelled: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl CancelSignal {
    /// Create a fresh uncancelled signal.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Return `true` if cancellation has been triggered.
    #[inline]
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Mark the signal cancelled and wake any parked stream consumer.
    pub fn mark_cancelled(&self) {
        let mut guard = self
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.cancelled.store(true, Ordering::SeqCst);
        let waker = guard.take();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Register `cx.waker()` and return `true` if cancellation is already observed.
    pub fn register_and_check(&self, cx: &mut Context<'_>) -> bool {
        if self.cancelled.load(Ordering::Acquire) {
            return true;
        }
        let mut guard = self
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.cancelled.load(Ordering::SeqCst) {
            return true;
        }
        match &mut *guard {
            Some(existing) if existing.will_wake(cx.waker()) => {}
            slot => *slot = Some(cx.waker().clone()),
        }
        false
    }
}

/// [`CancelHandle`] decorator that triggers a shared [`CancelSignal`] (waking any parked consumer)
/// before forwarding to the wrapped driver handle.
pub struct FlaggedCancelHandle {
    signal: Arc<CancelSignal>,
    inner: Arc<dyn CancelHandle>,
}

impl FlaggedCancelHandle {
    /// Wrap `inner` so calling [`CancelHandle::cancel`] triggers `signal` and wakes parked tasks.
    #[must_use]
    pub fn new(signal: Arc<CancelSignal>, inner: Arc<dyn CancelHandle>) -> Self {
        Self { signal, inner }
    }
}

impl CancelHandle for FlaggedCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.signal.mark_cancelled();
        Box::pin(async move { self.inner.cancel().await })
    }
}

/// Wrap an optional driver [`CancelHandle`] in [`FlaggedCancelHandle`] bound to `signal`.
#[must_use]
pub fn wrap_cancel_with_signal(
    signal: &Arc<CancelSignal>,
    cancel: Option<Arc<dyn CancelHandle>>,
) -> Option<Arc<dyn CancelHandle>> {
    cancel.map(|inner| {
        Arc::new(FlaggedCancelHandle::new(Arc::clone(signal), inner)) as Arc<dyn CancelHandle>
    })
}
