//! HTTP body types and frame stream adapters.
//!
//! Provides `FrameReceiver` for progressive chunk and trailer streaming,
//! and `ResponseBody` as the unified dual-path response body enum.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body_util::{Either, Full};
use hyper::Response;
use hyper::body::{Body, Frame};
use tokio::sync::mpsc;

enum FrameSource {
    Channel(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>),
    Inline(VecDeque<Frame<Bytes>>),
}

/// Progressive multi-chunk and trailer body stream backed either by an `mpsc::Receiver`
/// or an inline queue of pre-encoded frames.
pub struct FrameReceiver {
    source: Option<FrameSource>,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl FrameReceiver {
    /// Wrap a bounded Tokio `mpsc::Receiver` as an HTTP body.
    #[inline]
    pub fn new(rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>) -> Self {
        Self {
            source: Some(FrameSource::Channel(rx)),
            on_drop: None,
        }
    }

    /// Wrap a pre-encoded queue of HTTP body frames without allocating an `mpsc` channel.
    #[inline]
    pub fn from_frames(frames: VecDeque<Frame<Bytes>>) -> Self {
        Self {
            source: Some(FrameSource::Inline(frames)),
            on_drop: None,
        }
    }

    /// Wrap a bounded Tokio `mpsc::Receiver` with a drop hook invoked unless `into_inner` is called.
    #[inline]
    pub fn with_drop_guard(
        rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>,
        on_drop: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            source: Some(FrameSource::Channel(rx)),
            on_drop: Some(Box::new(on_drop)),
        }
    }

    /// Return the underlying `mpsc::Receiver` if channel-backed, or `None` for inline frame queues.
    #[inline]
    pub fn try_into_channel(mut self) -> Option<mpsc::Receiver<Result<Frame<Bytes>, Infallible>>> {
        self.on_drop = None;
        match self.source.take() {
            Some(FrameSource::Channel(rx)) => Some(rx),
            Some(FrameSource::Inline(_)) | None => None,
        }
    }

    /// Consume the wrapper and return a channel receiver without running the drop hook.
    ///
    /// For channel-backed receivers this returns the underlying `mpsc::Receiver` directly.
    /// For inline frame queues created via [`FrameReceiver::from_frames`], all queued frames
    /// are drained into a bounded `mpsc::channel` sized to `frames.len().max(1)` so callers
    /// expecting a channel receiver observe identical frames without panicking.
    #[inline]
    pub fn into_inner(mut self) -> mpsc::Receiver<Result<Frame<Bytes>, Infallible>> {
        self.on_drop = None;
        match self
            .source
            .take()
            .expect("FrameReceiver inner source already taken")
        {
            FrameSource::Channel(rx) => rx,
            FrameSource::Inline(frames) => {
                let (tx, rx) = mpsc::channel(frames.len().max(1));
                for frame in frames {
                    let _ = tx.try_send(Ok(frame));
                }
                rx
            }
        }
    }
}

impl Drop for FrameReceiver {
    fn drop(&mut self) {
        if let Some(on_drop) = self.on_drop.take() {
            on_drop();
        }
    }
}

impl std::fmt::Debug for FrameReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameReceiver").finish_non_exhaustive()
    }
}

impl Body for FrameReceiver {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.source.as_mut() {
            Some(FrameSource::Channel(rx)) => rx.poll_recv(cx),
            Some(FrameSource::Inline(frames)) => Poll::Ready(frames.pop_front().map(Ok)),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self.source.as_ref() {
            Some(FrameSource::Inline(frames)) => frames.is_empty(),
            Some(FrameSource::Channel(_)) => false,
            None => true,
        }
    }
}

/// Dual-path HTTP response body: `Left(Full<Bytes>)` for zero-channel unary responses,
/// `Right(FrameReceiver)` for chunked, SSE, and trailer-bearing responses.
pub type ResponseBody = Either<Full<Bytes>, FrameReceiver>;

/// Canonical HTTP response type used across `vertebra-http`.
pub type HttpResponse = Response<ResponseBody>;

/// Wrap a contiguous byte buffer in the zero-allocation unary `Either::Left(Full<Bytes>)` branch.
#[inline]
pub fn full_body(bytes: impl Into<Bytes>) -> ResponseBody {
    Either::Left(Full::new(bytes.into()))
}

/// Wrap a frame receiver in the progressive streaming `Either::Right(FrameReceiver)` branch.
#[inline]
pub fn stream_body(rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>) -> ResponseBody {
    Either::Right(FrameReceiver::new(rx))
}

/// A completed or streaming response returned from a worker.
#[derive(Debug)]
pub struct PendingResponse {
    pub status: u16,
    pub headers_mp: bytes::Bytes,
    pub body: bytes::Bytes,
    pub stream_rx: Option<FrameReceiver>,
}

impl PendingResponse {
    /// Construct a unary in-memory response.
    pub fn unary(status: u16, headers_mp: bytes::Bytes, body: bytes::Bytes) -> Self {
        Self {
            status,
            headers_mp,
            body,
            stream_rx: None,
        }
    }

    /// Construct a progressive streaming response.
    pub fn streaming(
        status: u16,
        headers_mp: bytes::Bytes,
        rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>,
    ) -> Self {
        Self {
            status,
            headers_mp,
            body: Bytes::new(),
            stream_rx: Some(FrameReceiver::new(rx)),
        }
    }

    /// Construct a progressive streaming response whose `FrameReceiver` triggers `on_drop`
    /// immediately on client disconnect (if not disarmed by `into_inner`).
    pub fn streaming_with_drop_guard(
        status: u16,
        headers_mp: bytes::Bytes,
        rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>,
        on_drop: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            status,
            headers_mp,
            body: Bytes::new(),
            stream_rx: Some(FrameReceiver::with_drop_guard(rx, on_drop)),
        }
    }
}
