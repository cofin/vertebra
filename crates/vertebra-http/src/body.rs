//! HTTP body types and frame stream adapters.
//!
//! Provides `FrameReceiver` for progressive chunk and trailer streaming,
//! `ResponseBody` as the unified 3-variant response body enum (`Full`, `Stream`, `Boxed`),
//! `PermitGuardBody` for streaming backpressure outcome accounting, and
//! `StreamingBody` for zero-buffering streaming request pass-through.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::HeaderMap;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::Response;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use tokio::sync::mpsc;
use vertebra_core::shm::ShmRegion;

use crate::backpressure::OwnedAdmissionPermit;

/// Default zero-copy chunk width (`256 KiB`) streamed from mapped `FLAG_ARROW_SHM_REF` regions.
pub const SHM_CHUNK_SIZE: usize = 256 * 1024;

struct ShmUnlinkOnDrop {
    #[cfg(windows)]
    shm_name: String,
}

impl Drop for ShmUnlinkOnDrop {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            let _ = vertebra_core::shm::shm_unlink_named(&self.shm_name);
        }
    }
}

/// Zero-copy `Bytes` slice owner pinning an `Arc<ShmRegion>` and optional Windows unlink guard.
///
/// Field declaration order is load-bearing on Windows: `region` MUST drop before `_unlink_guard`
/// so `UnmapViewOfFile` completes before `shm_unlink_named` deletes the backing file.
struct OwnedShmChunk {
    region: Arc<ShmRegion>,
    _unlink_guard: Option<Arc<ShmUnlinkOnDrop>>,
    start: usize,
    end: usize,
}

impl AsRef<[u8]> for OwnedShmChunk {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: Constructors validate `start <= end <= region.len()` before creating
        // `OwnedShmChunk`, and `region` keeps the immutable shared-memory mapping alive.
        let slice = unsafe { self.region.as_slice() };
        &slice[self.start..self.end]
    }
}

struct ShmChunkSource {
    region: Arc<ShmRegion>,
    unlink_guard: Option<Arc<ShmUnlinkOnDrop>>,
    offset: usize,
    end: usize,
    chunk_size: usize,
}

impl ShmChunkSource {
    fn new(
        region: Arc<ShmRegion>,
        start: usize,
        end: usize,
        unlink_on_drop_name: Option<String>,
    ) -> Self {
        assert!(start <= end && end <= region.len());
        let unlink_guard = unlink_on_drop_name.map(|name| {
            #[cfg(windows)]
            let guard = ShmUnlinkOnDrop { shm_name: name };
            #[cfg(not(windows))]
            let guard = {
                let _ = name;
                ShmUnlinkOnDrop {}
            };
            Arc::new(guard)
        });
        Self {
            region,
            unlink_guard,
            offset: start,
            end,
            chunk_size: SHM_CHUNK_SIZE,
        }
    }

    fn next_chunk(&mut self) -> Option<Bytes> {
        if self.offset >= self.end {
            return None;
        }
        let next_end = self.offset.saturating_add(self.chunk_size).min(self.end);
        let chunk = Bytes::from_owner(OwnedShmChunk {
            region: Arc::clone(&self.region),
            _unlink_guard: self.unlink_guard.as_ref().map(Arc::clone),
            start: self.offset,
            end: next_end,
        });
        self.offset = next_end;
        Some(chunk)
    }
}

/// Produce an iterator of zero-copy bounded (`<= SHM_CHUNK_SIZE`) `Bytes` chunks over a mapped
/// `ShmRegion` slice.
pub(crate) fn shm_region_chunks(
    region: Arc<ShmRegion>,
    start: usize,
    end: usize,
    unlink_on_drop_name: Option<String>,
) -> impl Iterator<Item = Bytes> {
    let mut source = ShmChunkSource::new(region, start, end, unlink_on_drop_name);
    std::iter::from_fn(move || source.next_chunk())
}

/// Boxed error type for boxed streaming HTTP request and response bodies.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Unsync boxed HTTP body supporting `!Sync` streaming bodies such as `tonic::body::Body`.
pub type BoxBody = UnsyncBoxBody<Bytes, BoxError>;

enum FrameSource {
    Channel(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>),
    Inline(VecDeque<Frame<Bytes>>),
    ShmChunkSource(Box<ShmChunkSource>),
}

/// Progressive multi-chunk and trailer body stream backed either by an `mpsc::Receiver`
/// or an inline queue of pre-encoded frames.
pub struct FrameReceiver {
    source: FrameSource,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl FrameReceiver {
    /// Wrap a bounded Tokio `mpsc::Receiver` as an HTTP body.
    #[inline]
    pub fn new(rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>) -> Self {
        Self {
            source: FrameSource::Channel(rx),
            on_drop: None,
        }
    }

    /// Wrap a pre-encoded queue of HTTP body frames without allocating an `mpsc` channel.
    #[inline]
    pub fn from_frames(frames: VecDeque<Frame<Bytes>>) -> Self {
        Self {
            source: FrameSource::Inline(frames),
            on_drop: None,
        }
    }

    /// Wrap an immutable shared-memory mapping slice for zero-copy bounded chunk streaming.
    #[inline]
    pub fn from_shm_region(
        region: Arc<ShmRegion>,
        start: usize,
        end: usize,
        unlink_on_drop_name: Option<String>,
    ) -> Self {
        Self {
            source: FrameSource::ShmChunkSource(Box::new(ShmChunkSource::new(
                region,
                start,
                end,
                unlink_on_drop_name,
            ))),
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
            source: FrameSource::Channel(rx),
            on_drop: Some(Box::new(on_drop)),
        }
    }

    /// Return the underlying `mpsc::Receiver` if channel-backed, or `None` for inline frame queues.
    #[cfg(test)]
    #[inline]
    pub(crate) fn try_into_channel(
        mut self,
    ) -> Option<mpsc::Receiver<Result<Frame<Bytes>, Infallible>>> {
        self.on_drop = None;
        match std::mem::replace(&mut self.source, FrameSource::Inline(VecDeque::new())) {
            FrameSource::Channel(rx) => Some(rx),
            FrameSource::Inline(_) | FrameSource::ShmChunkSource(_) => None,
        }
    }

    /// Consume the wrapper and return a channel receiver without running the drop hook.
    ///
    /// For channel-backed receivers this returns the underlying `mpsc::Receiver` directly.
    /// For inline frame queues created via [`FrameReceiver::from_frames`], all queued frames
    /// are drained into a bounded `mpsc::channel` sized to `frames.len().max(1)`.
    /// For shared-memory chunk sources created via [`FrameReceiver::from_shm_region`], a
    /// bounded streaming pump emits `<= 256 KiB` zero-copy slices with backpressure instead
    /// of eagerly buffering the full mapping.
    #[inline]
    pub fn into_inner(mut self) -> mpsc::Receiver<Result<Frame<Bytes>, Infallible>> {
        self.on_drop = None;
        match std::mem::replace(&mut self.source, FrameSource::Inline(VecDeque::new())) {
            FrameSource::Channel(rx) => rx,
            FrameSource::Inline(frames) => {
                let (tx, rx) = mpsc::channel(frames.len().max(1));
                for frame in frames {
                    let _ = tx.try_send(Ok(frame));
                }
                rx
            }
            FrameSource::ShmChunkSource(mut src) => {
                const SHM_PUMP_DEPTH: usize = 8;
                let (tx, rx) = mpsc::channel(SHM_PUMP_DEPTH);
                if tokio::runtime::Handle::try_current().is_ok() {
                    tokio::spawn(async move {
                        while let Some(chunk) = src.next_chunk() {
                            if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                                break;
                            }
                        }
                    });
                } else {
                    let _ = std::thread::Builder::new()
                        .name("vtb-shm-body-pump".to_owned())
                        .spawn(move || {
                            while let Some(chunk) = src.next_chunk() {
                                if tx.blocking_send(Ok(Frame::data(chunk))).is_err() {
                                    break;
                                }
                            }
                        });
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
        match &mut self.source {
            FrameSource::Channel(rx) => rx.poll_recv(cx),
            FrameSource::Inline(frames) => Poll::Ready(frames.pop_front().map(Ok)),
            FrameSource::ShmChunkSource(src) => {
                Poll::Ready(src.next_chunk().map(|chunk| Ok(Frame::data(chunk))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.source {
            FrameSource::Inline(frames) => frames.is_empty(),
            FrameSource::ShmChunkSource(src) => src.offset >= src.end,
            FrameSource::Channel(_) => false,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.source {
            FrameSource::ShmChunkSource(src) => {
                SizeHint::with_exact(src.end.saturating_sub(src.offset) as u64)
            }
            FrameSource::Inline(_) | FrameSource::Channel(_) => SizeHint::default(),
        }
    }
}

/// Unified HTTP response body:
/// - `Full(Full<Bytes>)` for zero-allocation unary responses
/// - `Stream(FrameReceiver)` for chunked, SSE, and trailer-bearing responses
/// - `Boxed(BoxBody)` for arbitrary `!Sync` `Send + 'static` streaming bodies (e.g. `tonic::body::Body`)
pub enum ResponseBody {
    Full(Full<Bytes>),
    Stream(FrameReceiver),
    Boxed(BoxBody),
}

impl std::fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full(_) => f.write_str("ResponseBody::Full(..)"),
            Self::Stream(_) => f.write_str("ResponseBody::Stream(..)"),
            Self::Boxed(_) => f.write_str("ResponseBody::Boxed(..)"),
        }
    }
}

impl From<Full<Bytes>> for ResponseBody {
    #[inline]
    fn from(full: Full<Bytes>) -> Self {
        Self::Full(full)
    }
}

impl From<FrameReceiver> for ResponseBody {
    #[inline]
    fn from(rx: FrameReceiver) -> Self {
        Self::Stream(rx)
    }
}

struct DropGuardBody<F: FnOnce() + Send + 'static> {
    inner: ResponseBody,
    on_drop: Option<F>,
}

impl<F: FnOnce() + Send + 'static> Unpin for DropGuardBody<F> {}

impl<F: FnOnce() + Send + 'static> Drop for DropGuardBody<F> {
    fn drop(&mut self) {
        if let Some(on_drop) = self.on_drop.take() {
            on_drop();
        }
    }
}

impl<F: FnOnce() + Send + 'static> Body for DropGuardBody<F> {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl ResponseBody {
    /// Attach a drop hook invoked when this response body is dropped after completion or disconnect.
    pub fn with_drop_guard(self, on_drop: impl FnOnce() + Send + 'static) -> Self {
        boxed_body(DropGuardBody {
            inner: self,
            on_drop: Some(on_drop),
        })
    }
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = BoxError;

    #[inline]
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Full(full) => match Pin::new(full).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                Poll::Ready(Some(Err(infallible))) => match infallible {},
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
            Self::Stream(stream) => match Pin::new(stream).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                Poll::Ready(Some(Err(infallible))) => match infallible {},
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
            Self::Boxed(boxed) => Pin::new(boxed).poll_frame(cx),
        }
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        match self {
            Self::Full(full) => full.is_end_stream(),
            Self::Stream(stream) => stream.is_end_stream(),
            Self::Boxed(boxed) => boxed.is_end_stream(),
        }
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Full(full) => full.size_hint(),
            Self::Stream(stream) => stream.size_hint(),
            Self::Boxed(boxed) => boxed.size_hint(),
        }
    }
}

/// Canonical HTTP response type used across `vertebra-http`.
pub type HttpResponse = Response<ResponseBody>;

/// Wrap a contiguous byte buffer in the zero-allocation unary [`ResponseBody::Full`] variant.
#[inline]
pub fn full_body(bytes: impl Into<Bytes>) -> ResponseBody {
    ResponseBody::Full(Full::new(bytes.into()))
}

/// Wrap a frame receiver in the progressive streaming [`ResponseBody::Stream`] variant.
#[inline]
pub fn stream_body(rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>) -> ResponseBody {
    ResponseBody::Stream(FrameReceiver::new(rx))
}

/// Box an arbitrary `!Sync` `Send + 'static` streaming HTTP body into [`ResponseBody::Boxed`].
#[inline]
pub fn boxed_body<B>(body: B) -> ResponseBody
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    ResponseBody::Boxed(UnsyncBoxBody::new(body.map_err(Into::into)))
}

/// Response body wrapper holding an [`OwnedAdmissionPermit`] until streaming completion or drop.
///
/// Inspects initial HTTP status, initial and trailing `grpc-status` headers, and frame errors,
/// recording `record_success()` or `record_failure()` at most once across EOF, error, or drop.
pub struct PermitGuardBody {
    inner: ResponseBody,
    permit: Option<OwnedAdmissionPermit>,
    failed: bool,
    saw_trailers: bool,
}

impl PermitGuardBody {
    /// Wrap `inner` with `permit` and an initial failure verdict (e.g. HTTP 5xx or non-zero initial `grpc-status`).
    pub fn new(inner: ResponseBody, permit: OwnedAdmissionPermit, initial_failed: bool) -> Self {
        Self {
            inner,
            permit: Some(permit),
            failed: initial_failed,
            saw_trailers: false,
        }
    }

    /// Return `true` when any `grpc-status` value in `headers` is non-UTF-8 or not `"0"`.
    #[inline]
    pub fn has_nonzero_grpc_status(headers: &HeaderMap) -> bool {
        headers
            .get_all("grpc-status")
            .iter()
            .any(|val| match val.to_str() {
                Ok(raw) => raw.trim() != "0",
                Err(_) => true,
            })
    }
}

impl Drop for PermitGuardBody {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            if self.failed {
                permit.record_failure();
            } else if self.saw_trailers || self.inner.is_end_stream() {
                permit.record_success();
            } else {
                drop(permit);
            }
        }
    }
}

impl Body for PermitGuardBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref() {
                    self.saw_trailers = true;
                    if Self::has_nonzero_grpc_status(trailers) {
                        self.failed = true;
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.failed = true;
                if let Some(permit) = self.permit.take() {
                    permit.record_failure();
                }
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                if let Some(permit) = self.permit.take() {
                    if self.failed {
                        permit.record_failure();
                    } else {
                        permit.record_success();
                    }
                }
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Request body passed directly to mounted streaming services without full-body buffering.
pub enum StreamingBody {
    /// Live Hyper incoming request stream (zero intermediate buffering on HTTP/1.1 and HTTP/2).
    Incoming(Incoming),
    /// Pre-buffered request body (used by HTTP/3 QUIC and in-process tests).
    Buffered(Full<Bytes>),
}

impl std::fmt::Debug for StreamingBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incoming(_) => f.write_str("StreamingBody::Incoming(..)"),
            Self::Buffered(_) => f.write_str("StreamingBody::Buffered(..)"),
        }
    }
}

impl Body for StreamingBody {
    type Data = Bytes;
    type Error = BoxError;

    #[inline]
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Incoming(incoming) => match Pin::new(incoming).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(Box::new(err)))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
            Self::Buffered(full) => match Pin::new(full).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                Poll::Ready(Some(Err(infallible))) => match infallible {},
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
        }
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        match self {
            Self::Incoming(incoming) => incoming.is_end_stream(),
            Self::Buffered(full) => full.is_end_stream(),
        }
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Incoming(incoming) => incoming.size_hint(),
            Self::Buffered(full) => full.size_hint(),
        }
    }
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

    /// Construct a zero-copy streaming response backed by a mapped `ShmRegion` slice.
    pub fn from_shm_region(
        status: u16,
        headers_mp: bytes::Bytes,
        region: Arc<ShmRegion>,
        start: usize,
        end: usize,
        unlink_on_drop_name: Option<String>,
    ) -> Self {
        Self {
            status,
            headers_mp,
            body: Bytes::new(),
            stream_rx: Some(FrameReceiver::from_shm_region(
                region,
                start,
                end,
                unlink_on_drop_name,
            )),
        }
    }
}
