//! Bounded progressive response delivery shared by embedded and SHM dispatchers.

use std::convert::Infallible;
use std::sync::{Arc, OnceLock, RwLock};

use bytes::Bytes;
use dashmap::DashMap;
use http::{HeaderMap, HeaderName, HeaderValue};
use hyper::body::Frame;
use rustc_hash::FxBuildHasher;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};
use vertebra_core::bridge::{ResponseStreamFrame, StreamDelivery, TryStreamDelivery};
use vertebra_core::sse_control::{decode_attach_request, decode_topic_op};
use vertebra_core::transport::push_compact_pair;

use crate::body::PendingResponse;
use crate::response::encode_response_headers;
use crate::sse::{AttachOutcome, SseHub};

const SSE_DEFAULT_HEADERS: [(&[u8], &[u8]); 3] = [
    (b"content-type", b"text/event-stream"),
    (b"cache-control", b"no-cache, no-transform"),
    (b"x-accel-buffering", b"no"),
];

pub(crate) type FrameSender = mpsc::Sender<Result<Frame<Bytes>, Infallible>>;

#[derive(Clone)]
struct StreamEntry {
    sender: FrameSender,
    worker: Option<u32>,
    cancelled: CancellationToken,
}

/// Receiver of `(worker, request_id)` for a worker-owned stream whose client went away.
pub type StreamCloseSink = Arc<dyn Fn(u32, u64) + Send + Sync>;

/// Receiver of `(worker, request_id, credits)` granting additional per-stream frames to a worker.
pub type StreamCreditSink = Arc<dyn Fn(u32, u64, u64) + Send + Sync>;

/// Default bounded per-stream frame queue capacity.
pub const DEFAULT_STREAM_QUEUE_DEPTH: usize = 64;

struct RegistryInner {
    streams: DashMap<u64, StreamEntry, FxBuildHasher>,
    capacity: usize,
    close_sink: RwLock<Option<StreamCloseSink>>,
    credit_sink: RwLock<Option<StreamCreditSink>>,
    hub: OnceLock<Arc<SseHub>>,
}

impl RegistryInner {
    fn notify_closed(&self, request_id: u64, entry: &StreamEntry) {
        let Some(worker) = entry.worker else {
            return;
        };
        if let Ok(sink) = self.close_sink.read()
            && let Some(sink) = sink.as_ref()
        {
            sink(worker, request_id);
        }
    }

    fn remove(&self, request_id: u64) -> Option<StreamEntry> {
        let entry = self.streams.remove(&request_id).map(|(_, entry)| entry);
        if let Some(entry) = &entry {
            entry.cancelled.cancel();
        }
        entry
    }

    fn close_stream_on_disconnect(&self, request_id: u64) -> bool {
        let Some(entry) = self.remove(request_id) else {
            return false;
        };
        self.notify_closed(request_id, &entry);
        true
    }
}

/// Per-response bounded channels with producer backpressure and disconnect reporting.
#[derive(Clone)]
pub struct ResponseStreamRegistry {
    inner: Arc<RegistryInner>,
}

impl Default for ResponseStreamRegistry {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_STREAM_QUEUE_DEPTH)
    }
}

impl ResponseStreamRegistry {
    /// Limit buffered frames per stream, with a minimum capacity of one.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                streams: DashMap::with_hasher(FxBuildHasher),
                capacity: capacity.max(1),
                close_sink: RwLock::new(None),
                credit_sink: RwLock::new(None),
                hub: OnceLock::new(),
            }),
        }
    }

    /// Route SSE hub control frames to `hub`. Returns `false` when a hub is already bound.
    pub fn bind_hub(&self, hub: Arc<SseHub>) -> bool {
        self.inner.hub.set(hub).is_ok()
    }

    /// Apply a hub publish frame, or complete an attach frame with a hub subscription.
    fn route_hub(
        &self,
        frame: ResponseStreamFrame,
        complete: impl FnOnce(u64, PendingResponse) -> bool,
    ) -> StreamDelivery {
        let hub = self.inner.hub.get();
        if frame.is_sse_publish() {
            let Some(hub) = hub else {
                debug!("SSE hub publish dropped: no hub bound");
                return StreamDelivery::Accepted;
            };
            match decode_topic_op(&frame.headers_raw) {
                Some(op) => hub.apply(op, frame.body),
                None => warn!("SSE hub publish dropped: undecodable topic operation"),
            }
            return StreamDelivery::Accepted;
        }
        let response = match hub {
            None => Self::status_only(503),
            Some(hub) => match decode_attach_request(&frame.body) {
                None => {
                    warn!(
                        id = frame.request_id,
                        "SSE hub attach failed: undecodable request"
                    );
                    Self::status_only(500)
                }
                Some(request) => match hub.attach(request) {
                    AttachOutcome::Stream(rx) => {
                        let missing: [bool; 3] = SSE_DEFAULT_HEADERS.map(|(name, _)| {
                            !frame
                                .iter_headers()
                                .any(|(k, _)| k.eq_ignore_ascii_case(name))
                        });
                        let headers_mp = if missing.iter().any(|&is_missing| is_missing) {
                            let mut buf = Vec::with_capacity(frame.headers_raw.len() + 96);
                            buf.extend_from_slice(&frame.headers_raw);
                            for ((name, value), is_missing) in
                                SSE_DEFAULT_HEADERS.iter().zip(missing)
                            {
                                if is_missing {
                                    let wrote = push_compact_pair(&mut buf, name, value);
                                    debug_assert!(wrote);
                                }
                            }
                            Bytes::from(buf)
                        } else {
                            frame.headers_raw
                        };
                        PendingResponse::streaming(frame.status, headers_mp, rx)
                    }
                    AttachOutcome::Rejected { status, body } => PendingResponse::unary(
                        status,
                        encode_response_headers(&[(
                            b"content-type".to_vec(),
                            b"application/json".to_vec(),
                        )]),
                        body,
                    ),
                    AttachOutcome::NotFound => Self::status_only(404),
                },
            },
        };
        if complete(frame.request_id, response) {
            StreamDelivery::Accepted
        } else {
            StreamDelivery::Closed
        }
    }

    fn status_only(status: u16) -> PendingResponse {
        PendingResponse::unary(status, encode_response_headers(&[]), Bytes::new())
    }

    /// Report each worker-owned stream removed because its client went away.
    ///
    /// The sink runs immediately on receiver drop (`close_stream_on_disconnect`),
    /// a failed delivery, and the periodic sweep. It does not run for `close_worker`
    /// or a terminal frame.
    pub fn set_close_sink(&self, sink: StreamCloseSink) {
        if let Ok(mut registered) = self.inner.close_sink.write() {
            *registered = Some(sink);
        }
    }

    /// Register a sink invoked when a worker stream regains staging capacity credits.
    pub fn set_credit_sink(&self, sink: StreamCreditSink) {
        if let Ok(mut registered) = self.inner.credit_sink.write() {
            *registered = Some(sink);
        }
    }

    /// Notify the worker owning `request_id` that `credits` additional stream frames may be sent.
    pub fn return_credit(&self, request_id: u64, credits: u64) {
        if credits == 0 {
            return;
        }
        let Some(worker) = self
            .inner
            .streams
            .get(&request_id)
            .and_then(|entry| entry.worker)
        else {
            return;
        };
        if let Ok(sink) = self.inner.credit_sink.read()
            && let Some(sink) = sink.as_ref()
        {
            sink(worker, request_id, credits);
        }
    }

    /// Immediately close `request_id` on client disconnect and invoke `close_sink` once.
    pub fn close_stream_on_disconnect(&self, request_id: u64) -> bool {
        self.inner.close_stream_on_disconnect(request_id)
    }

    fn remove_closed(&self, request_id: u64) {
        let _ = self.inner.close_stream_on_disconnect(request_id);
    }

    /// Return the configured per-stream bounded frame capacity.
    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }

    /// Close and cancel a single stream if still active.
    pub fn close(&self, request_id: u64) -> bool {
        self.inner.remove(request_id).is_some()
    }

    /// Return the underlying frame channel sender and cancellation token for an active stream.
    pub(crate) fn stream_handles(
        &self,
        request_id: u64,
    ) -> Option<(FrameSender, CancellationToken)> {
        self.inner
            .streams
            .get(&request_id)
            .map(|entry| (entry.sender.clone(), entry.cancelled.clone()))
    }

    /// Decode HTTP trailers carried by a stream frame.
    pub(crate) fn decode_trailers(frame: &ResponseStreamFrame) -> HeaderMap {
        Self::trailers(frame)
    }

    /// Finalize stream state after sending a continuation frame (`terminal` / `!delivered`).
    pub(crate) fn complete_continuation(
        &self,
        request_id: u64,
        terminal: bool,
        delivered: bool,
    ) -> StreamDelivery {
        self.finish(request_id, terminal, delivered)
    }

    /// Remove stream when an error frame terminates it from the worker side.
    pub(crate) fn handle_error_frame(&self, frame: &ResponseStreamFrame) -> StreamDelivery {
        let sender = self.inner.remove(frame.request_id);
        if sender.is_some() {
            warn!(
                id = frame.request_id,
                "worker terminated response stream with an error"
            );
            StreamDelivery::Accepted
        } else {
            StreamDelivery::Closed
        }
    }

    /// Non-blocking stream frame delivery safe to invoke while attached to Python.
    ///
    /// Returns [`TryStreamDelivery::WouldBlock`] with the original frame when the bounded
    /// stream channel cannot immediately accept the frame's body and/or trailers.
    pub fn try_deliver(
        &self,
        frame: ResponseStreamFrame,
        complete: impl FnOnce(u64, PendingResponse) -> bool,
    ) -> TryStreamDelivery {
        if frame.is_sse_publish() || frame.is_sse_attach() {
            return match self.route_hub(frame, complete) {
                StreamDelivery::Accepted => TryStreamDelivery::Accepted,
                StreamDelivery::Closed => TryStreamDelivery::Closed,
            };
        }
        if frame.is_first() {
            return match self.route_first(frame, complete) {
                StreamDelivery::Accepted => TryStreamDelivery::Accepted,
                StreamDelivery::Closed => TryStreamDelivery::Closed,
            };
        }
        let Some(sender) = self.take_sender(&frame) else {
            return TryStreamDelivery::Closed;
        };
        if sender.sender.is_closed() {
            self.remove_closed(frame.request_id);
            return TryStreamDelivery::Closed;
        }
        if frame.is_error() {
            return TryStreamDelivery::Accepted;
        }
        let has_body = !frame.body.is_empty();
        let has_trailers = frame.has_trailers();
        let needed = usize::from(has_body) + usize::from(has_trailers);
        if needed == 0 {
            return match self.finish(frame.request_id, frame.is_terminal(), true) {
                StreamDelivery::Accepted => TryStreamDelivery::Accepted,
                StreamDelivery::Closed => TryStreamDelivery::Closed,
            };
        }
        let mut permits = match sender.sender.try_reserve_many(needed) {
            Ok(permits) => permits,
            Err(mpsc::error::TrySendError::Full(())) => {
                return TryStreamDelivery::WouldBlock(frame);
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                self.remove_closed(frame.request_id);
                return TryStreamDelivery::Closed;
            }
        };
        let trailers = has_trailers.then(|| Self::trailers(&frame));
        let terminal = frame.is_terminal();
        let request_id = frame.request_id;
        if has_body && let Some(permit) = permits.next() {
            permit.send(Ok(Frame::data(frame.body)));
        }
        if let Some(trailers) = trailers
            && let Some(permit) = permits.next()
        {
            permit.send(Ok(Frame::trailers(trailers)));
        }
        match self.finish(request_id, terminal, true) {
            StreamDelivery::Accepted => TryStreamDelivery::Accepted,
            StreamDelivery::Closed => TryStreamDelivery::Closed,
        }
    }

    /// Deliver on a detached producer thread, blocking while the client applies backpressure.
    pub fn deliver_blocking(
        &self,
        frame: ResponseStreamFrame,
        complete: impl FnOnce(u64, PendingResponse) -> bool,
    ) -> StreamDelivery {
        if frame.is_sse_publish() || frame.is_sse_attach() {
            return self.route_hub(frame, complete);
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            error!("blocking response stream delivery attempted inside Tokio runtime");
            return StreamDelivery::Closed;
        }
        if frame.is_first() {
            return self.route_first(frame, complete);
        }
        let Some(sender) = self.take_sender(&frame) else {
            return StreamDelivery::Closed;
        };
        if sender.sender.is_closed() {
            self.remove_closed(frame.request_id);
            return StreamDelivery::Closed;
        }
        if frame.is_error() {
            return StreamDelivery::Accepted;
        }
        let trailers = frame.has_trailers().then(|| Self::trailers(&frame));
        let terminal = frame.is_terminal();
        let request_id = frame.request_id;
        let delivered = (frame.body.is_empty()
            || sender
                .sender
                .blocking_send(Ok(Frame::data(frame.body)))
                .is_ok())
            && trailers.is_none_or(|trailers| {
                sender
                    .sender
                    .blocking_send(Ok(Frame::trailers(trailers)))
                    .is_ok()
            });
        self.finish(request_id, terminal, delivered)
    }

    /// Deliver from an async reader without dropping frames when its channel fills.
    pub async fn deliver(
        &self,
        frame: ResponseStreamFrame,
        complete: impl FnOnce(u64, PendingResponse) -> bool,
    ) -> StreamDelivery {
        if frame.is_sse_publish() || frame.is_sse_attach() {
            return self.route_hub(frame, complete);
        }
        if frame.is_first() {
            return self.route_first(frame, complete);
        }
        let Some(sender) = self.take_sender(&frame) else {
            return StreamDelivery::Closed;
        };
        if sender.sender.is_closed() {
            self.remove_closed(frame.request_id);
            return StreamDelivery::Closed;
        }
        if frame.is_error() {
            return StreamDelivery::Accepted;
        }
        let trailers = frame.has_trailers().then(|| Self::trailers(&frame));
        let terminal = frame.is_terminal();
        let request_id = frame.request_id;
        let mut delivered =
            frame.body.is_empty() || Self::send(&sender, Frame::data(frame.body)).await;
        if delivered && let Some(trailers) = trailers {
            delivered = Self::send(&sender, Frame::trailers(trailers)).await;
        }
        self.finish(request_id, terminal, delivered)
    }

    async fn send(entry: &StreamEntry, frame: Frame<Bytes>) -> bool {
        tokio::select! {
            biased;
            _ = entry.cancelled.cancelled() => false,
            sent = entry.sender.send(Ok(frame)) => sent.is_ok(),
        }
    }

    /// Associate a stream with its worker before releasing the correlation shard lock.
    pub fn set_worker(&self, request_id: u64, worker: u32) {
        if let Some(mut entry) = self.inner.streams.get_mut(&request_id) {
            entry.worker = Some(worker);
        }
    }

    /// Close streams owned by a terminated worker, waking backpressured async deliveries.
    pub fn close_worker(&self, worker: u32) -> usize {
        let mut closed = 0;
        self.inner.streams.retain(|_, entry| {
            if entry.worker == Some(worker) {
                entry.cancelled.cancel();
                closed += 1;
                false
            } else {
                true
            }
        });
        closed
    }

    /// Reclaim dropped receivers during the dispatcher's existing periodic sweep.
    pub fn sweep_closed(&self) {
        let mut closed = Vec::new();
        self.inner.streams.retain(|request_id, entry| {
            if entry.sender.is_closed() {
                entry.cancelled.cancel();
                if let Some(worker) = entry.worker {
                    closed.push((worker, *request_id));
                }
                false
            } else {
                true
            }
        });
        if closed.is_empty() {
            return;
        }
        if let Ok(sink) = self.inner.close_sink.read()
            && let Some(sink) = sink.as_ref()
        {
            for (worker, request_id) in closed {
                sink(worker, request_id);
            }
        }
    }

    /// Count responses whose producers still own an active stream channel.
    pub fn active_streams(&self) -> usize {
        self.inner.streams.len()
    }

    /// Return `true` if `request_id` already owns an active progressive stream channel.
    pub fn is_active(&self, request_id: u64) -> bool {
        self.inner.streams.contains_key(&request_id)
    }

    fn route_first(
        &self,
        frame: ResponseStreamFrame,
        complete: impl FnOnce(u64, PendingResponse) -> bool,
    ) -> StreamDelivery {
        let is_terminal = frame.is_terminal();
        let headers_mp = frame.headers_raw;
        if is_terminal {
            return if complete(
                frame.request_id,
                PendingResponse::unary(frame.status, headers_mp, frame.body),
            ) {
                StreamDelivery::Accepted
            } else {
                StreamDelivery::Closed
            };
        }
        let (sender, receiver) = mpsc::channel(self.inner.capacity);
        if !frame.body.is_empty() {
            sender
                .try_send(Ok(Frame::data(frame.body)))
                .expect("new stream channel has capacity");
        }
        let entry = StreamEntry {
            sender,
            worker: None,
            cancelled: CancellationToken::new(),
        };
        self.inner.streams.insert(frame.request_id, entry.clone());
        let weak_inner = Arc::downgrade(&self.inner);
        let req_id = frame.request_id;
        let response = PendingResponse::streaming_with_drop_guard(
            frame.status,
            headers_mp,
            receiver,
            move || {
                if let Some(inner) = weak_inner.upgrade() {
                    inner.close_stream_on_disconnect(req_id);
                }
            },
        );
        if !complete(frame.request_id, response)
            || entry.sender.is_closed()
            || entry.cancelled.is_cancelled()
        {
            self.inner.remove(frame.request_id);
            return StreamDelivery::Closed;
        }
        StreamDelivery::Accepted
    }

    fn take_sender(&self, frame: &ResponseStreamFrame) -> Option<StreamEntry> {
        if frame.is_error() {
            let sender = self.inner.remove(frame.request_id);
            if sender.is_some() {
                warn!(
                    id = frame.request_id,
                    "worker terminated response stream with an error"
                );
            }
            return sender;
        }
        let sender = self
            .inner
            .streams
            .get(&frame.request_id)
            .map(|entry| entry.value().clone());
        if sender.is_none() {
            debug!(
                id = frame.request_id,
                "no active response stream for continuation"
            );
        }
        sender
    }

    fn trailers(frame: &ResponseStreamFrame) -> HeaderMap {
        let mut trailers = HeaderMap::new();
        for (name, value) in frame.iter_headers() {
            if let (Ok(name), Ok(value)) =
                (HeaderName::from_bytes(name), HeaderValue::from_bytes(value))
            {
                trailers.append(name, value);
            }
        }
        trailers
    }

    fn finish(&self, request_id: u64, terminal: bool, delivered: bool) -> StreamDelivery {
        if !delivered {
            self.remove_closed(request_id);
        } else if terminal {
            self.inner.remove(request_id);
        }
        if delivered {
            StreamDelivery::Accepted
        } else {
            StreamDelivery::Closed
        }
    }
}
