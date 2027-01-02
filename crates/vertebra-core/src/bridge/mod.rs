//! Zero-copy in-process batch bridge between the HTTP server and Python workers.
//!
//! Embedded requests arrive in batches of [`InProcessRequest`] values.
//!
//! Responses complete either directly through a registered [`ResponseSink`]
//! callback on the submitting worker thread or through an unbounded lock-free
//! `tokio::sync::mpsc` channel.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::time::Duration;

use crate::buffer::CacheLine;
use crate::notify::Notifier;
use crate::realtime::{GrantPut, GrantRecord};
use crate::transport::{
    BatchSnapshot, InProcessRequest, Transport, TransportError, iter_raw_headers,
};

/// Direct single-response completion callback registered by the embedded HTTP dispatcher.
pub type ResponseSink = Arc<dyn Fn(BridgeResponse) + Send + Sync>;

/// Direct batch-response completion callback registered by the embedded HTTP dispatcher.
pub type BatchResponseSink = Arc<dyn Fn(Vec<BridgeResponse>) + Send + Sync>;

/// Ordered response frame sent through the dedicated streaming sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseStreamFrame {
    pub request_id: u64,
    pub status: u16,
    pub flags: u16,
    pub headers_raw: bytes::Bytes,
    pub body: bytes::Bytes,
}

impl ResponseStreamFrame {
    pub fn is_first(&self) -> bool {
        self.flags & crate::ipc::FLAG_HEADERS_SENT != 0
    }

    pub fn is_terminal(&self) -> bool {
        self.flags & (crate::ipc::FLAG_FINAL | crate::ipc::FLAG_ERROR) != 0
    }

    pub fn has_trailers(&self) -> bool {
        self.flags & crate::ipc::FLAG_TRAILERS != 0
    }

    pub fn is_error(&self) -> bool {
        self.flags & crate::ipc::FLAG_ERROR != 0
    }

    /// Frame carries an SSE hub topic operation instead of response data.
    pub fn is_sse_publish(&self) -> bool {
        self.flags & crate::ipc::FLAG_SSE_PUBLISH != 0
    }

    /// Frame completes its request with an SSE hub subscription.
    pub fn is_sse_attach(&self) -> bool {
        self.flags & crate::ipc::FLAG_SSE_ATTACH != 0
    }

    /// Frame payload carries an encoded `VASR` named shared-memory reference descriptor.
    pub fn is_arrow_shm_ref(&self) -> bool {
        self.flags & crate::ipc::FLAG_ARROW_SHM_REF != 0
    }

    pub fn iter_headers(&self) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
        iter_raw_headers(&self.headers_raw)
    }
}

/// Whether a stream frame reaches its client or the client is disconnected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDelivery {
    Accepted,
    Closed,
}

/// Outcome of a non-blocking embedded stream frame submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TryStreamDelivery {
    Accepted,
    WouldBlock(ResponseStreamFrame),
    Closed,
}

/// Streaming callback that may block until the client accepts a frame.
/// Invoke only outside async runtime threads, with the Python GIL detached.
pub type StreamSink = Arc<dyn Fn(ResponseStreamFrame) -> StreamDelivery + Send + Sync>;

/// Non-blocking streaming callback safe to invoke while attached to Python.
/// Must return `TryStreamDelivery::WouldBlock(frame)` rather than blocking.
pub type TryStreamSink = Arc<dyn Fn(ResponseStreamFrame) -> TryStreamDelivery + Send + Sync>;

/// Direct pub/sub publish callback registered by the embedded HTTP server.
///
/// Returns `0` when suppressed (for example by idempotency deduplication) and a non-zero
/// event ID when delivered.
pub type PubSubSink = Arc<dyn Fn(&str, &[u8], Option<&str>) -> u64 + Send + Sync>;

/// Discovery document handed from a Python worker to the embedded HTTP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryUpdate {
    pub path: String,
    pub body: bytes::Bytes,
    pub content_type: String,
    pub etag: String,
    pub headers: Vec<(String, String)>,
    pub preflight_headers: Vec<(String, String)>,
}

/// Discovery event handed from a worker to the HTTP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryEvent {
    Publish(DiscoveryUpdate),
    Withdraw { path: String, etag: String },
}

impl DiscoveryEvent {
    /// Return the discovery document path addressed by this event.
    pub fn path(&self) -> &str {
        match self {
            Self::Publish(update) => &update.path,
            Self::Withdraw { path, .. } => path,
        }
    }
}

/// Discovery event callback registered by the embedded HTTP server.
///
/// Returns `true` when the event was accepted by the discovery cache.
pub type DiscoveryEventSink = Arc<dyn Fn(DiscoveryEvent) -> bool + Send + Sync>;

/// Decoded SHM broker discovery channel frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShmDiscoveryFrame {
    Withdraw { path: String, etag: String },
    Publish(DiscoveryUpdate),
    PublishOverflow { shm_name: String, total_len: usize },
}

/// Ticket grant insert callback registered by the embedded HTTP server.
///
/// Returns the outcome of the insert into the ingress grant store.
pub type RealtimeGrantSink = Arc<dyn Fn(GrantRecord) -> GrantPut + Send + Sync>;

/// Distinct discovery paths [`BatchBridge`] holds before a sink is registered.
const DISCOVERY_PENDING_MAX_PATHS: usize = 64;

/// Discovery sink and the events queued before it was registered, guarded together.
#[derive(Default)]
struct DiscoveryState {
    sink: Option<DiscoveryEventSink>,
    pending: Vec<DiscoveryEvent>,
}

/// Boxed `Send + 'static` future returned by transport-agnostic WebTransport trait methods.
pub type WebTransportFuture<T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'static>>;

/// Errors returned by transport-agnostic [`WebTransportSessionOps`] and [`WebTransportStreamOps`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WebTransportBridgeError {
    #[error("WebTransport session {0} is closed")]
    SessionClosed(u64),
    #[error("WebTransport stream error: {0}")]
    Stream(String),
    #[error("WebTransport datagram error: {0}")]
    Datagram(String),
    #[error("WebTransport protocol error: {0}")]
    Protocol(String),
}

/// Shared handle to a transport-agnostic WebTransport bidirectional stream.
pub type WebTransportStreamHandle = Arc<dyn WebTransportStreamOps>;

/// Shared handle to a transport-agnostic WebTransport unidirectional receive stream.
pub type WebTransportRecvStreamHandle = Arc<dyn WebTransportRecvStreamOps>;

/// Shared handle to a transport-agnostic WebTransport unidirectional send stream.
pub type WebTransportSendStreamHandle = Arc<dyn WebTransportSendStreamOps>;

/// Shared handle to a transport-agnostic WebTransport session.
pub type WebTransportSessionHandle = Arc<dyn WebTransportSessionOps>;

/// Direct WebTransport session callback registered by an embedded Python worker.
pub type WebTransportSink = Arc<dyn Fn(WebTransportSessionHandle) + Send + Sync>;

/// Transport-agnostic bidirectional WebTransport stream operations.
pub trait WebTransportStreamOps: Send + Sync {
    fn stream_id(&self) -> u64;
    fn recv(
        self: Arc<Self>,
        max_bytes: usize,
    ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>>;
    fn send(
        self: Arc<Self>,
        data: bytes::Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
}

/// Transport-agnostic incoming unidirectional WebTransport stream operations.
pub trait WebTransportRecvStreamOps: Send + Sync {
    fn stream_id(&self) -> u64;
    fn recv(
        self: Arc<Self>,
        max_bytes: usize,
    ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>>;
    fn stop_sending(
        self: Arc<Self>,
        error_code: u64,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
}

/// Transport-agnostic outgoing unidirectional WebTransport stream operations.
pub trait WebTransportSendStreamOps: Send + Sync {
    fn stream_id(&self) -> u64;
    fn send(
        self: Arc<Self>,
        data: bytes::Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
    fn reset(
        self: Arc<Self>,
        error_code: u64,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
}

/// Transport-agnostic WebTransport session operations.
pub trait WebTransportSessionOps: Send + Sync {
    fn session_id(&self) -> u64;
    fn path(&self) -> &str;
    fn headers(&self) -> &[(Vec<u8>, Vec<u8>)];
    fn accept_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>>;
    fn open_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>>;
    fn accept_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportRecvStreamHandle, WebTransportBridgeError>>;
    fn open_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportSendStreamHandle, WebTransportBridgeError>>;
    fn recv_datagram(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>>;
    fn send_datagram(&self, data: &[u8]) -> Result<(), WebTransportBridgeError>;
    fn close(
        self: Arc<Self>,
        error_code: u32,
        reason: String,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>>;
}

/// Shared-memory broker channel name carrying worker pub/sub publish frames.
pub const SHM_PUBSUB_CHANNEL: &[u8] = b"__vtb_pubsub__";

/// Shared-memory broker channel name carrying worker discovery event frames.
pub const SHM_DISCOVERY_CHANNEL: &[u8] = b"__vtb_discovery__";

/// SHM discovery channel opcode for document withdrawal (`[0x01][path_len: u8][path][etag]`).
pub const SHM_DISCOVERY_OP_WITHDRAW: u8 = 0x01;

/// SHM discovery channel opcode for inline document publish.
pub const SHM_DISCOVERY_OP_PUBLISH: u8 = 0x02;

/// SHM discovery channel opcode for named-SHM overflow document publish (`"ds"` region).
pub const SHM_DISCOVERY_OP_PUBLISH_OVERFLOW: u8 = 0x03;

/// Longest discovery document path a withdraw frame carries.
pub const SHM_DISCOVERY_MAX_PATH_BYTES: usize = 180;

const SHM_DISCOVERY_PUBLISH_HEADER_BYTES: usize = 14;

/// Encode `[op=0x01][path_len: u8][path][etag]` for the SHM discovery channel.
///
/// Returns `Err(total_len)` when the path exceeds [`SHM_DISCOVERY_MAX_PATH_BYTES`] or the frame
/// exceeds [`crate::broker::CHAN_MAX_PAYLOAD_BYTES`].
pub fn encode_shm_discovery_withdraw(path: &str, etag: &str) -> Result<Vec<u8>, usize> {
    let path_bytes = path.as_bytes();
    let etag_bytes = etag.as_bytes();
    let total_len = 2usize
        .saturating_add(path_bytes.len())
        .saturating_add(etag_bytes.len());
    if path_bytes.len() > SHM_DISCOVERY_MAX_PATH_BYTES
        || total_len > crate::broker::CHAN_MAX_PAYLOAD_BYTES
    {
        return Err(total_len);
    }
    let mut frame = Vec::with_capacity(total_len);
    frame.push(SHM_DISCOVERY_OP_WITHDRAW);
    frame.push(path_bytes.len() as u8);
    frame.extend_from_slice(path_bytes);
    frame.extend_from_slice(etag_bytes);
    Ok(frame)
}

fn discovery_publish_payload_len(update: &DiscoveryUpdate) -> Result<usize, usize> {
    let mut total = SHM_DISCOVERY_PUBLISH_HEADER_BYTES
        .saturating_add(update.path.len())
        .saturating_add(update.content_type.len())
        .saturating_add(update.etag.len())
        .saturating_add(update.body.len());
    for (name, val) in update.headers.iter().chain(update.preflight_headers.iter()) {
        total = total
            .saturating_add(4)
            .saturating_add(name.len())
            .saturating_add(val.len());
    }
    if u16::try_from(update.path.len()).is_err()
        || u16::try_from(update.content_type.len()).is_err()
        || u16::try_from(update.etag.len()).is_err()
        || u16::try_from(update.headers.len()).is_err()
        || u16::try_from(update.preflight_headers.len()).is_err()
        || u32::try_from(update.body.len()).is_err()
    {
        return Err(total);
    }
    for (name, val) in update.headers.iter().chain(update.preflight_headers.iter()) {
        if u16::try_from(name.len()).is_err() || u16::try_from(val.len()).is_err() {
            return Err(total);
        }
    }
    Ok(total)
}

fn write_discovery_publish_payload(buf: &mut Vec<u8>, update: &DiscoveryUpdate) {
    buf.extend_from_slice(&(update.path.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(update.content_type.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(update.etag.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(update.headers.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(update.preflight_headers.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(update.body.len() as u32).to_le_bytes());
    buf.extend_from_slice(update.path.as_bytes());
    buf.extend_from_slice(update.content_type.as_bytes());
    buf.extend_from_slice(update.etag.as_bytes());
    for (name, val) in &update.headers {
        buf.extend_from_slice(&(name.len() as u16).to_le_bytes());
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(&(val.len() as u16).to_le_bytes());
        buf.extend_from_slice(val.as_bytes());
    }
    for (name, val) in &update.preflight_headers {
        buf.extend_from_slice(&(name.len() as u16).to_le_bytes());
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(&(val.len() as u16).to_le_bytes());
        buf.extend_from_slice(val.as_bytes());
    }
    buf.extend_from_slice(&update.body);
}

/// Encode a [`DiscoveryUpdate`] payload without opcode prefix for `"ds"` SHM overflow regions.
pub fn encode_shm_discovery_publish_payload(update: &DiscoveryUpdate) -> Result<Vec<u8>, usize> {
    let payload_len = discovery_publish_payload_len(update)?;
    let mut payload = Vec::with_capacity(payload_len);
    write_discovery_publish_payload(&mut payload, update);
    Ok(payload)
}

/// Encode an inline `[op=0x02][path_len: u16 LE][ct_len: u16 LE][etag_len: u16 LE][headers_count: u16 LE][preflight_count: u16 LE][body_len: u32 LE][fields...]`
/// discovery publish frame for the SHM channel.
///
/// Returns `Err(total_len)` when any field exceeds its wire length width or the frame exceeds
/// [`crate::broker::CHAN_MAX_PAYLOAD_BYTES`].
pub fn encode_shm_discovery_publish(update: &DiscoveryUpdate) -> Result<Vec<u8>, usize> {
    let payload_len = match discovery_publish_payload_len(update) {
        Ok(len) => len,
        Err(len) => return Err(len.saturating_add(1)),
    };
    let total_len = 1usize.saturating_add(payload_len);
    if total_len > crate::broker::CHAN_MAX_PAYLOAD_BYTES {
        return Err(total_len);
    }
    let mut frame = Vec::with_capacity(total_len);
    frame.push(SHM_DISCOVERY_OP_PUBLISH);
    write_discovery_publish_payload(&mut frame, update);
    Ok(frame)
}

/// Encode `[op=0x03][total_len: u64 LE][name_len: u8][shm_name]` for an out-of-line `"ds"`
/// SHM discovery publish overflow envelope.
pub fn encode_shm_discovery_publish_overflow(
    shm_name: &str,
    total_len: usize,
) -> Result<Vec<u8>, usize> {
    let name_bytes = shm_name.as_bytes();
    let frame_len = 10usize.saturating_add(name_bytes.len());
    if name_bytes.is_empty()
        || name_bytes.len() > u8::MAX as usize
        || frame_len > crate::broker::CHAN_MAX_PAYLOAD_BYTES
    {
        return Err(frame_len);
    }
    let mut frame = Vec::with_capacity(frame_len);
    frame.push(SHM_DISCOVERY_OP_PUBLISH_OVERFLOW);
    frame.extend_from_slice(&(total_len as u64).to_le_bytes());
    frame.push(name_bytes.len() as u8);
    frame.extend_from_slice(name_bytes);
    Ok(frame)
}

fn take_bytes<'a>(raw: &'a [u8], pos: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = pos.checked_add(len)?;
    let slice = raw.get(*pos..end)?;
    *pos = end;
    Some(slice)
}

fn take_u16_le(raw: &[u8], pos: &mut usize) -> Option<u16> {
    let bytes = take_bytes(raw, pos, 2)?;
    Some(u16::from_le_bytes(bytes.try_into().ok()?))
}

fn take_string(raw: &[u8], pos: &mut usize, len: usize) -> Option<String> {
    let bytes = take_bytes(raw, pos, len)?;
    Some(std::str::from_utf8(bytes).ok()?.to_owned())
}

fn take_header_pairs(raw: &[u8], pos: &mut usize, count: usize) -> Option<Vec<(String, String)>> {
    let remaining = raw.len().saturating_sub(*pos);
    let mut pairs = Vec::with_capacity(count.min(remaining / 4));
    for _ in 0..count {
        let name_len = usize::from(take_u16_le(raw, pos)?);
        let name = take_string(raw, pos, name_len)?;
        let val_len = usize::from(take_u16_le(raw, pos)?);
        let val = take_string(raw, pos, val_len)?;
        pairs.push((name, val));
    }
    Some(pairs)
}

/// Decode a discovery publish payload shared between inline `0x02` frames and `"ds"` overflow
/// SHM regions.
pub fn decode_shm_discovery_publish_payload(raw: &[u8]) -> Option<DiscoveryUpdate> {
    if raw.len() < SHM_DISCOVERY_PUBLISH_HEADER_BYTES {
        return None;
    }
    let mut pos = 0usize;
    let path_len = usize::from(take_u16_le(raw, &mut pos)?);
    let ct_len = usize::from(take_u16_le(raw, &mut pos)?);
    let etag_len = usize::from(take_u16_le(raw, &mut pos)?);
    let headers_count = usize::from(take_u16_le(raw, &mut pos)?);
    let preflight_count = usize::from(take_u16_le(raw, &mut pos)?);
    let body_len = u32::from_le_bytes(take_bytes(raw, &mut pos, 4)?.try_into().ok()?) as usize;

    let path = take_string(raw, &mut pos, path_len)?;
    let content_type = take_string(raw, &mut pos, ct_len)?;
    let etag = take_string(raw, &mut pos, etag_len)?;
    let headers = take_header_pairs(raw, &mut pos, headers_count)?;
    let preflight_headers = take_header_pairs(raw, &mut pos, preflight_count)?;
    let body_slice = take_bytes(raw, &mut pos, body_len)?;
    if pos != raw.len() {
        return None;
    }
    Some(DiscoveryUpdate {
        path,
        body: bytes::Bytes::copy_from_slice(body_slice),
        content_type,
        etag,
        headers,
        preflight_headers,
    })
}

/// Decode an opcode-framed SHM discovery channel payload into a [`ShmDiscoveryFrame`].
pub fn decode_shm_discovery_event(raw: &[u8]) -> Option<ShmDiscoveryFrame> {
    let (&op, rest) = raw.split_first()?;
    match op {
        SHM_DISCOVERY_OP_WITHDRAW => {
            let (&path_len, tail) = rest.split_first()?;
            let (path, etag) = tail.split_at_checked(path_len as usize)?;
            Some(ShmDiscoveryFrame::Withdraw {
                path: std::str::from_utf8(path).ok()?.to_owned(),
                etag: std::str::from_utf8(etag).ok()?.to_owned(),
            })
        }
        SHM_DISCOVERY_OP_PUBLISH => {
            decode_shm_discovery_publish_payload(rest).map(ShmDiscoveryFrame::Publish)
        }
        SHM_DISCOVERY_OP_PUBLISH_OVERFLOW => {
            if rest.len() < 9 {
                return None;
            }
            let total_len =
                usize::try_from(u64::from_le_bytes(rest[0..8].try_into().ok()?)).ok()?;
            let name_len = rest[8] as usize;
            if name_len == 0 || rest.len() != 9 + name_len {
                return None;
            }
            let shm_name = std::str::from_utf8(&rest[9..9 + name_len]).ok()?.to_owned();
            Some(ShmDiscoveryFrame::PublishOverflow {
                shm_name,
                total_len,
            })
        }
        _ => None,
    }
}

/// Response data sent from Python workers back to the HTTP server.
#[derive(Debug, Clone)]
pub struct BridgeResponse {
    pub request_id: u64,
    pub status: u16,
    pub headers_raw: bytes::Bytes,
    pub body: bytes::Bytes,
}

impl BridgeResponse {
    /// Iterate zero-copy `(name, value)` byte pairs from [`Self::headers_raw`].
    pub fn iter_headers(&self) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
        iter_raw_headers(&self.headers_raw)
    }
}

/// Most SSE hub detach notices held for embedded workers before the oldest is dropped.
pub const SSE_DETACH_QUEUE_CAP: usize = 65_536;

/// Global batch bridge singleton.
static BRIDGE: OnceLock<BatchBridge> = OnceLock::new();

struct ConsumerEntry {
    claimed: AtomicBool,
    sleeping: AtomicBool,
    notify_fd: AtomicI32,
    notifier: OnceLock<Notifier>,
}

impl ConsumerEntry {
    fn new() -> Self {
        Self {
            claimed: AtomicBool::new(false),
            sleeping: AtomicBool::new(false),
            notify_fd: AtomicI32::new(-1),
            notifier: OnceLock::new(),
        }
    }

    #[inline]
    fn notifier(&self) -> Option<&Notifier> {
        self.notifier.get()
    }
}

/// RAII guard owning one per-consumer request wakeup entry on a [`BatchBridge`].
pub struct ConsumerSlotGuard<'a> {
    bridge: &'a BatchBridge,
    index: usize,
}

impl ConsumerSlotGuard<'_> {
    /// Return the pollable Unix notification FD for this entry, or `-1` when unavailable.
    #[inline]
    pub fn notify_fd(&self) -> i32 {
        self.bridge.entries[self.index]
            .notify_fd
            .load(Ordering::Acquire)
    }

    /// Arm Dekker sleep on the embedded request queue (`true` when empty and safe to park).
    #[inline]
    pub fn prepare_request_sleep(&self) -> bool {
        if self.notify_fd() < 0 {
            return false;
        }
        let entry = &self.bridge.entries[self.index];
        if !entry.sleeping.swap(true, Ordering::SeqCst) {
            self.bridge.sleeping_count.fetch_add(1, Ordering::SeqCst);
        }
        std::sync::atomic::fence(Ordering::SeqCst);
        if !self.bridge.transport.is_empty() {
            if entry.sleeping.swap(false, Ordering::SeqCst) {
                self.bridge.sleeping_count.fetch_sub(1, Ordering::SeqCst);
            }
            return false;
        }
        true
    }

    /// Disarm Dekker sleep on the embedded request queue.
    #[inline]
    pub fn cancel_request_sleep(&self) {
        let entry = &self.bridge.entries[self.index];
        if entry.sleeping.swap(false, Ordering::SeqCst) {
            self.bridge.sleeping_count.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Drain pending request wakeup signals from this entry's notification handle.
    pub fn clear_request_notification(&self) -> Result<(), TransportError> {
        if let Some(notifier) = self.bridge.entries[self.index].notifier() {
            notifier.clear().map_err(|_| TransportError::Disconnected)?;
        }
        Ok(())
    }

    /// Disarm Dekker sleep and drain pending wakeup signals in a single call.
    #[inline]
    pub fn cancel_and_clear_request_sleep(&self) -> Result<(), TransportError> {
        self.cancel_request_sleep();
        self.clear_request_notification()
    }

    #[cfg(all(test, unix))]
    pub(super) fn wait_for_test(&self, timeout_ms: i32) -> bool {
        self.bridge.entries[self.index]
            .notifier()
            .and_then(|notifier| notifier.wait(timeout_ms).ok())
            .unwrap_or(false)
    }
}

impl Drop for ConsumerSlotGuard<'_> {
    fn drop(&mut self) {
        self.bridge.release_consumer_slot(self.index);
    }
}

/// Lock-free first-write sink cell with `RwLock` override fallback for tests and resets.
struct FastSinkCell<T: Clone> {
    fast: OnceLock<T>,
    has_override: AtomicBool,
    override_sink: RwLock<Option<T>>,
}

impl<T: Clone> FastSinkCell<T> {
    fn new() -> Self {
        Self {
            fast: OnceLock::new(),
            has_override: AtomicBool::new(false),
            override_sink: RwLock::new(None),
        }
    }

    fn set(&self, sink: T) {
        let mut guard = self
            .override_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if !self.has_override.load(Ordering::Acquire) && self.fast.set(sink.clone()).is_ok() {
            return;
        }
        *guard = Some(sink);
        self.has_override.store(true, Ordering::Release);
    }

    fn clear(&self) {
        let mut guard = self
            .override_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *guard = None;
        self.has_override.store(true, Ordering::Release);
    }

    #[inline]
    fn is_set(&self) -> bool {
        if !self.has_override.load(Ordering::Acquire) {
            return self.fast.get().is_some();
        }
        self.override_sink
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    #[inline]
    fn with_ref<R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
        if !self.has_override.load(Ordering::Acquire) {
            return self.fast.get().map(f);
        }
        let sink = self
            .override_sink
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()?;
        Some(f(&sink))
    }
}

/// Bidirectional in-process bridge between the HTTP server and Python workers.
pub struct BatchBridge {
    batch_tx: crossbeam_channel::Sender<Arc<BatchSnapshot>>,
    /// Unified abstraction for batch delivery (MPMC).
    pub transport: Transport,
    resp_tx: tokio::sync::mpsc::UnboundedSender<Vec<BridgeResponse>>,
    resp_rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Vec<BridgeResponse>>>,
    response_sink: FastSinkCell<ResponseSink>,
    batch_response_sink: FastSinkCell<BatchResponseSink>,
    stream_sink: FastSinkCell<StreamSink>,
    try_stream_sink: FastSinkCell<TryStreamSink>,
    pubsub_sink: FastSinkCell<PubSubSink>,
    sse_detached: Mutex<VecDeque<String>>,
    discovery: Mutex<DiscoveryState>,
    realtime_grant_sink: FastSinkCell<RealtimeGrantSink>,
    webtransport_sink: FastSinkCell<WebTransportSink>,
    entries: Vec<CacheLine<ConsumerEntry>>,
    sleeping_count: CacheLine<AtomicUsize>,
    wake_cursor: CacheLine<AtomicUsize>,
}

impl BatchBridge {
    /// Initialize the global bridge. Call once at startup.
    pub fn init(max_workers: usize) -> Result<(), &'static str> {
        BRIDGE
            .set(Self::new(max_workers))
            .map_err(|_| "bridge already initialized")
    }

    fn new(max_workers: usize) -> Self {
        let (batch_tx, batch_rx) = crossbeam_channel::unbounded();
        let (resp_tx, resp_rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            batch_tx,
            transport: Transport::new_in_process(batch_rx),
            resp_tx,
            resp_rx: tokio::sync::Mutex::new(resp_rx),
            response_sink: FastSinkCell::new(),
            batch_response_sink: FastSinkCell::new(),
            stream_sink: FastSinkCell::new(),
            try_stream_sink: FastSinkCell::new(),
            pubsub_sink: FastSinkCell::new(),
            sse_detached: Mutex::new(VecDeque::new()),
            discovery: Mutex::new(DiscoveryState::default()),
            realtime_grant_sink: FastSinkCell::new(),
            webtransport_sink: FastSinkCell::new(),
            entries: (0..max_workers.max(1))
                .map(|_| CacheLine::new(ConsumerEntry::new()))
                .collect(),
            sleeping_count: CacheLine::new(AtomicUsize::new(0)),
            wake_cursor: CacheLine::new(AtomicUsize::new(0)),
        }
    }

    /// Get the global bridge. Returns `None` if not initialized.
    pub fn get() -> Option<&'static BatchBridge> {
        BRIDGE.get()
    }

    /// Claim an unclaimed per-consumer request wakeup entry on Unix.
    pub fn claim_consumer_slot(&self) -> Option<ConsumerSlotGuard<'_>> {
        #[cfg(unix)]
        {
            for (index, entry) in self.entries.iter().enumerate() {
                if entry.claimed.load(Ordering::Relaxed)
                    || entry
                        .claimed
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                {
                    continue;
                }
                let notifier = match entry.notifier.get() {
                    Some(notifier) => notifier,
                    None => {
                        let Ok(notifier) = Notifier::new() else {
                            entry.claimed.store(false, Ordering::Release);
                            return None;
                        };
                        let _ = entry.notifier.set(notifier);
                        let Some(notifier) = entry.notifier.get() else {
                            entry.claimed.store(false, Ordering::Release);
                            return None;
                        };
                        entry
                            .notify_fd
                            .store(notifier.as_raw_fd(), Ordering::Release);
                        notifier
                    }
                };
                let _ = notifier.clear();
                return Some(ConsumerSlotGuard {
                    bridge: self,
                    index,
                });
            }
            None
        }
        #[cfg(not(unix))]
        {
            let _ = &self.entries;
            None
        }
    }

    fn release_consumer_slot(&self, index: usize) {
        let entry = &self.entries[index];
        if entry.sleeping.swap(false, Ordering::SeqCst) {
            self.sleeping_count.fetch_sub(1, Ordering::SeqCst);
        }
        entry.claimed.store(false, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        if !self.transport.is_empty() {
            self.notify_consumer_if_sleeping();
        }
    }

    /// Non-blocking poll for the next batch snapshot.
    pub fn try_poll_batch(&self) -> Option<Arc<BatchSnapshot>> {
        self.transport.poll_batch_async()
    }

    #[inline]
    fn notify_consumer_if_sleeping(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.sleeping_count.load(Ordering::SeqCst) == 0 {
            return;
        }
        let len = self.entries.len();
        let start = self.wake_cursor.fetch_add(1, Ordering::Relaxed) % len;
        for offset in 0..len {
            let entry = &self.entries[(start + offset) % len];
            if entry.sleeping.swap(false, Ordering::SeqCst) {
                self.sleeping_count.fetch_sub(1, Ordering::SeqCst);
                if let Some(notifier) = entry.notifier() {
                    let _ = notifier.notify();
                }
                return;
            }
        }
    }

    /// Wake every initialized consumer notifier unconditionally (used on shutdown).
    pub fn notify_all_sleeping(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        for entry in &self.entries {
            if entry.sleeping.swap(false, Ordering::SeqCst) {
                self.sleeping_count.fetch_sub(1, Ordering::SeqCst);
            }
            if let Some(notifier) = entry.notifier() {
                let _ = notifier.notify();
            }
        }
    }

    /// Register a direct response completion callback that bypasses the async response channel.
    pub fn set_response_sink(&self, sink: ResponseSink) {
        self.response_sink.set(sink);
    }

    /// Clear any registered direct response completion callback, restoring channel delivery.
    pub fn clear_response_sink(&self) {
        self.response_sink.clear();
    }

    /// Register a direct batch response completion callback invoked once per `submit_responses` call.
    pub fn set_batch_response_sink(&self, sink: BatchResponseSink) {
        self.batch_response_sink.set(sink);
    }

    /// Clear any registered batch response completion callback, falling back to `ResponseSink` or `resp_tx`.
    pub fn clear_batch_response_sink(&self) {
        self.batch_response_sink.clear();
    }

    /// Replace the registered stream callback.
    pub fn set_stream_sink(&self, sink: StreamSink) {
        self.stream_sink.set(sink);
    }

    /// Replace the registered non-blocking stream callback.
    pub fn set_try_stream_sink(&self, sink: TryStreamSink) {
        self.try_stream_sink.set(sink);
    }

    /// Clear any registered stream callbacks.
    pub fn clear_stream_sink(&self) {
        self.stream_sink.clear();
        self.try_stream_sink.clear();
    }

    /// Attempt to submit a stream frame without blocking.
    ///
    /// Returns `TryStreamDelivery::WouldBlock(frame)` when no non-blocking sink is registered
    /// (while a blocking sink exists) or when the destination queue is full.
    pub fn try_submit_stream_frame(
        &self,
        frame: ResponseStreamFrame,
    ) -> Result<TryStreamDelivery, TransportError> {
        let mut pending = Some(frame);
        if let Some(outcome) = self
            .try_stream_sink
            .with_ref(|sink| sink(pending.take().expect("frame present")))
        {
            return Ok(outcome);
        }
        if self.stream_sink.is_set() {
            return Ok(TryStreamDelivery::WouldBlock(
                pending.take().expect("frame present"),
            ));
        }
        Err(TransportError::Disconnected)
    }

    /// Submit a stream frame without holding the sink lock during delivery.
    pub fn submit_stream_frame(
        &self,
        frame: ResponseStreamFrame,
    ) -> Result<StreamDelivery, TransportError> {
        self.stream_sink
            .with_ref(|sink| sink(frame))
            .ok_or(TransportError::Disconnected)
    }

    /// Whether an embedded stream sink is registered, so stream frames have a delivery path.
    pub fn has_stream_sink(&self) -> bool {
        self.stream_sink.is_set()
    }

    /// Queue an SSE hub detach notice for embedded workers, dropping the oldest past the cap.
    pub fn push_sse_detached(&self, topic: &str) {
        if let Ok(mut queue) = self.sse_detached.lock() {
            if queue.len() >= SSE_DETACH_QUEUE_CAP {
                queue.pop_front();
            }
            queue.push_back(topic.to_owned());
        }
    }

    /// Take every queued SSE hub detach notice in arrival order.
    pub fn drain_sse_detached(&self) -> Vec<String> {
        self.sse_detached
            .lock()
            .map(|mut queue| queue.drain(..).collect())
            .unwrap_or_default()
    }

    /// Register a direct pub/sub publish callback for embedded workers.
    pub fn set_pubsub_sink(&self, sink: PubSubSink) {
        self.pubsub_sink.set(sink);
    }

    /// Clear any registered pub/sub publish callback.
    #[cfg(test)]
    pub fn clear_pubsub_sink(&self) {
        self.pubsub_sink.clear();
    }

    /// Publish a pub/sub event through the registered sink without holding the sink lock.
    pub fn publish_pubsub(
        &self,
        topic: &str,
        payload: &[u8],
        idempotency_key: Option<&str>,
    ) -> Option<u64> {
        let event_id = self
            .pubsub_sink
            .with_ref(|sink| sink(topic, payload, idempotency_key))?;
        (event_id != 0).then_some(event_id)
    }

    /// Register the discovery event callback and deliver pending events in insertion order.
    ///
    /// The swap and the replay run under the discovery lock, so an event published or withdrawn
    /// concurrently either joins the replay or reaches the sink after it, never before an older
    /// pending event. The sink must not call [`Self::publish_discovery`] or
    /// [`Self::withdraw_discovery`].
    pub fn set_discovery_event_sink(&self, sink: DiscoveryEventSink) {
        let mut state = self.lock_discovery();
        state.sink = Some(Arc::clone(&sink));
        for event in std::mem::take(&mut state.pending) {
            sink(event);
        }
    }

    /// Clear any registered discovery callback and drop pending events.
    pub fn clear_discovery_sink(&self) {
        let mut state = self.lock_discovery();
        state.sink = None;
        state.pending.clear();
    }

    fn dispatch_discovery_event(&self, event: DiscoveryEvent) -> bool {
        let mut state = self.lock_discovery();
        if let Some(sink) = state.sink.clone() {
            drop(state);
            return sink(event);
        }
        if let Some(existing) = state
            .pending
            .iter_mut()
            .find(|held| held.path() == event.path())
        {
            *existing = event;
            return true;
        }
        if state.pending.len() >= DISCOVERY_PENDING_MAX_PATHS {
            return false;
        }
        state.pending.push(event);
        true
    }

    /// Hand a discovery document to the registered sink, calling it after releasing the lock.
    ///
    /// Without a sink the update waits for [`Self::set_discovery_event_sink`], replacing any
    /// pending event for the same path. Returns `false` when the sink rejects the document or
    /// the pending list already holds its maximum of distinct paths.
    pub fn publish_discovery(&self, update: DiscoveryUpdate) -> bool {
        self.dispatch_discovery_event(DiscoveryEvent::Publish(update))
    }

    /// Hand a discovery withdraw event to the registered sink, calling it after releasing the lock.
    ///
    /// Without a sink the withdraw waits for [`Self::set_discovery_event_sink`], superseding any
    /// earlier pending event for the same path.
    pub fn withdraw_discovery(&self, path: String, etag: String) -> bool {
        self.dispatch_discovery_event(DiscoveryEvent::Withdraw { path, etag })
    }

    fn lock_discovery(&self) -> MutexGuard<'_, DiscoveryState> {
        self.discovery
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Register the ticket grant insert callback for embedded workers.
    pub fn set_realtime_grant_sink(&self, sink: RealtimeGrantSink) {
        self.realtime_grant_sink.set(sink);
    }

    /// Clear any registered ticket grant insert callback.
    pub fn clear_realtime_grant_sink(&self) {
        self.realtime_grant_sink.clear();
    }

    /// Insert a ticket grant through the registered sink without holding the sink lock.
    ///
    /// # Errors
    ///
    /// Returns the boxed record when no sink is registered, so the caller can store it
    /// elsewhere without copying the session.
    pub fn put_realtime_grant(&self, record: GrantRecord) -> Result<GrantPut, Box<GrantRecord>> {
        let mut slot = Some(record);
        if let Some(put) = self
            .realtime_grant_sink
            .with_ref(|sink| sink(slot.take().expect("grant record")))
        {
            return Ok(put);
        }
        Err(Box::new(slot.expect("grant record")))
    }

    /// Register a direct WebTransport session handler callback for embedded workers.
    pub fn set_webtransport_sink(&self, sink: WebTransportSink) {
        self.webtransport_sink.set(sink);
    }

    /// Clear any registered WebTransport session handler callback.
    pub fn clear_webtransport_sink(&self) {
        self.webtransport_sink.clear();
    }

    /// Return `true` when an embedded WebTransport session sink is currently registered.
    pub fn has_webtransport_sink(&self) -> bool {
        self.webtransport_sink.is_set()
    }

    /// Dispatch an accepted WebTransport session to the registered embedded sink.
    ///
    /// Returns `false` if no sink is registered.
    pub fn submit_webtransport_session(&self, session: WebTransportSessionHandle) -> bool {
        let mut slot = Some(session);
        self.webtransport_sink
            .with_ref(|sink| sink(slot.take().expect("webtransport session")))
            .is_some()
    }

    /// Submit a single zero-copy in-process request without allocating a `Vec`.
    pub fn submit_inprocess_single(&self, request: InProcessRequest) -> Result<(), TransportError> {
        let snapshot = Arc::new(BatchSnapshot::from_inprocess_single(request));
        self.batch_tx
            .send(snapshot)
            .map_err(|_| TransportError::Disconnected)?;
        self.notify_consumer_if_sleeping();
        Ok(())
    }

    /// Submit a zero-copy in-process request batch.
    pub fn submit_inprocess_batch(
        &self,
        requests: Vec<InProcessRequest>,
    ) -> Result<(), TransportError> {
        if requests.is_empty() {
            return Err(TransportError::EmptyBatch);
        }
        let snapshot = Arc::new(BatchSnapshot::from_inprocess(requests));
        self.batch_tx
            .send(snapshot)
            .map_err(|_| TransportError::Disconnected)?;
        self.notify_consumer_if_sleeping();
        Ok(())
    }

    /// Poll for the next batch snapshot.
    pub fn poll_batch(&self, timeout: Duration) -> Option<Arc<BatchSnapshot>> {
        self.transport.poll_batch(timeout)
    }

    #[inline]
    fn try_dispatch_to_sink_single(&self, response: BridgeResponse) -> Result<(), BridgeResponse> {
        let mut slot = Some(response);
        if self
            .response_sink
            .with_ref(|sink| sink(slot.take().expect("bridge response")))
            .is_some()
        {
            return Ok(());
        }
        if self
            .batch_response_sink
            .with_ref(|sink| sink(vec![slot.take().expect("bridge response")]))
            .is_some()
        {
            return Ok(());
        }
        Err(slot.expect("bridge response"))
    }

    #[inline]
    fn try_dispatch_to_sink_batch(
        &self,
        responses: Vec<BridgeResponse>,
    ) -> Result<(), Vec<BridgeResponse>> {
        let mut slot = Some(responses);
        if self
            .batch_response_sink
            .with_ref(|sink| sink(slot.take().expect("bridge responses")))
            .is_some()
        {
            return Ok(());
        }
        if self
            .response_sink
            .with_ref(|sink| {
                for resp in slot.take().expect("bridge responses") {
                    sink(resp);
                }
            })
            .is_some()
        {
            return Ok(());
        }
        Err(slot.expect("bridge responses"))
    }

    /// Submit a single response without allocating a wrapper vector when a [`ResponseSink`] is registered.
    pub fn submit_response(&self, response: BridgeResponse) -> Result<(), TransportError> {
        match self.try_dispatch_to_sink_single(response) {
            Ok(()) => Ok(()),
            Err(resp) => self
                .resp_tx
                .send(vec![resp])
                .map_err(|_| TransportError::Disconnected),
        }
    }

    /// Submit responses from either a synchronous or asynchronous context (lock-free, never blocks).
    pub fn submit_responses(
        &self,
        responses: Vec<BridgeResponse>,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<Vec<BridgeResponse>>> {
        if responses.is_empty() {
            return Ok(());
        }
        match self.try_dispatch_to_sink_batch(responses) {
            Ok(()) => Ok(()),
            Err(resps) => self.resp_tx.send(resps),
        }
    }

    /// Receive responses asynchronously when no direct [`ResponseSink`] is registered.
    pub async fn recv_responses(&self) -> Option<Vec<BridgeResponse>> {
        let mut rx = self.resp_rx.lock().await;
        rx.recv().await
    }

    /// Non-blocking try_recv for responses.
    pub fn try_recv_responses(&self) -> Option<Vec<BridgeResponse>> {
        let mut rx = self.resp_rx.try_lock().ok()?;
        rx.try_recv().ok()
    }
}

#[cfg(test)]
mod tests;
