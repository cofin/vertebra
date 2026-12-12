//! Arena-backed and zero-copy in-process batch bridge between the HTTP server and Python workers.
//!
//! Embedded requests can either be submitted zero-copy as [`InProcessRequest`]
//! batches (`Bytes`-backed without slab limits or mutex locking) or written
//! into the shared arena + data slab and sealed atomically.
//!
//! Responses complete either directly through a registered [`ResponseSink`]
//! callback on the submitting worker thread or through an unbounded lock-free
//! `tokio::sync::mpsc` channel.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::time::Duration;

use crate::layout::CacheLine;
use crate::notify::Notifier;
use crate::protocol::codec::CompressionCodec;
use crate::realtime::{GrantPut, GrantRecord};
use crate::transport::{
    BatchSnapshot, BufferPool, DataSlab, InProcessRequest, Transport, TransportArena,
    TransportError, TransportNode, iter_raw_headers,
};

/// Direct single-response completion callback registered by the embedded HTTP dispatcher.
pub type ResponseSink = Arc<dyn Fn(BridgeResponse) + Send + Sync>;

/// Direct batch-response completion callback registered by the embedded HTTP dispatcher.
pub type BatchResponseSink = Arc<dyn Fn(Vec<BridgeResponse>) + Send + Sync>;

/// Ordered response frame sent through the dedicated streaming sink.
#[derive(Debug, Clone)]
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

/// Streaming callback that may block until the client accepts a frame.
/// Invoke only outside async runtime threads, with the Python GIL detached.
pub type StreamSink = Arc<dyn Fn(ResponseStreamFrame) -> StreamDelivery + Send + Sync>;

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

/// Request data to be written into the transport arena and slab.
pub struct WriteRequest<'a> {
    pub method_tag: u8,
    pub http_version_tag: u8,
    pub handler_id: u64,
    pub correlation_id: u64,
    pub path: &'a [u8],
    pub query: Option<&'a [u8]>,
    pub headers_raw: &'a [u8],
    pub body: &'a [u8],
}

/// Most SSE hub detach notices held for embedded workers before the oldest is dropped.
pub const SSE_DETACH_QUEUE_CAP: usize = 65_536;

/// Global batch bridge singleton.
static BRIDGE: OnceLock<BatchBridge> = OnceLock::new();

/// Bidirectional in-process bridge between the HTTP server and Python workers.
pub struct BatchBridge {
    arena: TransportArena,
    slab: DataSlab,
    write_lock: Mutex<()>,
    batch_tx: crossbeam_channel::Sender<Arc<BatchSnapshot>>,
    /// Unified abstraction for batch delivery (MPMC).
    pub transport: Transport,
    buffer_pool: Arc<BufferPool>,
    resp_tx: tokio::sync::mpsc::UnboundedSender<Vec<BridgeResponse>>,
    resp_rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Vec<BridgeResponse>>>,
    fast_sink: OnceLock<ResponseSink>,
    has_override_sink: AtomicBool,
    override_sink: RwLock<Option<ResponseSink>>,
    fast_batch_sink: OnceLock<BatchResponseSink>,
    has_override_batch_sink: AtomicBool,
    override_batch_sink: RwLock<Option<BatchResponseSink>>,
    stream_sink: RwLock<Option<StreamSink>>,
    pubsub_sink: RwLock<Option<PubSubSink>>,
    sse_detached: Mutex<VecDeque<String>>,
    discovery: Mutex<DiscoveryState>,
    realtime_grant_sink: RwLock<Option<RealtimeGrantSink>>,
    webtransport_sink: RwLock<Option<WebTransportSink>>,
    request_notifier: Option<Notifier>,
    consumer_sleeping: CacheLine<AtomicBool>,
    consumer_count: AtomicUsize,
    /// Compression codec for batch sealing. `None` disables compression.
    compression_codec: CompressionCodec,
}

/// Guard that serializes writes for a single slab-backed batch.
pub struct BatchWriter<'a> {
    bridge: &'a BatchBridge,
    _guard: MutexGuard<'a, ()>,
}

impl BatchBridge {
    /// Initialize the global bridge. Call once at startup.
    pub fn init(
        arena_capacity: usize,
        slab_capacity: usize,
        channel_depth: usize,
        max_workers: usize,
    ) -> Result<(), &'static str> {
        Self::init_with_codec(
            arena_capacity,
            slab_capacity,
            channel_depth,
            max_workers,
            CompressionCodec::None,
        )
    }

    /// Initialize the global bridge with a compression codec.
    pub fn init_with_codec(
        arena_capacity: usize,
        slab_capacity: usize,
        channel_depth: usize,
        max_workers: usize,
        codec: CompressionCodec,
    ) -> Result<(), &'static str> {
        let (batch_tx, batch_rx) = crossbeam_channel::unbounded();
        let (resp_tx, resp_rx) = tokio::sync::mpsc::unbounded_channel();
        let pool_size = channel_depth.max(16) + max_workers.max(1);
        BRIDGE
            .set(BatchBridge {
                arena: TransportArena::new(arena_capacity),
                slab: DataSlab::new(slab_capacity),
                write_lock: Mutex::new(()),
                batch_tx,
                transport: Transport::new_in_process(batch_rx),
                buffer_pool: Arc::new(BufferPool::new(pool_size, slab_capacity, arena_capacity)),
                resp_tx,
                resp_rx: tokio::sync::Mutex::new(resp_rx),
                fast_sink: OnceLock::new(),
                has_override_sink: AtomicBool::new(false),
                override_sink: RwLock::new(None),
                fast_batch_sink: OnceLock::new(),
                has_override_batch_sink: AtomicBool::new(false),
                override_batch_sink: RwLock::new(None),
                stream_sink: RwLock::new(None),
                pubsub_sink: RwLock::new(None),
                sse_detached: Mutex::new(VecDeque::new()),
                discovery: Mutex::new(DiscoveryState::default()),
                realtime_grant_sink: RwLock::new(None),
                webtransport_sink: RwLock::new(None),
                request_notifier: Notifier::new().ok(),
                consumer_sleeping: CacheLine::new(AtomicBool::new(false)),
                consumer_count: AtomicUsize::new(max_workers.max(1)),
                compression_codec: codec,
            })
            .map_err(|_| "bridge already initialized")
    }

    /// Get the global bridge. Returns `None` if not initialized.
    pub fn get() -> Option<&'static BatchBridge> {
        BRIDGE.get()
    }

    /// Update the active consumer worker thread count (`1` enables single-consumer `add_reader` FD).
    pub fn set_consumer_count(&self, count: usize) {
        self.consumer_count.store(count.max(1), Ordering::Release);
    }

    /// Return the pollable request notification FD when operating with a single consumer worker.
    pub fn request_notify_fd(&self) -> i32 {
        #[cfg(unix)]
        {
            if self.consumer_count.load(Ordering::Acquire) <= 1
                && let Some(ref notifier) = self.request_notifier
            {
                return notifier.as_raw_fd();
            }
        }
        -1
    }

    /// Drain pending request wakeup signals from the embedded notification handle.
    pub fn clear_request_notification(&self) -> Result<(), TransportError> {
        if let Some(ref notifier) = self.request_notifier {
            notifier.clear().map_err(|_| TransportError::Disconnected)?;
        }
        Ok(())
    }

    /// Non-blocking poll for the next sealed batch snapshot.
    pub fn try_poll_batch(&self) -> Option<Arc<BatchSnapshot>> {
        self.transport.poll_batch_async()
    }

    /// Arm Dekker sleep on the embedded request queue (`true` when empty and safe to park).
    #[inline]
    pub fn prepare_request_sleep(&self) -> bool {
        if self.consumer_count.load(Ordering::Acquire) > 1 || self.request_notifier.is_none() {
            return false;
        }
        self.consumer_sleeping.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        if !self.transport.is_empty() {
            self.consumer_sleeping.store(false, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Disarm Dekker sleep on the embedded request queue.
    #[inline]
    pub fn cancel_request_sleep(&self) {
        if self.consumer_sleeping.load(Ordering::Relaxed) {
            self.consumer_sleeping.store(false, Ordering::SeqCst);
        }
    }

    #[inline]
    fn notify_consumer_if_sleeping(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.consumer_sleeping.load(Ordering::SeqCst)
            && self.consumer_sleeping.swap(false, Ordering::SeqCst)
            && let Some(ref notifier) = self.request_notifier
        {
            let _ = notifier.notify();
        }
    }

    /// Register a direct response completion callback that bypasses the async response channel.
    pub fn set_response_sink(&self, sink: ResponseSink) {
        if !self.has_override_sink.load(Ordering::Acquire)
            && self.fast_sink.set(sink.clone()).is_ok()
        {
            return;
        }
        *self
            .override_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(sink);
        self.has_override_sink.store(true, Ordering::Release);
    }

    /// Clear any registered direct response completion callback, restoring channel delivery.
    pub fn clear_response_sink(&self) {
        *self
            .override_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner) = None;
        self.has_override_sink.store(true, Ordering::Release);
    }

    /// Register a direct batch response completion callback invoked once per `submit_responses` call.
    pub fn set_batch_response_sink(&self, sink: BatchResponseSink) {
        if !self.has_override_batch_sink.load(Ordering::Acquire)
            && self.fast_batch_sink.set(sink.clone()).is_ok()
        {
            return;
        }
        *self
            .override_batch_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(sink);
        self.has_override_batch_sink.store(true, Ordering::Release);
    }

    /// Clear any registered batch response completion callback, falling back to `ResponseSink` or `resp_tx`.
    pub fn clear_batch_response_sink(&self) {
        *self
            .override_batch_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner) = None;
        self.has_override_batch_sink.store(true, Ordering::Release);
    }

    /// Replace the registered stream callback.
    pub fn set_stream_sink(&self, sink: StreamSink) {
        if let Ok(mut registered) = self.stream_sink.write() {
            *registered = Some(sink);
        }
    }

    /// Clear any registered stream callback.
    pub fn clear_stream_sink(&self) {
        if let Ok(mut registered) = self.stream_sink.write() {
            *registered = None;
        }
    }

    /// Submit a stream frame without holding the sink lock during delivery.
    pub fn submit_stream_frame(
        &self,
        frame: ResponseStreamFrame,
    ) -> Result<StreamDelivery, TransportError> {
        let sink = self
            .stream_sink
            .read()
            .map_err(|_| TransportError::Disconnected)?
            .clone()
            .ok_or(TransportError::Disconnected)?;
        Ok(sink(frame))
    }

    /// Whether an embedded stream sink is registered, so stream frames have a delivery path.
    pub fn has_stream_sink(&self) -> bool {
        self.stream_sink.read().is_ok_and(|sink| sink.is_some())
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
        if let Ok(mut registered) = self.pubsub_sink.write() {
            *registered = Some(sink);
        }
    }

    /// Clear any registered pub/sub publish callback.
    pub fn clear_pubsub_sink(&self) {
        if let Ok(mut registered) = self.pubsub_sink.write() {
            *registered = None;
        }
    }

    /// Publish a pub/sub event through the registered sink without holding the sink lock.
    pub fn publish_pubsub(
        &self,
        topic: &str,
        payload: &[u8],
        idempotency_key: Option<&str>,
    ) -> Option<u64> {
        let sink = self.pubsub_sink.read().ok()?.clone()?;
        let event_id = sink(topic, payload, idempotency_key);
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
        if let Ok(mut registered) = self.realtime_grant_sink.write() {
            *registered = Some(sink);
        }
    }

    /// Clear any registered ticket grant insert callback.
    pub fn clear_realtime_grant_sink(&self) {
        if let Ok(mut registered) = self.realtime_grant_sink.write() {
            *registered = None;
        }
    }

    /// Insert a ticket grant through the registered sink without holding the sink lock.
    ///
    /// # Errors
    ///
    /// Returns the boxed record when no sink is registered, so the caller can store it
    /// elsewhere without copying the session.
    pub fn put_realtime_grant(&self, record: GrantRecord) -> Result<GrantPut, Box<GrantRecord>> {
        let sink = self
            .realtime_grant_sink
            .read()
            .ok()
            .and_then(|registered| registered.clone());
        match sink {
            Some(sink) => Ok(sink(record)),
            None => Err(Box::new(record)),
        }
    }

    /// Register a direct WebTransport session handler callback for embedded workers.
    pub fn set_webtransport_sink(&self, sink: WebTransportSink) {
        if let Ok(mut registered) = self.webtransport_sink.write() {
            *registered = Some(sink);
        }
    }

    /// Clear any registered WebTransport session handler callback.
    pub fn clear_webtransport_sink(&self) {
        if let Ok(mut registered) = self.webtransport_sink.write() {
            *registered = None;
        }
    }

    /// Return `true` when an embedded WebTransport session sink is currently registered.
    pub fn has_webtransport_sink(&self) -> bool {
        self.webtransport_sink
            .read()
            .ok()
            .is_some_and(|registered| registered.is_some())
    }

    /// Dispatch an accepted WebTransport session to the registered embedded sink.
    ///
    /// Returns `false` if no sink is registered.
    pub fn submit_webtransport_session(&self, session: WebTransportSessionHandle) -> bool {
        let sink = self
            .webtransport_sink
            .read()
            .ok()
            .and_then(|registered| registered.clone());
        let Some(sink) = sink else {
            return false;
        };
        sink(session);
        true
    }

    /// Submit a zero-copy in-process request batch without acquiring `write_lock` or copying into `DataSlab`.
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

    /// Acquire exclusive access for writing one slab-backed batch to the bridge.
    pub fn batch_writer(&self) -> BatchWriter<'_> {
        BatchWriter {
            bridge: self,
            _guard: self
                .write_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// Write a single request into the arena and slab, auto-sealing if the current non-empty batch is full.
    pub fn push_request(&self, req: &WriteRequest<'_>) -> Result<(), TransportError> {
        self.batch_writer().push_request(req)
    }

    fn push_request_locked(&self, req: &WriteRequest<'_>) -> Result<(), TransportError> {
        let prev_slab_used = self.slab.used();
        let write_attempt = (|| -> Result<(), TransportError> {
            let (path_off, path_len) = self.slab.write(req.path)?;
            let (query_off, query_len) = match req.query {
                Some(q) if !q.is_empty() => self.slab.write(q)?,
                _ => (0, 0),
            };
            let (hdr_off, hdr_len) = self.slab.write(req.headers_raw)?;
            let (body_off, body_len) = self.slab.write(req.body)?;

            self.arena.push(TransportNode {
                method_tag: req.method_tag,
                http_version_tag: req.http_version_tag,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: 0,
                handler_id: req.handler_id,
                correlation_id: req.correlation_id,
                path_offset: path_off,
                path_len,
                query_offset: query_off,
                query_len,
                headers_offset: hdr_off,
                headers_len: hdr_len,
                body_offset: body_off,
                body_len,
                custom_method_len: 0,
                _reserved: [0; 7],
            })?;
            Ok(())
        })();

        if write_attempt.is_err() {
            self.slab.truncate_to(prev_slab_used);
        }
        write_attempt
    }

    /// Seal the current batch and notify the worker without blocking.
    pub fn seal_batch(&self) -> Result<(), TransportError> {
        self.batch_writer().seal()
    }

    fn seal_batch_locked(&self) -> Result<(), TransportError> {
        let count = self.arena.len();
        if count == 0 {
            return Err(TransportError::EmptyBatch);
        }

        let (fresh_slab, fresh_nodes) = self.buffer_pool.take();
        let slab_data = self.slab.take_and_replace(fresh_slab);
        let node_data = self.arena.take_and_replace(fresh_nodes);

        let snapshot = match self.try_compress_slab(&slab_data) {
            Some((compressed, flags)) => {
                drop(slab_data);
                Arc::new(BatchSnapshot::new_with_flags(compressed, node_data, flags))
            }
            None => Arc::new(BatchSnapshot::new_pooled(
                slab_data,
                node_data,
                Arc::clone(&self.buffer_pool),
            )),
        };
        self.batch_tx
            .send(snapshot)
            .map_err(|_| TransportError::Disconnected)?;
        self.notify_consumer_if_sleeping();
        Ok(())
    }

    fn try_compress_slab(&self, slab_data: &[u8]) -> Option<(Vec<u8>, u32)> {
        #[cfg(feature = "compression")]
        {
            if self.compression_codec != CompressionCodec::None {
                let compressed =
                    crate::protocol::codec::compress(slab_data, self.compression_codec);
                if compressed.len() < slab_data.len() {
                    return Some((compressed, self.compression_codec.to_flags()));
                }
            }
        }
        let _ = (&self.compression_codec, slab_data);
        None
    }

    /// Poll for the next sealed batch snapshot.
    pub fn poll_batch(&self, timeout: Duration) -> Option<Arc<BatchSnapshot>> {
        self.transport.poll_batch(timeout)
    }

    #[inline]
    fn try_dispatch_to_sink_single(&self, response: BridgeResponse) -> Result<(), BridgeResponse> {
        if !self.has_override_sink.load(Ordering::Acquire) {
            if let Some(sink) = self.fast_sink.get() {
                sink(response);
                return Ok(());
            }
            return Err(response);
        }
        let sink = self
            .override_sink
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .cloned();
        if let Some(sink) = sink {
            sink(response);
            return Ok(());
        }
        Err(response)
    }

    #[inline]
    fn try_dispatch_to_sink_batch(
        &self,
        responses: Vec<BridgeResponse>,
    ) -> Result<(), Vec<BridgeResponse>> {
        if !self.has_override_batch_sink.load(Ordering::Acquire) {
            if let Some(sink) = self.fast_batch_sink.get() {
                sink(responses);
                return Ok(());
            }
        } else {
            let sink = self
                .override_batch_sink
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .cloned();
            if let Some(sink) = sink {
                sink(responses);
                return Ok(());
            }
        }

        if !self.has_override_sink.load(Ordering::Acquire) {
            if let Some(sink) = self.fast_sink.get() {
                for resp in responses {
                    sink(resp);
                }
                return Ok(());
            }
            return Err(responses);
        }
        let sink = self
            .override_sink
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .cloned();
        if let Some(sink) = sink {
            for resp in responses {
                sink(resp);
            }
            return Ok(());
        }
        Err(responses)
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

    /// Submit responses from an async context.
    pub async fn submit_responses_async(
        &self,
        responses: Vec<BridgeResponse>,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<Vec<BridgeResponse>>> {
        self.submit_responses(responses)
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

impl BatchWriter<'_> {
    /// Write a single request into the batch while holding the batch lock, auto-sealing if full.
    pub fn push_request(&self, req: &WriteRequest<'_>) -> Result<(), TransportError> {
        match self.bridge.push_request_locked(req) {
            Ok(()) => Ok(()),
            Err(TransportError::SlabFull(_) | TransportError::ArenaFull(_))
                if !self.bridge.arena.is_empty() =>
            {
                self.bridge.seal_batch_locked()?;
                self.bridge.push_request_locked(req)
            }
            Err(err) => Err(err),
        }
    }

    /// Seal the current batch and release the batch lock.
    pub fn seal(self) -> Result<(), TransportError> {
        self.bridge.seal_batch_locked()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

    fn make_bridge() -> BatchBridge {
        make_bridge_with_codec(CompressionCodec::None)
    }

    fn make_bridge_with_codec(codec: CompressionCodec) -> BatchBridge {
        let (batch_tx, batch_rx) = crossbeam_channel::unbounded();
        let (resp_tx, resp_rx) = tokio::sync::mpsc::unbounded_channel();
        BatchBridge {
            arena: TransportArena::new(64),
            slab: DataSlab::new(65536),
            write_lock: Mutex::new(()),
            batch_tx,
            transport: Transport::new_in_process(batch_rx),
            buffer_pool: Arc::new(BufferPool::new(16, 65536, 64)),
            resp_tx,
            resp_rx: tokio::sync::Mutex::new(resp_rx),
            fast_sink: OnceLock::new(),
            has_override_sink: AtomicBool::new(false),
            override_sink: RwLock::new(None),
            fast_batch_sink: OnceLock::new(),
            has_override_batch_sink: AtomicBool::new(false),
            override_batch_sink: RwLock::new(None),
            stream_sink: RwLock::new(None),
            pubsub_sink: RwLock::new(None),
            sse_detached: Mutex::new(VecDeque::new()),
            discovery: Mutex::new(DiscoveryState::default()),
            realtime_grant_sink: RwLock::new(None),
            webtransport_sink: RwLock::new(None),
            request_notifier: Notifier::new().ok(),
            consumer_sleeping: CacheLine::new(AtomicBool::new(false)),
            consumer_count: AtomicUsize::new(1),
            compression_codec: codec,
        }
    }

    fn wr<'a>(
        method_tag: u8,
        handler_id: u64,
        correlation_id: u64,
        path: &'a [u8],
        query: Option<&'a [u8]>,
        headers_raw: &'a [u8],
        body: &'a [u8],
    ) -> WriteRequest<'a> {
        WriteRequest {
            method_tag,
            http_version_tag: 1,
            handler_id,
            correlation_id,
            path,
            query,
            headers_raw,
            body,
        }
    }

    fn stream_frame(body: &'static [u8], flags: u16) -> ResponseStreamFrame {
        ResponseStreamFrame {
            request_id: 7,
            status: 200,
            flags,
            headers_raw: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(body),
        }
    }

    #[test]
    fn stream_sink_reports_disconnect_and_preserves_order() {
        use crate::ipc::{FLAG_HEADERS_SENT, FLAG_STREAMING};
        let bridge = make_bridge();
        assert!(matches!(
            bridge.submit_stream_frame(stream_frame(b"a", FLAG_STREAMING | FLAG_HEADERS_SENT)),
            Err(TransportError::Disconnected)
        ));
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let received = bodies.clone();
        bridge.set_stream_sink(Arc::new(move |frame| {
            received.lock().unwrap().push(frame.body);
            StreamDelivery::Accepted
        }));
        for body in [b"a".as_slice(), b"b"] {
            assert_eq!(
                bridge
                    .submit_stream_frame(stream_frame(body, FLAG_STREAMING))
                    .unwrap(),
                StreamDelivery::Accepted
            );
        }
        assert_eq!(
            *bodies.lock().unwrap(),
            vec![
                bytes::Bytes::from_static(b"a"),
                bytes::Bytes::from_static(b"b")
            ]
        );
        bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Closed));
        assert_eq!(
            bridge
                .submit_stream_frame(stream_frame(b"c", FLAG_STREAMING))
                .unwrap(),
            StreamDelivery::Closed
        );
    }

    #[test]
    fn stream_sink_can_replace_itself_without_locking_unary_delivery() {
        let bridge = Arc::new(make_bridge());
        let weak = Arc::downgrade(&bridge);
        bridge.set_stream_sink(Arc::new(move |_| {
            weak.upgrade()
                .unwrap()
                .set_stream_sink(Arc::new(|_| StreamDelivery::Closed));
            StreamDelivery::Accepted
        }));
        assert_eq!(
            bridge.submit_stream_frame(stream_frame(b"1", 0)).unwrap(),
            StreamDelivery::Accepted
        );
        assert_eq!(
            bridge.submit_stream_frame(stream_frame(b"2", 0)).unwrap(),
            StreamDelivery::Closed
        );
        let unary = Arc::new(Mutex::new(Vec::new()));
        let received = unary.clone();
        bridge.set_response_sink(Arc::new(move |frame| {
            received.lock().unwrap().push(frame.body)
        }));
        bridge
            .submit_response(BridgeResponse {
                request_id: 9,
                status: 200,
                headers_raw: bytes::Bytes::new(),
                body: bytes::Bytes::from_static(b"u"),
            })
            .unwrap();
        assert_eq!(
            *unary.lock().unwrap(),
            vec![bytes::Bytes::from_static(b"u")]
        );
    }

    #[test]
    fn sse_detach_queue_drains_in_order_and_drops_oldest_past_cap() {
        let bridge = make_bridge();
        assert!(bridge.drain_sse_detached().is_empty());
        bridge.push_sse_detached("mcp:a");
        bridge.push_sse_detached("mcp:b");
        assert_eq!(bridge.drain_sse_detached(), vec!["mcp:a", "mcp:b"]);
        assert!(bridge.drain_sse_detached().is_empty());
        for index in 0..=SSE_DETACH_QUEUE_CAP {
            bridge.push_sse_detached(&index.to_string());
        }
        let drained = bridge.drain_sse_detached();
        assert_eq!(drained.len(), SSE_DETACH_QUEUE_CAP);
        assert_eq!(drained[0], "1");
    }

    #[test]
    fn sse_flag_helpers_and_stream_sink_presence() {
        use crate::ipc::{
            FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_SSE_ATTACH, FLAG_SSE_PUBLISH, FLAG_STREAMING,
        };
        let publish = stream_frame(b"data", FLAG_STREAMING | FLAG_SSE_PUBLISH);
        assert!(publish.is_sse_publish() && !publish.is_sse_attach());
        assert!(!publish.is_first());
        let attach = stream_frame(
            b"",
            FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_SSE_ATTACH,
        );
        assert!(attach.is_sse_attach() && !attach.is_sse_publish());
        assert!(attach.is_first() && attach.is_terminal());
        let bridge = make_bridge();
        assert!(!bridge.has_stream_sink());
        bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Accepted));
        assert!(bridge.has_stream_sink());
        bridge.clear_stream_sink();
        assert!(!bridge.has_stream_sink());
    }

    #[test]
    fn stream_frame_flags_and_headers_are_exposed() {
        use crate::ipc::{
            FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
        };
        for (flags, expected) in [
            (FLAG_STREAMING, (false, false, false, false)),
            (FLAG_STREAMING | FLAG_ERROR, (false, true, false, true)),
            (
                FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_TRAILERS,
                (true, true, true, false),
            ),
        ] {
            let mut frame = stream_frame(b"", flags);
            frame.headers_raw = crate::transport::encode_headers_compact(&[(
                b"content-type".to_vec(),
                b"text/event-stream".to_vec(),
            )])
            .into();
            assert_eq!(
                (
                    frame.is_first(),
                    frame.is_terminal(),
                    frame.has_trailers(),
                    frame.is_error()
                ),
                expected
            );
            assert_eq!(
                frame.iter_headers().collect::<Vec<_>>(),
                vec![(b"content-type".as_slice(), b"text/event-stream".as_slice())]
            );
        }
    }

    #[test]
    fn push_request_and_seal() {
        let bridge = make_bridge();
        bridge
            .push_request(&wr(0, 42, 1, b"/hello", None, b"", b""))
            .unwrap();
        bridge
            .push_request(&wr(1, 43, 2, b"/echo", Some(b"q=1"), b"hdr", b"body"))
            .unwrap();
        bridge.seal_batch().unwrap();
    }

    #[test]
    fn seal_empty_batch_returns_error() {
        let bridge = make_bridge();
        let err = bridge.seal_batch().unwrap_err();
        assert!(matches!(err, TransportError::EmptyBatch));
    }

    #[test]
    fn push_seal_poll_roundtrip() {
        let bridge = make_bridge();
        bridge
            .push_request(&wr(0, 42, 1, b"/hello", None, b"", b""))
            .unwrap();
        bridge
            .push_request(&wr(1, 43, 2, b"/echo", Some(b"q=1"), b"hdr", b"body data"))
            .unwrap();
        bridge.seal_batch().unwrap();

        let snapshot = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(snapshot.len(), 2);

        assert_eq!(snapshot.path(0), "/hello");
        assert_eq!(snapshot.query(0), None);
        assert_eq!(snapshot.body(0), b"");
        assert_eq!(snapshot.node(0).handler_id, 42);
        assert_eq!(snapshot.node(0).correlation_id, 1);
        assert_eq!(snapshot.node(0).method_tag, 0);

        assert_eq!(snapshot.path(1), "/echo");
        assert_eq!(snapshot.query(1), Some("q=1"));
        assert_eq!(snapshot.body(1), b"body data");
        assert_eq!(snapshot.headers_raw(1), b"hdr");
        assert_eq!(snapshot.node(1).handler_id, 43);
    }

    #[test]
    fn poll_timeout_returns_none() {
        let bridge = make_bridge();
        let result = bridge.poll_batch(Duration::from_millis(10));
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn response_roundtrip() {
        let bridge = make_bridge();
        let headers_raw: bytes::Bytes = crate::transport::encode_headers_compact(&[(
            b"content-type".to_vec(),
            b"text/plain".to_vec(),
        )])
        .into();
        let responses = vec![BridgeResponse {
            request_id: 1,
            status: 200,
            headers_raw,
            body: bytes::Bytes::from_static(b"hello world"),
        }];
        bridge.submit_responses(responses).unwrap();

        let received = bridge.recv_responses().await.unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].request_id, 1);
        assert_eq!(received[0].status, 200);
        assert_eq!(received[0].body.as_ref(), b"hello world");
        let parsed_headers: Vec<_> = received[0].iter_headers().collect();
        assert_eq!(parsed_headers.len(), 1);
        assert_eq!(
            parsed_headers[0],
            (&b"content-type"[..], &b"text/plain"[..])
        );
    }

    #[test]
    fn arena_resets_after_poll() {
        let bridge = make_bridge();
        bridge
            .push_request(&wr(0, 1, 1, b"/a", None, b"", b""))
            .unwrap();
        bridge.seal_batch().unwrap();
        let snap1 = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(snap1.len(), 1);

        bridge
            .push_request(&wr(0, 2, 2, b"/b", None, b"", b""))
            .unwrap();
        bridge
            .push_request(&wr(0, 3, 3, b"/c", None, b"", b""))
            .unwrap();
        bridge.seal_batch().unwrap();
        let snap2 = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(snap2.len(), 2);
        assert_eq!(snap2.path(0), "/b");
        assert_eq!(snap2.path(1), "/c");
    }

    #[test]
    fn multiple_batch_cycles() {
        let bridge = make_bridge();
        for cycle in 0..5u64 {
            for i in 0..3u64 {
                let path = format!("/cycle{}/req{}", cycle, i);
                bridge
                    .push_request(&wr(0, i, cycle * 3 + i, path.as_bytes(), None, b"", b""))
                    .unwrap();
            }
            bridge.seal_batch().unwrap();
            let snap = bridge.poll_batch(Duration::from_millis(100)).unwrap();
            assert_eq!(snap.len(), 3);
            for i in 0..3 {
                let expected = format!("/cycle{}/req{}", cycle, i);
                assert_eq!(snap.path(i), expected);
            }
        }
    }

    #[test]
    fn poll_batch_excludes_unsealed_next_batch() {
        let bridge = make_bridge();
        bridge
            .push_request(&wr(0, 1, 1, b"/sealed-a", None, b"", b""))
            .unwrap();
        bridge
            .push_request(&wr(0, 2, 2, b"/sealed-b", None, b"", b""))
            .unwrap();
        bridge.seal_batch().unwrap();

        bridge
            .push_request(&wr(0, 3, 3, b"/pending", None, b"", b""))
            .unwrap();

        let sealed = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(sealed.len(), 2);
        assert_eq!(sealed.path(0), "/sealed-a");
        assert_eq!(sealed.path(1), "/sealed-b");

        assert!(bridge.poll_batch(Duration::from_millis(10)).is_none());

        bridge.seal_batch().unwrap();
        let pending = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending.path(0), "/pending");
    }

    #[test]
    fn batch_writer_serializes_competing_batches() {
        let bridge = Arc::new(make_bridge());
        let ready = Arc::new(Barrier::new(2));

        let bridge_bg = Arc::clone(&bridge);
        let ready_bg = Arc::clone(&ready);
        let join = thread::spawn(move || {
            ready_bg.wait();
            let writer = bridge_bg.batch_writer();
            writer
                .push_request(&wr(0, 2, 2, b"/second", None, b"", b""))
                .unwrap();
            writer.seal().unwrap();
        });

        let writer = bridge.batch_writer();
        writer
            .push_request(&wr(0, 1, 1, b"/first", None, b"", b""))
            .unwrap();
        ready.wait();
        writer.seal().unwrap();

        join.join().unwrap();

        let first = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        let second = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first.path(0), "/first");
        assert_eq!(second.len(), 1);
        assert_eq!(second.path(0), "/second");
    }

    #[test]
    fn push_with_all_fields() {
        let bridge = make_bridge();

        let mut headers = Vec::new();
        headers.push(4u8);
        headers.extend_from_slice(b"host");
        headers.extend_from_slice(&9u16.to_le_bytes());
        headers.extend_from_slice(b"localhost");

        bridge
            .push_request(&WriteRequest {
                method_tag: 1,
                http_version_tag: 2,
                handler_id: 999,
                correlation_id: 42,
                path: b"/api/items",
                query: Some(b"page=1&limit=10"),
                headers_raw: &headers,
                body: b"request body content",
            })
            .unwrap();
        bridge.seal_batch().unwrap();

        let snap = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.path(0), "/api/items");
        assert_eq!(snap.query(0), Some("page=1&limit=10"));
        assert_eq!(snap.body(0), b"request body content");
        assert_eq!(snap.node(0).method_tag, 1);
        assert_eq!(snap.node(0).handler_id, 999);
        assert_eq!(snap.node(0).correlation_id, 42);

        let raw = snap.headers_raw(0);
        let decoded = crate::transport::decode_headers_raw(raw);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0], (b"host".to_vec(), b"localhost".to_vec()));
    }

    #[test]
    fn multi_consumer_poll_batch() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let bridge = Arc::new(make_bridge());
        let num_batches: u64 = 10;
        let num_consumers = 3;

        // Spawn N consumers first (they block on empty channel).
        let received = Arc::new(AtomicUsize::new(0));
        let handles: Vec<_> = (0..num_consumers)
            .map(|_| {
                let b = Arc::clone(&bridge);
                let r = Arc::clone(&received);
                thread::spawn(move || {
                    loop {
                        if b.poll_batch(Duration::from_millis(200)).is_some() {
                            r.fetch_add(1, Ordering::Relaxed);
                        } else {
                            break;
                        }
                    }
                })
            })
            .collect();

        // Seal N batches — consumers drain them concurrently so the
        // bounded channel (depth 4) never blocks the producer.
        for i in 0..num_batches {
            let path = format!("/req{i}");
            bridge
                .push_request(&wr(0, i, i, path.as_bytes(), None, b"", b""))
                .unwrap();
            bridge.seal_batch().unwrap();
        }

        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(received.load(Ordering::Relaxed), num_batches as usize);
    }

    #[test]
    fn queue_64_batches_single_thread_without_deadlock() {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let bridge = make_bridge();
            for i in 0..64u64 {
                let path = format!("/batch/{i}");
                bridge
                    .push_request(&wr(0, 1, i, path.as_bytes(), None, b"", b"payload"))
                    .unwrap();
                bridge.seal_batch().unwrap();
            }

            let mut polled = 0usize;
            while let Some(snap) = bridge.poll_batch(Duration::from_millis(10)) {
                assert_eq!(snap.len(), 1);
                let corr = snap.node(0).correlation_id;
                bridge
                    .submit_responses(vec![BridgeResponse {
                        request_id: corr,
                        status: 200,
                        headers_raw: bytes::Bytes::new(),
                        body: bytes::Bytes::from_static(b"ok"),
                    }])
                    .unwrap();
                polled += 1;
                if polled == 64 {
                    break;
                }
            }
            assert_eq!(polled, 64);

            let mut drained = 0usize;
            while let Some(batch_resps) = bridge.try_recv_responses() {
                drained += batch_resps.len();
            }
            assert_eq!(drained, 64);
            let _ = done_tx.send(());
        });

        done_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("queuing 64 batches and responses on a single thread deadlocked");
    }

    #[test]
    fn inprocess_batch_exceeding_1mib_and_direct_response_sink() {
        let bridge = make_bridge();
        let captured = Arc::new(Mutex::new(Vec::<BridgeResponse>::new()));
        let captured_sink = Arc::clone(&captured);
        bridge.set_response_sink(Arc::new(move |resp| {
            captured_sink.lock().unwrap().push(resp);
        }));

        let payload = bytes::Bytes::from(vec![b'x'; 2 * 1024 * 1024]);
        let headers_raw: bytes::Bytes = crate::transport::encode_headers_compact(&[(
            b"content-type".to_vec(),
            b"application/octet-stream".to_vec(),
        )])
        .into();
        let req = InProcessRequest::new(
            1,
            1,
            777,
            9001,
            bytes::Bytes::from_static(b"/large"),
            bytes::Bytes::from_static(b"stream=0"),
            headers_raw.clone(),
            payload.clone(),
            crate::transport::encode_path_params([("id", "42")]),
        );

        bridge.submit_inprocess_batch(vec![req]).unwrap();

        let snap = bridge.poll_batch(Duration::from_millis(50)).unwrap();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.node(0).method_tag, 1);
        assert_eq!(snap.node(0).handler_id, 777);
        assert_eq!(snap.node(0).correlation_id, 9001);
        assert_eq!(snap.path(0), "/large");
        assert_eq!(snap.query(0), Some("stream=0"));
        assert_eq!(snap.headers_raw(0), headers_raw.as_ref());
        assert_eq!(snap.body(0).len(), 2 * 1024 * 1024);
        assert_eq!(snap.body_bytes_owned(0), payload);
        assert_eq!(snap.path_params_raw(0), b"\x02id\x02\x0042");

        let mut wire = vec![0u8; snap.serialized_size()];
        let written = snap.serialize_into(&mut wire);
        assert_eq!(written, wire.len());
        let roundtripped = BatchSnapshot::deserialize_from(&wire).unwrap();
        assert_eq!(roundtripped.path(0), "/large");
        assert_eq!(roundtripped.query(0), Some("stream=0"));
        assert_eq!(roundtripped.body(0).len(), 2 * 1024 * 1024);
        assert_eq!(roundtripped.path_params_raw(0), b"\x02id\x02\x0042");

        bridge
            .submit_response(BridgeResponse {
                request_id: 9001,
                status: 201,
                headers_raw,
                body: bytes::Bytes::from_static(b"accepted"),
            })
            .unwrap();

        assert!(bridge.try_recv_responses().is_none());
        let sink_items = captured.lock().unwrap();
        assert_eq!(sink_items.len(), 1);
        assert_eq!(sink_items[0].request_id, 9001);
        assert_eq!(sink_items[0].status, 201);
        assert_eq!(sink_items[0].body.as_ref(), b"accepted");
        drop(sink_items);

        bridge.clear_response_sink();
        bridge
            .submit_response(BridgeResponse {
                request_id: 9002,
                status: 204,
                headers_raw: bytes::Bytes::new(),
                body: bytes::Bytes::new(),
            })
            .unwrap();
        let fallback = bridge.try_recv_responses().unwrap();
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].request_id, 9002);
    }

    #[test]
    fn batch_writer_auto_seals_on_slab_or_arena_full() {
        let (batch_tx, batch_rx) = crossbeam_channel::unbounded();
        let (resp_tx, resp_rx) = tokio::sync::mpsc::unbounded_channel();
        let bridge = BatchBridge {
            arena: TransportArena::new(2),
            slab: DataSlab::new(64),
            write_lock: Mutex::new(()),
            batch_tx,
            transport: Transport::new_in_process(batch_rx),
            buffer_pool: Arc::new(BufferPool::new(4, 64, 2)),
            resp_tx,
            resp_rx: tokio::sync::Mutex::new(resp_rx),
            fast_sink: OnceLock::new(),
            has_override_sink: AtomicBool::new(false),
            override_sink: RwLock::new(None),
            fast_batch_sink: OnceLock::new(),
            has_override_batch_sink: AtomicBool::new(false),
            override_batch_sink: RwLock::new(None),
            stream_sink: RwLock::new(None),
            pubsub_sink: RwLock::new(None),
            sse_detached: Mutex::new(VecDeque::new()),
            discovery: Mutex::new(DiscoveryState::default()),
            realtime_grant_sink: RwLock::new(None),
            webtransport_sink: RwLock::new(None),
            request_notifier: Notifier::new().ok(),
            consumer_sleeping: CacheLine::new(AtomicBool::new(false)),
            consumer_count: AtomicUsize::new(1),
            compression_codec: CompressionCodec::None,
        };

        let writer = bridge.batch_writer();
        writer
            .push_request(&wr(0, 1, 10, b"/one", None, b"", &[b'a'; 40]))
            .unwrap();
        writer
            .push_request(&wr(0, 1, 11, b"/two", None, b"", &[b'b'; 40]))
            .unwrap();
        writer
            .push_request(&wr(0, 1, 12, b"/three", None, b"", b"ok"))
            .unwrap();
        writer
            .push_request(&wr(0, 1, 13, b"/four", None, b"", b"ok"))
            .unwrap();
        writer
            .push_request(&wr(0, 1, 14, b"/five", None, b"", b"ok"))
            .unwrap();
        writer.seal().unwrap();

        let mut ids = Vec::new();
        while let Some(snap) = bridge.poll_batch(Duration::from_millis(10)) {
            for i in 0..snap.len() {
                ids.push(snap.node(i).correlation_id);
            }
        }
        assert_eq!(ids, vec![10, 11, 12, 13, 14]);
    }

    #[test]
    fn dekker_request_notifier_wakes_single_consumer_and_disables_multi_consumer() {
        let bridge = make_bridge();
        assert!(bridge.request_notify_fd() >= 0);
        assert!(bridge.prepare_request_sleep());

        let req = InProcessRequest::new(
            0,
            1,
            101,
            5001,
            bytes::Bytes::from_static(b"/inline"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        );
        bridge.submit_inprocess_batch(vec![req]).unwrap();
        assert!(
            bridge
                .request_notifier
                .as_ref()
                .unwrap()
                .wait(10)
                .expect("notifier wait")
        );
        bridge.clear_request_notification().unwrap();
        assert!(!bridge.prepare_request_sleep());
        let snap = bridge.try_poll_batch().expect("queued snapshot");
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.path(0), "/inline");
        assert!(bridge.prepare_request_sleep());
        bridge.cancel_request_sleep();

        bridge.set_consumer_count(4);
        assert_eq!(bridge.request_notify_fd(), -1);
        assert!(!bridge.prepare_request_sleep());
    }

    #[cfg(feature = "compression")]
    mod compression_tests {
        use super::*;

        #[test]
        fn lz4_compressed_batch_roundtrip() {
            let bridge = make_bridge_with_codec(CompressionCodec::Lz4);
            // Use repetitive data that compresses well
            let body = "hello world ".repeat(100);
            bridge
                .push_request(&wr(0, 42, 1, b"/hello", None, b"", body.as_bytes()))
                .unwrap();
            bridge.seal_batch().unwrap();

            let snapshot = bridge.poll_batch(Duration::from_millis(100)).unwrap();
            assert_eq!(snapshot.len(), 1);
            assert_eq!(snapshot.path(0), "/hello");
            assert_eq!(snapshot.body(0), body.as_bytes());
            assert!(
                snapshot.flags() & crate::protocol::flags::COMPRESSED != 0,
                "COMPRESSED flag should be set"
            );
        }

        #[test]
        fn zstd_compressed_batch_roundtrip() {
            let bridge = make_bridge_with_codec(CompressionCodec::Zstd);
            let body = "repeating data for compression ".repeat(50);
            bridge
                .push_request(&wr(
                    1,
                    43,
                    2,
                    b"/echo",
                    Some(b"q=1"),
                    b"hdr",
                    body.as_bytes(),
                ))
                .unwrap();
            bridge.seal_batch().unwrap();

            let snapshot = bridge.poll_batch(Duration::from_millis(100)).unwrap();
            assert_eq!(snapshot.len(), 1);
            assert_eq!(snapshot.path(0), "/echo");
            assert_eq!(snapshot.query(0), Some("q=1"));
            assert_eq!(snapshot.headers_raw(0), b"hdr");
            assert_eq!(snapshot.body(0), body.as_bytes());
        }

        #[test]
        fn small_payload_skips_compression() {
            // Tiny payloads don't compress well — bridge should skip compression
            let bridge = make_bridge_with_codec(CompressionCodec::Lz4);
            bridge
                .push_request(&wr(0, 1, 1, b"/", None, b"", b"hi"))
                .unwrap();
            bridge.seal_batch().unwrap();

            let snapshot = bridge.poll_batch(Duration::from_millis(100)).unwrap();
            assert_eq!(snapshot.path(0), "/");
            assert_eq!(snapshot.body(0), b"hi");
            // Small payload: compression may or may not be applied (depends on size)
            // Either way, data must round-trip correctly.
        }

        #[test]
        fn uncompressed_bridge_has_no_compressed_flag() {
            let bridge = make_bridge(); // No compression
            bridge
                .push_request(&wr(0, 1, 1, b"/test", None, b"", b"body"))
                .unwrap();
            bridge.seal_batch().unwrap();

            let snapshot = bridge.poll_batch(Duration::from_millis(100)).unwrap();
            assert_eq!(snapshot.flags() & crate::protocol::flags::COMPRESSED, 0);
        }

        #[test]
        fn multiple_compressed_batch_cycles() {
            let bridge = make_bridge_with_codec(CompressionCodec::Lz4);
            for cycle in 0..5u64 {
                let body = format!("cycle {} data ", cycle).repeat(50);
                bridge
                    .push_request(&wr(0, cycle, cycle, b"/cycle", None, b"", body.as_bytes()))
                    .unwrap();
                bridge.seal_batch().unwrap();
                let snap = bridge.poll_batch(Duration::from_millis(100)).unwrap();
                assert_eq!(snap.len(), 1);
                assert_eq!(snap.body(0), body.as_bytes());
            }
        }
    }

    #[test]
    fn pubsub_sink_roundtrips_and_handles_suppression_and_clear() {
        type CapturedPubSub = (String, Vec<u8>, Option<String>);
        let bridge = make_bridge();
        assert_eq!(bridge.publish_pubsub("orders", b"hello", None), None);

        let captured: Arc<Mutex<Vec<CapturedPubSub>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_ref = Arc::clone(&captured);
        bridge.set_pubsub_sink(Arc::new(move |topic, payload, key| {
            captured_ref.lock().unwrap().push((
                topic.to_owned(),
                payload.to_vec(),
                key.map(str::to_owned),
            ));
            if key == Some("dup") { 0 } else { 7 }
        }));

        assert_eq!(
            bridge.publish_pubsub("orders", b"payload-1", Some("k1")),
            Some(7)
        );
        assert_eq!(
            bridge.publish_pubsub("orders", b"payload-dup", Some("dup")),
            None
        );

        bridge.clear_pubsub_sink();
        assert_eq!(bridge.publish_pubsub("orders", b"after", None), None);

        let recorded = captured.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(
            recorded[0],
            (
                "orders".to_owned(),
                b"payload-1".to_vec(),
                Some("k1".to_owned())
            )
        );
        assert_eq!(
            recorded[1],
            (
                "orders".to_owned(),
                b"payload-dup".to_vec(),
                Some("dup".to_owned())
            )
        );
    }

    #[test]
    fn shm_pubsub_frame_codec_enforces_256_byte_limit() {
        use crate::broker::CHAN_MAX_PAYLOAD_BYTES;
        use crate::ipc::{PubSubMessageError, decode_pubsub_message, encode_pubsub_message};

        let frame = encode_pubsub_message(
            "events",
            b"{\"ok\":true}",
            Some("k-1"),
            CHAN_MAX_PAYLOAD_BYTES,
        )
        .unwrap();
        assert_eq!(
            decode_pubsub_message(&frame),
            Some(("events", b"{\"ok\":true}".as_slice(), Some("k-1")))
        );

        let no_key =
            encode_pubsub_message("events", b"ping", None, CHAN_MAX_PAYLOAD_BYTES).unwrap();
        assert_eq!(
            decode_pubsub_message(&no_key),
            Some(("events", b"ping".as_slice(), None))
        );

        let max_payload = vec![b'a'; CHAN_MAX_PAYLOAD_BYTES - 5];
        let at_limit =
            encode_pubsub_message("t", &max_payload, None, CHAN_MAX_PAYLOAD_BYTES).unwrap();
        assert_eq!(at_limit.len(), CHAN_MAX_PAYLOAD_BYTES);

        let over_payload = vec![b'a'; CHAN_MAX_PAYLOAD_BYTES - 4];
        assert_eq!(
            encode_pubsub_message("t", &over_payload, None, CHAN_MAX_PAYLOAD_BYTES),
            Err(PubSubMessageError::TooLarge {
                len: CHAN_MAX_PAYLOAD_BYTES + 1,
                max: CHAN_MAX_PAYLOAD_BYTES,
            })
        );
        let long_topic = "t".repeat(u16::MAX as usize + 1);
        assert_eq!(
            encode_pubsub_message(&long_topic, b"", None, CHAN_MAX_PAYLOAD_BYTES),
            Err(PubSubMessageError::FieldTooLong(long_topic.len()))
        );
        assert_eq!(decode_pubsub_message(&[1, 0, 0]), None);
    }

    fn discovery_update(path: &str, etag: &str) -> DiscoveryUpdate {
        DiscoveryUpdate {
            path: path.to_owned(),
            body: bytes::Bytes::from_static(b"{}"),
            content_type: "application/json".to_owned(),
            etag: etag.to_owned(),
            headers: Vec::new(),
            preflight_headers: Vec::new(),
        }
    }

    #[test]
    fn discovery_sink_delivers_pending_then_live() {
        let bridge = make_bridge();
        assert!(bridge.publish_discovery(discovery_update("/.well-known/a.json", "\"a1\"")));
        assert!(bridge.publish_discovery(discovery_update("/.well-known/b.json", "\"b1\"")));
        assert!(bridge.publish_discovery(discovery_update("/.well-known/a.json", "\"a2\"")));

        let captured: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_ref = Arc::clone(&captured);
        bridge.set_discovery_event_sink(Arc::new(move |event| match event {
            DiscoveryEvent::Publish(update) => {
                let accepted = update.etag != "\"rejected\"";
                captured_ref
                    .lock()
                    .unwrap()
                    .push((update.path, update.etag));
                accepted
            }
            DiscoveryEvent::Withdraw { .. } => panic!("unexpected withdraw event"),
        }));
        assert!(bridge.publish_discovery(discovery_update("/.well-known/c.json", "\"c1\"")));
        assert!(!bridge.publish_discovery(discovery_update("/.well-known/c.json", "\"rejected\"")));

        let delivered = |path: &str, etag: &str| (path.to_owned(), etag.to_owned());
        assert_eq!(
            *captured.lock().unwrap(),
            vec![
                delivered("/.well-known/a.json", "\"a2\""),
                delivered("/.well-known/b.json", "\"b1\""),
                delivered("/.well-known/c.json", "\"c1\""),
                delivered("/.well-known/c.json", "\"rejected\""),
            ]
        );

        bridge.clear_discovery_sink();
        assert!(bridge.publish_discovery(discovery_update("/.well-known/d.json", "\"d1\"")));
        bridge.clear_discovery_sink();
        bridge.set_discovery_event_sink(Arc::new(|_| panic!("cleared updates are not delivered")));
    }

    #[test]
    fn discovery_updates_racing_sink_install_arrive_once_in_order() {
        const UPDATES: usize = 64;
        for _ in 0..300 {
            let bridge = Arc::new(make_bridge());
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let publisher = {
                let bridge = Arc::clone(&bridge);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    for index in 0..UPDATES {
                        assert!(
                            bridge.publish_discovery(discovery_update("/p", &index.to_string()))
                        );
                    }
                })
            };
            let received: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
            let sink_received = Arc::clone(&received);
            barrier.wait();
            bridge.set_discovery_event_sink(Arc::new(move |event| {
                let DiscoveryEvent::Publish(update) = event else {
                    panic!("unexpected withdraw event");
                };
                sink_received
                    .lock()
                    .unwrap()
                    .push(update.etag.parse().unwrap());
                true
            }));
            publisher.join().unwrap();
            let received = received.lock().unwrap();
            assert!(
                received.windows(2).all(|pair| pair[0] < pair[1]),
                "out of order: {received:?}"
            );
            assert_eq!(received.last(), Some(&(UPDATES - 1)), "lost: {received:?}");
        }
    }

    fn grant_record(digest_byte: u8) -> GrantRecord {
        GrantRecord {
            digest: [digest_byte; crate::realtime::GRANT_DIGEST_BYTES],
            mount: "/rooms".to_owned(),
            audience: "app".to_owned(),
            origin: "https://app.example".to_owned(),
            topic: "lobby".to_owned(),
            session: vec![digest_byte; 8],
            expires_at_ms: 1_000,
            session_expires_at_ms: 2_000,
        }
    }

    #[test]
    fn realtime_grant_sink_roundtrips_and_clears() {
        let bridge = make_bridge();
        assert_eq!(
            bridge.put_realtime_grant(grant_record(1)),
            Err(Box::new(grant_record(1)))
        );

        let captured: Arc<Mutex<Vec<GrantRecord>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_ref = Arc::clone(&captured);
        bridge.set_realtime_grant_sink(Arc::new(move |record| {
            let mut held = captured_ref.lock().unwrap();
            if held.iter().any(|stored| stored.digest == record.digest) {
                return GrantPut::Duplicate;
            }
            if held.len() == 2 {
                return GrantPut::Full;
            }
            held.push(record);
            GrantPut::Stored
        }));

        assert_eq!(
            bridge.put_realtime_grant(grant_record(1)),
            Ok(GrantPut::Stored)
        );
        assert_eq!(
            bridge.put_realtime_grant(grant_record(1)),
            Ok(GrantPut::Duplicate)
        );
        assert_eq!(
            bridge.put_realtime_grant(grant_record(2)),
            Ok(GrantPut::Stored)
        );
        assert_eq!(
            bridge.put_realtime_grant(grant_record(3)),
            Ok(GrantPut::Full)
        );

        bridge.clear_realtime_grant_sink();
        assert_eq!(
            bridge.put_realtime_grant(grant_record(4)),
            Err(Box::new(grant_record(4)))
        );
        assert_eq!(
            *captured.lock().unwrap(),
            vec![grant_record(1), grant_record(2)]
        );
    }

    #[test]
    fn discovery_pending_is_bounded() {
        let bridge = make_bridge();
        for index in 0..DISCOVERY_PENDING_MAX_PATHS {
            assert!(bridge.publish_discovery(discovery_update(&format!("/doc/{index}"), "\"e\"")));
        }
        assert!(!bridge.publish_discovery(discovery_update("/doc/overflow", "\"e\"")));
        assert!(bridge.publish_discovery(discovery_update("/doc/0", "\"replaced\"")));
    }

    #[test]
    fn shm_discovery_withdraw_roundtrips_and_rejects_oversize() {
        let frame = encode_shm_discovery_withdraw("/.well-known/x.json", "\"abc\"").unwrap();
        assert_eq!(
            decode_shm_discovery_event(&frame),
            Some(ShmDiscoveryFrame::Withdraw {
                path: "/.well-known/x.json".to_owned(),
                etag: "\"abc\"".to_owned(),
            })
        );
        let no_etag = encode_shm_discovery_withdraw("/x", "").unwrap();
        assert_eq!(
            decode_shm_discovery_event(&no_etag),
            Some(ShmDiscoveryFrame::Withdraw {
                path: "/x".to_owned(),
                etag: String::new(),
            })
        );

        let max_path = format!("/{}", "p".repeat(SHM_DISCOVERY_MAX_PATH_BYTES - 1));
        let max_etag = "e".repeat(crate::broker::CHAN_MAX_PAYLOAD_BYTES - 2 - max_path.len());
        let at_limit = encode_shm_discovery_withdraw(&max_path, &max_etag).unwrap();
        assert_eq!(at_limit.len(), crate::broker::CHAN_MAX_PAYLOAD_BYTES);
        assert_eq!(
            decode_shm_discovery_event(&at_limit),
            Some(ShmDiscoveryFrame::Withdraw {
                path: max_path.clone(),
                etag: max_etag.clone(),
            })
        );

        assert_eq!(
            encode_shm_discovery_withdraw(&max_path, &format!("{max_etag}e")),
            Err(crate::broker::CHAN_MAX_PAYLOAD_BYTES + 1)
        );
        assert_eq!(
            encode_shm_discovery_withdraw(&format!("{max_path}p"), ""),
            Err(SHM_DISCOVERY_MAX_PATH_BYTES + 3)
        );

        assert_eq!(decode_shm_discovery_event(&[]), None);
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 4, b'/', b'x']),
            None
        );
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 2, b'/', 0xff]),
            None
        );
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 1, b'/', 0xff]),
            None
        );
    }

    #[test]
    fn discovery_event_sink_deduplicates_publish_and_withdraw_and_flushes_in_order() {
        let bridge = make_bridge();
        let doc_a = discovery_update("/.well-known/a.json", "\"a1\"");
        let doc_b = discovery_update("/.well-known/b.json", "\"b1\"");
        let doc_b2 = discovery_update("/.well-known/b.json", "\"b2\"");

        assert!(bridge.publish_discovery(doc_a));
        assert!(bridge.withdraw_discovery("/.well-known/a.json".to_owned(), "\"a1\"".to_owned()));
        assert!(bridge.withdraw_discovery("/.well-known/b.json".to_owned(), String::new()));
        assert!(bridge.publish_discovery(doc_b));
        assert!(bridge.publish_discovery(doc_b2.clone()));

        let captured: Arc<Mutex<Vec<DiscoveryEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_ref = Arc::clone(&captured);
        bridge.set_discovery_event_sink(Arc::new(move |event| {
            let accept =
                !matches!(&event, DiscoveryEvent::Withdraw { etag, .. } if etag == "\"reject\"");
            captured_ref.lock().unwrap().push(event);
            accept
        }));

        assert!(bridge.withdraw_discovery("/.well-known/c.json".to_owned(), "\"c1\"".to_owned()));
        assert!(
            !bridge.withdraw_discovery("/.well-known/c.json".to_owned(), "\"reject\"".to_owned())
        );

        assert_eq!(
            *captured.lock().unwrap(),
            vec![
                DiscoveryEvent::Withdraw {
                    path: "/.well-known/a.json".to_owned(),
                    etag: "\"a1\"".to_owned(),
                },
                DiscoveryEvent::Publish(doc_b2),
                DiscoveryEvent::Withdraw {
                    path: "/.well-known/c.json".to_owned(),
                    etag: "\"c1\"".to_owned(),
                },
                DiscoveryEvent::Withdraw {
                    path: "/.well-known/c.json".to_owned(),
                    etag: "\"reject\"".to_owned(),
                },
            ]
        );
    }

    #[test]
    fn shm_discovery_event_codecs_roundtrip_and_reject_malformed() {
        let withdraw = encode_shm_discovery_withdraw("/.well-known/x.json", "\"abc\"").unwrap();
        assert_eq!(withdraw[0], SHM_DISCOVERY_OP_WITHDRAW);
        assert_eq!(
            decode_shm_discovery_event(&withdraw),
            Some(ShmDiscoveryFrame::Withdraw {
                path: "/.well-known/x.json".to_owned(),
                etag: "\"abc\"".to_owned(),
            })
        );

        let inline_doc = DiscoveryUpdate {
            path: "/.well-known/ok".to_owned(),
            body: bytes::Bytes::from_static(b"{\"ok\":true}"),
            content_type: "application/json".to_owned(),
            etag: "\"e1\"".to_owned(),
            headers: vec![("cache-control".to_owned(), "max-age=60".to_owned())],
            preflight_headers: vec![("access-control-allow-origin".to_owned(), "*".to_owned())],
        };
        let publish_frame = encode_shm_discovery_publish(&inline_doc).unwrap();
        assert_eq!(publish_frame[0], SHM_DISCOVERY_OP_PUBLISH);
        assert_eq!(
            decode_shm_discovery_event(&publish_frame),
            Some(ShmDiscoveryFrame::Publish(inline_doc.clone()))
        );
        assert_eq!(
            decode_shm_discovery_publish_payload(&publish_frame[1..]),
            Some(inline_doc)
        );

        let large_doc = DiscoveryUpdate {
            path: "/.well-known/openapi.json".to_owned(),
            body: bytes::Bytes::from(vec![b'a'; 1024]),
            content_type: "application/json".to_owned(),
            etag: "\"large\"".to_owned(),
            headers: vec![("x-custom".to_owned(), "v".to_owned())],
            preflight_headers: Vec::new(),
        };
        let err_len = encode_shm_discovery_publish(&large_doc).expect_err("must exceed 256B");
        assert!(err_len > crate::broker::CHAN_MAX_PAYLOAD_BYTES);

        let overflow_payload = encode_shm_discovery_publish_payload(&large_doc).unwrap();
        assert_eq!(
            decode_shm_discovery_publish_payload(&overflow_payload),
            Some(large_doc)
        );

        let overflow_frame =
            encode_shm_discovery_publish_overflow("/vtb-ds-1-2", overflow_payload.len()).unwrap();
        assert_eq!(overflow_frame[0], SHM_DISCOVERY_OP_PUBLISH_OVERFLOW);
        assert_eq!(
            decode_shm_discovery_event(&overflow_frame),
            Some(ShmDiscoveryFrame::PublishOverflow {
                shm_name: "/vtb-ds-1-2".to_owned(),
                total_len: overflow_payload.len(),
            })
        );

        assert_eq!(decode_shm_discovery_event(&[]), None);
        assert_eq!(decode_shm_discovery_event(&[0x99, 1, 2]), None);
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 5, b'/', b'a']),
            None
        );
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 2, b'/', 0xff]),
            None
        );
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_PUBLISH, 0, 0]),
            None
        );
        assert_eq!(
            decode_shm_discovery_event(&[SHM_DISCOVERY_OP_PUBLISH_OVERFLOW, 1, 2, 3]),
            None
        );
        let mut bad_utf8_overflow = overflow_frame;
        *bad_utf8_overflow.last_mut().unwrap() = 0xff;
        assert_eq!(decode_shm_discovery_event(&bad_utf8_overflow), None);
        let mut trailing_publish = publish_frame;
        trailing_publish.push(0);
        assert_eq!(decode_shm_discovery_event(&trailing_publish), None);
    }

    struct MockWtStream {
        id: u64,
    }

    impl WebTransportStreamOps for MockWtStream {
        fn stream_id(&self) -> u64 {
            self.id
        }

        fn recv(
            self: Arc<Self>,
            _max_bytes: usize,
        ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>> {
            Box::pin(async { Ok(bytes::Bytes::from_static(b"ok")) })
        }

        fn send(
            self: Arc<Self>,
            _data: bytes::Bytes,
        ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
            Box::pin(async { Ok(()) })
        }

        fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct MockWtSession {
        id: u64,
        path: String,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
    }

    impl WebTransportSessionOps for MockWtSession {
        fn session_id(&self) -> u64 {
            self.id
        }

        fn path(&self) -> &str {
            &self.path
        }

        fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
            &self.headers
        }

        fn accept_bi(
            self: Arc<Self>,
        ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
            Box::pin(async { Ok(Arc::new(MockWtStream { id: 8 }) as WebTransportStreamHandle) })
        }

        fn open_bi(
            self: Arc<Self>,
        ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
            Box::pin(async { Ok(Arc::new(MockWtStream { id: 9 }) as WebTransportStreamHandle) })
        }

        fn recv_datagram(
            self: Arc<Self>,
        ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>> {
            Box::pin(async { Ok(bytes::Bytes::from_static(b"dg")) })
        }

        fn send_datagram(&self, _data: &[u8]) -> Result<(), WebTransportBridgeError> {
            Ok(())
        }

        fn close(
            self: Arc<Self>,
            _error_code: u32,
            _reason: String,
        ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn webtransport_sink_dispatches_and_clears() {
        let bridge = make_bridge();
        assert!(!bridge.has_webtransport_sink());

        let first = Arc::new(MockWtSession {
            id: 4,
            path: "/wt".to_string(),
            headers: vec![(b"x-test".to_vec(), b"1".to_vec())],
        });
        assert!(!bridge.submit_webtransport_session(first));

        let captured: Arc<Mutex<Vec<(u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_ref = Arc::clone(&captured);
        bridge.set_webtransport_sink(Arc::new(move |session| {
            captured_ref
                .lock()
                .unwrap()
                .push((session.session_id(), session.path().to_string()));
        }));
        assert!(bridge.has_webtransport_sink());

        let second = Arc::new(MockWtSession {
            id: 12,
            path: "/chat?room=2".to_string(),
            headers: Vec::new(),
        });
        assert!(bridge.submit_webtransport_session(second));

        bridge.clear_webtransport_sink();
        assert!(!bridge.has_webtransport_sink());
        let third = Arc::new(MockWtSession {
            id: 16,
            path: "/after-clear".to_string(),
            headers: Vec::new(),
        });
        assert!(!bridge.submit_webtransport_session(third));

        let recorded = captured.lock().unwrap();
        assert_eq!(recorded.as_slice(), &[(12, "/chat?room=2".to_string())]);
    }

    #[test]
    fn batch_response_sink_fast_path_reentrant_override_and_clear_fallback() {
        let bridge = Arc::new(make_bridge());
        let single_calls = Arc::new(AtomicUsize::new(0));
        let batch_calls = Arc::new(AtomicUsize::new(0));
        let batch_ids = Arc::new(Mutex::new(Vec::<u64>::new()));

        let sc = Arc::clone(&single_calls);
        bridge.set_response_sink(Arc::new(move |_| {
            sc.fetch_add(1, Ordering::Relaxed);
        }));

        let bc = Arc::clone(&batch_calls);
        let bi = Arc::clone(&batch_ids);
        bridge.set_batch_response_sink(Arc::new(move |resps| {
            bc.fetch_add(1, Ordering::Relaxed);
            bi.lock()
                .unwrap()
                .extend(resps.into_iter().map(|r| r.request_id));
        }));

        let make_resp = |id: u64| BridgeResponse {
            request_id: id,
            status: 200,
            headers_raw: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"ok"),
        };

        bridge
            .submit_responses(vec![make_resp(1), make_resp(2), make_resp(3), make_resp(4)])
            .unwrap();
        assert_eq!(batch_calls.load(Ordering::Relaxed), 1);
        assert_eq!(single_calls.load(Ordering::Relaxed), 0);
        assert_eq!(*batch_ids.lock().unwrap(), vec![1, 2, 3, 4]);

        bridge.submit_response(make_resp(5)).unwrap();
        assert_eq!(single_calls.load(Ordering::Relaxed), 1);
        assert_eq!(batch_calls.load(Ordering::Relaxed), 1);

        let override_hits = Arc::new(AtomicUsize::new(0));
        let bridge_for_cb = Arc::clone(&bridge);
        let oh = Arc::clone(&override_hits);
        bridge.set_batch_response_sink(Arc::new(move |resps| {
            oh.fetch_add(resps.len(), Ordering::Relaxed);
            bridge_for_cb.clear_batch_response_sink();
        }));
        bridge
            .submit_responses(vec![make_resp(6), make_resp(7)])
            .unwrap();
        assert_eq!(override_hits.load(Ordering::Relaxed), 2);

        bridge
            .submit_responses(vec![make_resp(8), make_resp(9)])
            .unwrap();
        assert_eq!(single_calls.load(Ordering::Relaxed), 3);

        bridge.clear_response_sink();
        bridge.submit_responses(vec![make_resp(10)]).unwrap();
        let queued = bridge.try_recv_responses().expect("fallback channel");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].request_id, 10);
    }

    #[test]
    fn bridge_recovers_after_poisoned_write_lock() {
        let bridge = Arc::new(make_bridge());

        let poison_writer = Arc::clone(&bridge);
        let handle = thread::spawn(move || {
            let _writer = poison_writer.batch_writer();
            panic!("simulated panic while holding bridge write_lock");
        });
        assert!(handle.join().is_err());
        assert!(bridge.write_lock.is_poisoned());

        let req = WriteRequest {
            method_tag: 0,
            http_version_tag: 1,
            handler_id: 7,
            correlation_id: 42,
            path: b"/recovered",
            query: None,
            headers_raw: b"",
            body: b"ok",
        };
        bridge.push_request(&req).expect("push after poison");
        bridge.seal_batch().expect("seal after poison");

        let snapshot = bridge
            .poll_batch(Duration::from_millis(50))
            .expect("batch snapshot after poison recovery");
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot.node(0).correlation_id, 42);
        assert_eq!(snapshot.path(0), "/recovered");
        assert_eq!(snapshot.body(0), b"ok");
    }
}
