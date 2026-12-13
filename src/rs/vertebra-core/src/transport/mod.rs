//! (arena+slab reset after snapshot)

pub mod ring_pair;

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use self::ring_pair::{ResponseData, RingPair, RingPairError};
use crate::channel::{ChannelError, MpmcSlotView, SlotView};

/// Tagged enum for supported transport backends.
pub enum Backend {
    /// In-process MPMC channel (used by embedded workers).
    InProcess(crossbeam_channel::Receiver<Arc<BatchSnapshot>>),
    /// Cross-process SPSC ring pair (used by forked workers).
    SharedMemory(Arc<RingPair>),
}

impl Backend {
    /// Signal the response notifier (SharedMemory only).
    pub fn notify_response(&self) -> Result<(), std::io::Error> {
        match self {
            Backend::InProcess(_) => Ok(()),
            Backend::SharedMemory(ring_pair) => ring_pair.response_notifier.notify(),
        }
    }

    /// Notify the response notifier only when the supervisor consumer is sleeping.
    pub fn notify_response_if_sleeping(&self) -> Result<bool, std::io::Error> {
        match self {
            Backend::InProcess(_) => Ok(false),
            Backend::SharedMemory(ring_pair) => ring_pair.notify_response_if_sleeping(),
        }
    }

    /// Arm Dekker sleep on the tiered response rings (`SharedMemory` only).
    pub fn prepare_response_sleep(&self) -> bool {
        match self {
            Backend::InProcess(_) => false,
            Backend::SharedMemory(ring_pair) => ring_pair.prepare_response_sleep(),
        }
    }

    /// Cancel Dekker sleep on the tiered response rings (`SharedMemory` only).
    pub fn cancel_response_sleep(&self) {
        if let Backend::SharedMemory(ring_pair) = self {
            ring_pair.cancel_response_sleep();
        }
    }

    /// Clear the request notifier (SharedMemory only).
    pub fn clear_request(&self) -> Result<(), std::io::Error> {
        match self {
            Backend::InProcess(_) => Ok(()),
            Backend::SharedMemory(ring_pair) => ring_pair.request_notifier.clear(),
        }
    }

    /// Signal the request notifier (SharedMemory only).
    pub fn notify_request(&self) -> Result<(), std::io::Error> {
        match self {
            Backend::InProcess(_) => Ok(()),
            Backend::SharedMemory(ring_pair) => ring_pair.request_notifier.notify(),
        }
    }

    /// Notify the request notifier only when the worker consumer is sleeping.
    pub fn notify_request_if_sleeping(&self) -> Result<bool, std::io::Error> {
        match self {
            Backend::InProcess(_) => Ok(false),
            Backend::SharedMemory(ring_pair) => ring_pair.notify_request_if_sleeping(),
        }
    }

    /// Arm Dekker sleep on the request ring (`SharedMemory` only).
    pub fn prepare_request_sleep(&self) -> bool {
        match self {
            Backend::InProcess(_) => false,
            Backend::SharedMemory(ring_pair) => ring_pair.prepare_request_sleep(),
        }
    }

    /// Cancel Dekker sleep on the request ring (`SharedMemory` only).
    pub fn cancel_request_sleep(&self) {
        if let Backend::SharedMemory(ring_pair) = self {
            ring_pair.cancel_request_sleep();
        }
    }
}

fn map_ring_pair_error(error: RingPairError) -> TransportError {
    match error {
        RingPairError::ResponseTooLarge(_) => TransportError::ResponseTooLarge,
        RingPairError::Channel(ChannelError::Full) => TransportError::RingFull,
        _ => TransportError::Disconnected,
    }
}

/// Primary abstraction for request batch delivery.
///
/// Enables Python workers to poll for batches without knowing whether they
/// are running in the same process as the broker or in a separate process.
pub struct Transport {
    backend: Backend,
}

impl Transport {
    /// Access the backend enum (for FD extraction in PyO3 layer).
    pub fn backend(&self) -> &Backend {
        &self.backend
    }

    /// Create a new in-process transport.
    pub fn new_in_process(rx: crossbeam_channel::Receiver<Arc<BatchSnapshot>>) -> Self {
        Self {
            backend: Backend::InProcess(rx),
        }
    }

    /// Create a new shared-memory transport backed by a ring pair.
    pub fn new_shared_memory(ring_pair: Arc<RingPair>) -> Self {
        Self {
            backend: Backend::SharedMemory(ring_pair),
        }
    }

    /// Poll for the next batch snapshot.
    ///
    /// This is the primary entry point for Python worker loops.
    /// Works transparently for both in-process and shared-memory backends.
    pub fn poll_batch(&self, timeout: Duration) -> Option<Arc<BatchSnapshot>> {
        match &self.backend {
            Backend::InProcess(rx) => rx.recv_timeout(timeout).ok(),
            Backend::SharedMemory(ring_pair) => {
                if let Ok(view) = ring_pair.request_ring.try_recv_view() {
                    return BatchSnapshot::from_mpmc_slot(view).ok();
                }
                if timeout.is_zero() {
                    return None;
                }
                for _ in 0..256 {
                    std::hint::spin_loop();
                    if let Ok(view) = ring_pair.request_ring.try_recv_view() {
                        return BatchSnapshot::from_mpmc_slot(view).ok();
                    }
                }

                struct SleepCancelGuard<'a>(&'a RingPair);
                impl Drop for SleepCancelGuard<'_> {
                    fn drop(&mut self) {
                        self.0.cancel_request_sleep();
                    }
                }

                let deadline = std::time::Instant::now() + timeout;
                loop {
                    if let Ok(view) = ring_pair.request_ring.try_recv_view() {
                        return BatchSnapshot::from_mpmc_slot(view).ok();
                    }
                    let now = std::time::Instant::now();
                    if now >= deadline {
                        return None;
                    }
                    let remaining = deadline.saturating_duration_since(now);
                    if ring_pair.prepare_request_sleep() {
                        let _guard = SleepCancelGuard(ring_pair);
                        let wait_ms = (remaining.as_millis() as i32).clamp(1, 5);
                        let notified = ring_pair.request_notifier.wait(wait_ms);
                        drop(_guard);
                        if let Ok(true) = notified {
                            let _ = ring_pair.request_notifier.clear();
                        }
                    }
                }
            }
        }
    }

    /// Poll for the next batch without blocking.
    pub fn poll_batch_async(&self) -> Option<Arc<BatchSnapshot>> {
        match &self.backend {
            Backend::InProcess(rx) => rx.try_recv().ok(),
            Backend::SharedMemory(ring_pair) => ring_pair
                .request_ring
                .try_recv_view()
                .ok()
                .and_then(|view| BatchSnapshot::from_mpmc_slot(view).ok()),
        }
    }

    /// Return `true` when the request transport currently holds no unread batches.
    pub fn is_empty(&self) -> bool {
        match &self.backend {
            Backend::InProcess(rx) => rx.is_empty(),
            Backend::SharedMemory(ring_pair) => !ring_pair.request_ring.has_data(),
        }
    }

    /// Send a response back through the transport.
    ///
    /// Only meaningful for `Backend::SharedMemory` — routes to the tiered
    /// response ring. For `Backend::InProcess`, this is a no-op (responses
    /// flow through oneshot channels in the dispatcher).
    pub fn send_response(
        &self,
        correlation_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), TransportError> {
        match &self.backend {
            Backend::InProcess(_) => Ok(()), // no-op
            Backend::SharedMemory(ring_pair) => ring_pair
                .response_rings
                .send_response(correlation_id, status, headers_raw, body)
                .map_err(map_ring_pair_error),
        }
    }

    /// Send a response back through the transport, blocking until the selected
    /// response ring has space if it is currently full.
    pub fn send_response_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), TransportError> {
        match &self.backend {
            Backend::InProcess(_) => Ok(()),
            Backend::SharedMemory(ring_pair) => ring_pair
                .response_rings
                .send_response_blocking(correlation_id, status, headers_raw, body)
                .map_err(map_ring_pair_error),
        }
    }

    /// Send an ordered response frame through shared memory.
    pub fn send_stream_frame(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), TransportError> {
        match &self.backend {
            Backend::InProcess(_) => Err(TransportError::Disconnected),
            Backend::SharedMemory(pair) => pair
                .send_stream_frame(correlation_id, status, flags, headers_raw, body)
                .map_err(map_ring_pair_error),
        }
    }

    /// Send an ordered response frame, waiting for response-ring capacity.
    pub fn send_stream_frame_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), TransportError> {
        match &self.backend {
            Backend::InProcess(_) => Err(TransportError::Disconnected),
            Backend::SharedMemory(pair) => pair
                .send_stream_frame_blocking(correlation_id, status, flags, headers_raw, body)
                .map_err(map_ring_pair_error),
        }
    }

    pub fn max_stream_frame_payload(&self) -> Option<usize> {
        match &self.backend {
            Backend::InProcess(_) => None,
            Backend::SharedMemory(pair) => Some(pair.max_stream_frame_payload()),
        }
    }

    /// Try to receive a response from the shared-memory transport.
    ///
    /// Returns `None` if no response is available or if using in-process backend.
    pub fn try_recv_response(&self) -> Option<ResponseData> {
        match &self.backend {
            Backend::InProcess(_) => None,
            Backend::SharedMemory(ring_pair) => {
                ring_pair.response_rings.try_recv_response().ok().flatten()
            }
        }
    }

    /// Signal that one or more responses have been written to the rings.
    ///
    /// This should be called by the worker after one or more `send_response`
    /// calls to wake up the supervisor.
    pub fn notify_response(&self) -> Result<(), TransportError> {
        self.backend
            .notify_response()
            .map_err(|_| TransportError::Disconnected)
    }

    /// Signal the response notifier only when the supervisor consumer is sleeping.
    pub fn notify_response_if_sleeping(&self) -> Result<bool, TransportError> {
        self.backend
            .notify_response_if_sleeping()
            .map_err(|_| TransportError::Disconnected)
    }

    /// Arm Dekker sleep on the tiered response rings (`true` when empty).
    pub fn prepare_response_sleep(&self) -> bool {
        self.backend.prepare_response_sleep()
    }

    /// Cancel Dekker sleep on the tiered response rings.
    pub fn cancel_response_sleep(&self) {
        self.backend.cancel_response_sleep();
    }

    /// Clear the request notification signal.
    ///
    /// Should be called after receiving a batch in async mode.
    pub fn clear_request(&self) -> Result<(), TransportError> {
        self.backend
            .clear_request()
            .map_err(|_| TransportError::Disconnected)
    }

    /// Signal that a new batch is available in the request ring.
    pub fn notify_request(&self) -> Result<(), TransportError> {
        self.backend
            .notify_request()
            .map_err(|_| TransportError::Disconnected)
    }

    /// Signal the request notifier only when the worker consumer is sleeping.
    pub fn notify_request_if_sleeping(&self) -> Result<bool, TransportError> {
        self.backend
            .notify_request_if_sleeping()
            .map_err(|_| TransportError::Disconnected)
    }

    /// Arm Dekker sleep on the request ring (`true` when empty).
    pub fn prepare_request_sleep(&self) -> bool {
        self.backend.prepare_request_sleep()
    }

    /// Cancel Dekker sleep on the request ring.
    pub fn cancel_request_sleep(&self) {
        self.backend.cancel_request_sleep();
    }
}

/// Error type for transport operations.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("transport arena full (capacity: {0})")]
    ArenaFull(usize),
    #[error("transport slab full (capacity: {0} bytes)")]
    SlabFull(usize),
    #[error("no requests to seal")]
    EmptyBatch,
    #[error("transport channel disconnected")]
    Disconnected,
    #[error("ring full")]
    RingFull,
    #[error("response too large")]
    ResponseTooLarge,
    #[error("batch deserialization failed: {0}")]
    DeserializeFailed(&'static str),
    #[error("corrupt transport segment: {0}")]
    CorruptSegment(&'static str),
    #[error("invalid request: {0}")]
    InvalidRequest(&'static str),
}

/// Method tag value indicating a non-standard HTTP method stored in the data slab.
pub const METHOD_TAG_CUSTOM: u8 = 255;

/// Maximum byte length of a custom HTTP method stored in the request data slab.
pub const MAX_CUSTOM_METHOD_LEN: usize = 64;

/// Map an HTTP method name to its wire tag (`0..=8` for standard methods, `255` for custom).
#[inline]
pub fn method_tag_from_str(method: &str) -> u8 {
    match method.len() {
        3 if method.eq_ignore_ascii_case("GET") => 0,
        3 if method.eq_ignore_ascii_case("PUT") => 2,
        4 if method.eq_ignore_ascii_case("POST") => 1,
        4 if method.eq_ignore_ascii_case("HEAD") => 5,
        5 if method.eq_ignore_ascii_case("PATCH") => 4,
        5 if method.eq_ignore_ascii_case("TRACE") => 7,
        6 if method.eq_ignore_ascii_case("DELETE") => 3,
        7 if method.eq_ignore_ascii_case("OPTIONS") => 6,
        7 if method.eq_ignore_ascii_case("CONNECT") => 8,
        _ => METHOD_TAG_CUSTOM,
    }
}

/// Compact request descriptor with slab offsets (no raw pointers).
///
/// All variable-length data (path, query, headers, body, path parameters, peer address,
/// custom HTTP method) lives in a [`DataSlab`]. This struct holds only u32 offsets and
/// lengths. Path parameter bytes sit directly after the body, peer address bytes follow
/// path parameters, and custom method bytes follow the peer address.
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct TransportNode {
    /// HTTP method as a compact byte tag (0=GET, 1=POST, …, 7=TRACE, 8=CONNECT, 255=custom).
    pub method_tag: u8,
    /// HTTP version tag (0=1.0, 1=1.1, 2=2, 3=3).
    pub http_version_tag: u8,
    /// Per-request flags ([`NODE_FLAG_TLS`]).
    pub request_flags: u8,
    /// Encoded peer socket address byte length (`0`, `6` for IPv4+port, `18` for IPv6+port),
    /// stored in the slab immediately after the path parameters.
    pub peer_addr_len: u8,
    /// Length of the router-matched path parameter bytes ([`encode_path_params`] format).
    pub path_params_len: u32,
    /// Handler ID from the native router (FNV-1a hash).
    pub handler_id: u64,
    /// Monotonic correlation ID for request/response matching.
    pub correlation_id: u64,
    /// Offset of path bytes in the data slab.
    pub path_offset: u32,
    /// Length of path bytes.
    pub path_len: u32,
    /// Offset of query string bytes in the data slab.
    pub query_offset: u32,
    /// Length of query string bytes (0 = no query).
    pub query_len: u32,
    /// Offset of encoded header bytes in the data slab.
    pub headers_offset: u32,
    /// Length of encoded header bytes.
    pub headers_len: u32,
    /// Offset of body bytes in the data slab.
    pub body_offset: u32,
    /// Length of body bytes.
    pub body_len: u32,
    /// Byte length of the custom HTTP method stored after the peer address (`0..=64`).
    pub custom_method_len: u8,
    /// Reserved alignment padding bytes (must be zero).
    pub _reserved: [u8; 7],
}

/// [`TransportNode::request_flags`] bit: the request arrived over TLS (HTTPS, WSS, or HTTP/3).
pub const NODE_FLAG_TLS: u8 = 1 << 0;

/// Map ingress request flags ([`crate::protocol::flags`]) to [`TransportNode::request_flags`].
#[inline]
pub const fn node_request_flags(request_flags: u32) -> u8 {
    if request_flags & crate::protocol::flags::TLS != 0 {
        NODE_FLAG_TLS
    } else {
        0
    }
}

/// Encoded byte length of an IPv4 peer socket address (`[4 octets][port: u16 BE]`).
pub const PEER_ADDR_V4_LEN: usize = 6;

/// Encoded byte length of an IPv6 peer socket address (`[16 octets][port: u16 BE]`).
pub const PEER_ADDR_V6_LEN: usize = 18;

/// Encode an optional peer `SocketAddr` into a fixed stack buffer and return `(buf, len)`.
#[inline]
pub fn encode_peer_addr(addr: Option<std::net::SocketAddr>) -> ([u8; PEER_ADDR_V6_LEN], u8) {
    let mut buf = [0u8; PEER_ADDR_V6_LEN];
    match addr {
        None => (buf, 0),
        Some(std::net::SocketAddr::V4(v4)) => {
            buf[..4].copy_from_slice(&v4.ip().octets());
            buf[4..6].copy_from_slice(&v4.port().to_be_bytes());
            (buf, PEER_ADDR_V4_LEN as u8)
        }
        Some(std::net::SocketAddr::V6(v6)) => {
            buf[..16].copy_from_slice(&v6.ip().octets());
            buf[16..18].copy_from_slice(&v6.port().to_be_bytes());
            (buf, PEER_ADDR_V6_LEN as u8)
        }
    }
}

/// Decode a compact binary peer socket address written by [`encode_peer_addr`].
#[inline]
pub fn decode_peer_addr(bytes: &[u8]) -> Option<std::net::SocketAddr> {
    match bytes.len() {
        PEER_ADDR_V4_LEN => {
            let ip = std::net::Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
            let port = u16::from_be_bytes([bytes[4], bytes[5]]);
            Some(std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                ip, port,
            )))
        }
        PEER_ADDR_V6_LEN => {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&bytes[..16]);
            let ip = std::net::Ipv6Addr::from(octets);
            let port = u16::from_be_bytes([bytes[16], bytes[17]]);
            Some(std::net::SocketAddr::V6(std::net::SocketAddrV6::new(
                ip, port, 0, 0,
            )))
        }
        _ => None,
    }
}

impl TransportNode {
    /// Return `true` when the request arrived over TLS.
    #[inline]
    pub const fn is_tls(&self) -> bool {
        self.request_flags & NODE_FLAG_TLS != 0
    }

    /// Slab offset of the path parameter bytes, which follow the body.
    #[inline]
    pub const fn path_params_offset(&self) -> u32 {
        self.body_offset.wrapping_add(self.body_len)
    }

    /// Slab offset of the encoded peer socket address bytes, which follow path parameters.
    #[inline]
    pub const fn peer_addr_offset(&self) -> u32 {
        self.body_offset
            .wrapping_add(self.body_len)
            .wrapping_add(self.path_params_len)
    }

    /// Slab offset of the custom HTTP method bytes, which follow the peer socket address.
    #[inline]
    pub const fn custom_method_offset(&self) -> u32 {
        self.peer_addr_offset()
            .wrapping_add(self.peer_addr_len as u32)
    }

    /// Convert the method tag to its string representation.
    pub fn method_name(&self) -> &'static str {
        match self.method_tag {
            0 => "GET",
            1 => "POST",
            2 => "PUT",
            3 => "DELETE",
            4 => "PATCH",
            5 => "HEAD",
            6 => "OPTIONS",
            7 => "TRACE",
            8 => "CONNECT",
            _ => "UNKNOWN",
        }
    }

    /// Convert the HTTP version tag to its string representation.
    pub fn http_version(&self) -> &'static str {
        match self.http_version_tag {
            0 => "1.0",
            1 => "1.1",
            2 => "2",
            3 => "3",
            _ => "1.1",
        }
    }
}

/// Bump-allocated byte slab for variable-length request data.
///
/// Thread-safety: single writer (HTTP dispatcher), reader only after seal.
/// The atomic offset ensures correct ordering between writer and reader.
pub struct DataSlab {
    data: UnsafeCell<Vec<u8>>,
    capacity: usize,
    offset: AtomicUsize,
}

// SAFETY: Single writer (dispatcher), reader only after batch is sealed.
// The atomic offset provides the necessary synchronization.
unsafe impl Send for DataSlab {}
unsafe impl Sync for DataSlab {}

impl DataSlab {
    /// Create a new data slab with the given capacity in bytes.
    pub fn new(capacity: usize) -> Self {
        Self {
            data: UnsafeCell::new(vec![0u8; capacity]),
            capacity,
            offset: AtomicUsize::new(0),
        }
    }

    /// Write bytes into the slab. Returns `(offset, len)` on success.
    ///
    /// Empty writes return `(0, 0)` without consuming slab space.
    pub fn write(&self, bytes: &[u8]) -> Result<(u32, u32), TransportError> {
        if bytes.is_empty() {
            return Ok((0, 0));
        }
        let len = bytes.len();
        let off = self.offset.fetch_add(len, Ordering::AcqRel);
        if off + len > self.capacity {
            self.offset.fetch_sub(len, Ordering::AcqRel);
            return Err(TransportError::SlabFull(self.capacity));
        }
        // SAFETY: offset is unique per write (atomic fetch_add), single writer.
        unsafe {
            let data = &mut *self.data.get();
            data[off..off + len].copy_from_slice(bytes);
        }
        Ok((off as u32, len as u32))
    }

    /// Snapshot the used portion of the slab into an owned `Vec`.
    pub fn snapshot(&self) -> Vec<u8> {
        let used = self.offset.load(Ordering::Acquire);
        // SAFETY: no concurrent writes after seal_batch().
        let data = unsafe { &*self.data.get() };
        data[..used].to_vec()
    }

    /// Reset the slab for reuse.
    pub fn reset(&self) {
        self.offset.store(0, Ordering::Release);
    }

    /// Roll back the slab offset to a previous position after a partial write failure.
    pub fn truncate_to(&self, used: usize) {
        self.offset.store(used, Ordering::Release);
    }

    /// Current usage in bytes.
    pub fn used(&self) -> usize {
        self.offset.load(Ordering::Acquire)
    }

    /// Take the internal buffer and replace it with `replacement`.
    ///
    /// Returns the previous buffer (truncated to `used` bytes).
    /// Resets the offset to 0. The caller must hold the batch write lock.
    ///
    /// This is O(1) — a pointer swap, not a copy.
    pub fn take_and_replace(&self, replacement: Vec<u8>) -> Vec<u8> {
        let used = self.offset.load(Ordering::Acquire);
        // SAFETY: caller holds exclusive write lock; no concurrent readers
        // until the next seal.
        let data = unsafe { &mut *self.data.get() };
        let mut taken = std::mem::replace(data, replacement);
        taken.truncate(used);
        self.offset.store(0, Ordering::Release);
        taken
    }
}

/// Fixed-capacity arena for [`TransportNode`] entries.
///
/// Thread-safety: single writer (dispatcher), reader only after seal.
pub struct TransportArena {
    nodes: UnsafeCell<Vec<TransportNode>>,
    capacity: usize,
    len: AtomicU32,
}

// SAFETY: Single writer (dispatcher), reader only after batch is sealed.
unsafe impl Send for TransportArena {}
unsafe impl Sync for TransportArena {}

impl TransportArena {
    /// Create a new arena with the given node capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            nodes: UnsafeCell::new(vec![TransportNode::default(); capacity]),
            capacity,
            len: AtomicU32::new(0),
        }
    }

    /// Push a node into the arena. Returns the node index.
    pub fn push(&self, node: TransportNode) -> Result<u32, TransportError> {
        let idx = self.len.fetch_add(1, Ordering::AcqRel);
        if idx as usize >= self.capacity {
            self.len.fetch_sub(1, Ordering::AcqRel);
            return Err(TransportError::ArenaFull(self.capacity));
        }
        // SAFETY: idx is unique (atomic fetch_add), single writer.
        unsafe {
            let nodes = &mut *self.nodes.get();
            nodes[idx as usize] = node;
        }
        Ok(idx)
    }

    /// Snapshot all written nodes into an owned `Vec`.
    pub fn snapshot(&self) -> Vec<TransportNode> {
        let len = self.len.load(Ordering::Acquire) as usize;
        // SAFETY: no concurrent writes after seal_batch() publishes the length via Acquire/Release.
        let nodes = unsafe { &*self.nodes.get() };
        nodes[..len].to_vec()
    }

    /// Reset the arena for reuse.
    pub fn reset(&self) {
        self.len.store(0, Ordering::Release);
    }

    /// Current node count.
    pub fn len(&self) -> u32 {
        self.len.load(Ordering::Acquire)
    }

    /// Returns `true` if no nodes have been pushed.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Take the internal node buffer and replace it with `replacement`.
    ///
    /// Returns the previous buffer (truncated to `len` nodes).
    /// Resets the length to 0. The caller must hold the batch write lock.
    ///
    /// This is O(1) — a pointer swap, not a copy.
    pub fn take_and_replace(&self, replacement: Vec<TransportNode>) -> Vec<TransportNode> {
        let len = self.len.load(Ordering::Acquire) as usize;
        // SAFETY: caller holds exclusive write lock; no concurrent readers
        // until the next seal.
        let nodes = unsafe { &mut *self.nodes.get() };
        let mut taken = std::mem::replace(nodes, replacement);
        taken.truncate(len);
        self.len.store(0, Ordering::Release);
        taken
    }
}

/// Pre-allocated pool of buffer pairs for zero-copy batch sealing.
///
/// The pool holds `capacity` pairs of `(Vec<u8>, Vec<TransportNode>)`.
/// On seal, the bridge takes a fresh pair from the pool and swaps it
/// into the arena/slab (O(1) pointer swap). When the `BatchSnapshot`
/// is dropped, the buffers return to the pool for reuse.
pub struct BufferPool {
    pairs: std::sync::Mutex<Vec<(Vec<u8>, Vec<TransportNode>)>>,
    slab_capacity: usize,
    arena_capacity: usize,
}

impl BufferPool {
    /// Create a pool with `count` pre-allocated buffer pairs.
    pub fn new(count: usize, slab_capacity: usize, arena_capacity: usize) -> Self {
        let mut pairs = Vec::with_capacity(count);
        for _ in 0..count {
            pairs.push((
                vec![0u8; slab_capacity],
                vec![TransportNode::default(); arena_capacity],
            ));
        }
        Self {
            pairs: std::sync::Mutex::new(pairs),
            slab_capacity,
            arena_capacity,
        }
    }

    /// Take a buffer pair from the pool, or allocate a fresh one if empty.
    pub fn take(&self) -> (Vec<u8>, Vec<TransportNode>) {
        self.pairs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_else(|| {
                (
                    vec![0u8; self.slab_capacity],
                    vec![TransportNode::default(); self.arena_capacity],
                )
            })
    }

    /// Return a buffer pair to the pool for reuse.
    ///
    /// Buffers are restored to full length without zeroing — the slab is
    /// write-before-read (request data is serialized into it via
    /// `copy_from_slice`), so stale bytes beyond the write offset are
    /// never read.  Skipping the zeroing saves ~136KB per batch cycle.
    pub fn return_pair(&self, mut slab: Vec<u8>, mut nodes: Vec<TransportNode>) {
        // SAFETY: Both Vecs were originally allocated at full capacity and
        // filled with initialized bytes. `take_and_replace` may have
        // truncated them, but the backing memory up to `capacity()` is
        // still initialized (truncate doesn't deallocate or uninitialize).
        // `set_len` restores the length so `DataSlab::write()` can index
        // into the full range.
        unsafe {
            slab.set_len(self.slab_capacity.min(slab.capacity()));
        }
        // SAFETY: TransportNode is Copy + has no Drop, and capacity was previously initialized.
        unsafe {
            nodes.set_len(self.arena_capacity.min(nodes.capacity()));
        }
        self.pairs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((slab, nodes));
    }
}

impl std::fmt::Debug for BufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.pairs.lock().map(|p| p.len()).unwrap_or(0);
        f.debug_struct("BufferPool")
            .field("available", &count)
            .field("slab_capacity", &self.slab_capacity)
            .field("arena_capacity", &self.arena_capacity)
            .finish()
    }
}

#[derive(Debug, Clone)]
enum InProcessPathQuery {
    Uri(http::uri::PathAndQuery),
    Bytes {
        path: bytes::Bytes,
        query: bytes::Bytes,
    },
}

/// Zero-copy in-process request payload backed directly by [`http::uri::PathAndQuery`] or [`bytes::Bytes`].
///
/// Used by embedded topologies to pass HTTP request components from Hyper into
/// Python workers without copying through a fixed [`DataSlab`] or acquiring a
/// batch writer mutex.
#[derive(Debug, Clone)]
pub struct InProcessRequest {
    pub node: TransportNode,
    path_query: InProcessPathQuery,
    pub headers_raw: bytes::Bytes,
    pub body: bytes::Bytes,
    pub path_params_raw: bytes::Bytes,
    peer_addr_raw: [u8; PEER_ADDR_V6_LEN],
    pub custom_method: bytes::Bytes,
}

impl InProcessRequest {
    /// Construct a zero-copy in-process request directly from Hyper's `PathAndQuery`.
    pub fn from_path_and_query(
        method_tag: u8,
        http_version_tag: u8,
        handler_id: u64,
        correlation_id: u64,
        path_and_query: http::uri::PathAndQuery,
        headers_raw: bytes::Bytes,
        body: bytes::Bytes,
        path_params_raw: bytes::Bytes,
    ) -> Self {
        let path_len = path_and_query.path().len().min(u32::MAX as usize) as u32;
        let query_len = path_and_query
            .query()
            .map_or(0, |q| q.len().min(u32::MAX as usize) as u32);
        Self {
            node: TransportNode {
                method_tag,
                http_version_tag,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: path_params_raw.len().min(u32::MAX as usize) as u32,
                handler_id,
                correlation_id,
                path_offset: 0,
                path_len,
                query_offset: 0,
                query_len,
                headers_offset: 0,
                headers_len: headers_raw.len().min(u32::MAX as usize) as u32,
                body_offset: 0,
                body_len: body.len().min(u32::MAX as usize) as u32,
                custom_method_len: 0,
                _reserved: [0; 7],
            },
            path_query: InProcessPathQuery::Uri(path_and_query),
            headers_raw,
            body,
            path_params_raw,
            peer_addr_raw: [0u8; PEER_ADDR_V6_LEN],
            custom_method: bytes::Bytes::new(),
        }
    }

    /// Construct a zero-copy in-process request entry from owned `Bytes` buffers.
    pub fn new(
        method_tag: u8,
        http_version_tag: u8,
        handler_id: u64,
        correlation_id: u64,
        path: bytes::Bytes,
        query: bytes::Bytes,
        headers_raw: bytes::Bytes,
        body: bytes::Bytes,
        path_params_raw: bytes::Bytes,
    ) -> Self {
        Self {
            node: TransportNode {
                method_tag,
                http_version_tag,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: path_params_raw.len().min(u32::MAX as usize) as u32,
                handler_id,
                correlation_id,
                path_offset: 0,
                path_len: path.len().min(u32::MAX as usize) as u32,
                query_offset: 0,
                query_len: query.len().min(u32::MAX as usize) as u32,
                headers_offset: 0,
                headers_len: headers_raw.len().min(u32::MAX as usize) as u32,
                body_offset: 0,
                body_len: body.len().min(u32::MAX as usize) as u32,
                custom_method_len: 0,
                _reserved: [0; 7],
            },
            path_query: InProcessPathQuery::Bytes { path, query },
            headers_raw,
            body,
            path_params_raw,
            peer_addr_raw: [0u8; PEER_ADDR_V6_LEN],
            custom_method: bytes::Bytes::new(),
        }
    }

    /// Attach a custom HTTP method, rejecting lengths above [`MAX_CUSTOM_METHOD_LEN`].
    pub fn try_with_custom_method(mut self, method: bytes::Bytes) -> Result<Self, TransportError> {
        if method.len() > MAX_CUSTOM_METHOD_LEN {
            return Err(TransportError::InvalidRequest(
                "custom method exceeds max length",
            ));
        }
        self.node.custom_method_len = method.len() as u8;
        self.custom_method = method;
        Ok(self)
    }

    /// Attach a custom HTTP method, clamping to [`MAX_CUSTOM_METHOD_LEN`].
    pub fn with_custom_method(mut self, method: bytes::Bytes) -> Self {
        let len = method.len().min(MAX_CUSTOM_METHOD_LEN);
        self.node.custom_method_len = len as u8;
        self.custom_method = method.slice(..len);
        self
    }

    /// Attach a peer socket address using the compact stack encoding (`0`, `6`, or `18` bytes).
    #[inline]
    pub fn with_peer_addr(mut self, peer_addr: Option<std::net::SocketAddr>) -> Self {
        let (buf, len) = encode_peer_addr(peer_addr);
        self.peer_addr_raw = buf;
        self.node.peer_addr_len = len;
        self
    }

    /// Return the encoded peer socket address bytes (`0`, `6`, or `18` bytes).
    #[inline]
    pub fn peer_addr_bytes(&self) -> &[u8] {
        let len = (self.node.peer_addr_len as usize).min(PEER_ADDR_V6_LEN);
        &self.peer_addr_raw[..len]
    }

    /// Decode the attached peer socket address, if present.
    #[inline]
    pub fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        decode_peer_addr(self.peer_addr_bytes())
    }

    /// Borrow request path bytes without copying.
    #[inline]
    pub fn path_bytes(&self) -> &[u8] {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.path().as_bytes(),
            InProcessPathQuery::Bytes { path, .. } => path.as_ref(),
        }
    }

    /// Borrow request path as `&str` (zero UTF-8 validation on `PathAndQuery`).
    #[inline]
    pub fn path_str(&self) -> &str {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.path(),
            InProcessPathQuery::Bytes { path, .. } => fast_utf8_str(path),
        }
    }

    /// Borrow non-empty request query bytes without copying.
    #[inline]
    pub fn query_bytes(&self) -> Option<&[u8]> {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.query().filter(|q| !q.is_empty()).map(str::as_bytes),
            InProcessPathQuery::Bytes { query, .. } => {
                if query.is_empty() {
                    None
                } else {
                    Some(query.as_ref())
                }
            }
        }
    }

    /// Borrow non-empty request query as `&str` (zero UTF-8 validation on `PathAndQuery`).
    #[inline]
    pub fn query_str(&self) -> Option<&str> {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.query().filter(|q| !q.is_empty()),
            InProcessPathQuery::Bytes { query, .. } => {
                if query.is_empty() {
                    None
                } else {
                    Some(fast_utf8_str(query))
                }
            }
        }
    }
}

enum ShmSlotHolder {
    Mpmc(MpmcSlotView),
    Spsc(SlotView),
    #[cfg(unix)]
    Overflow {
        region: crate::shm::ShmRegion,
        len: usize,
    },
}

impl ShmSlotHolder {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mpmc(view) => view.as_slice(),
            Self::Spsc(view) => view.as_slice(),
            #[cfg(unix)]
            Self::Overflow { region, len } => {
                // SAFETY: this process owns the unlinked one-shot overflow mapping with no concurrent writers.
                let slice = unsafe { region.as_slice() };
                slice.get(..*len).unwrap_or(slice)
            }
        }
    }
}

enum SnapshotBacking {
    Slab {
        slab: Vec<u8>,
        nodes: Vec<TransportNode>,
        pool: Option<std::sync::Arc<BufferPool>>,
        #[cfg(feature = "compression")]
        decompressed_slab: Option<Vec<u8>>,
    },
    InProcess {
        requests: Vec<InProcessRequest>,
    },
    ShmSlot {
        slot: ShmSlotHolder,
        node_count: usize,
        slab_start: usize,
        slab_len: usize,
    },
}

/// Immutable batch snapshot for zero-object request proxies.
///
/// Created by `poll_batch()` and shared via `Arc` across all
/// `Request` instances in a batch. Fields are read lazily from either a
/// contiguous slab, zero-copy [`InProcessRequest`] `Bytes` slices, or an
/// active shared-memory ring slot view.
///
/// When pool-backed, dropping the snapshot returns the buffers to the
/// pool for reuse (zero allocation on steady-state). When SHM-slot-backed,
/// dropping the snapshot releases the ring slot back to the shared-memory ring.
pub struct BatchSnapshot {
    backing: SnapshotBacking,
    /// Protocol flags for this batch (carries compression codec info).
    flags: u32,
}

impl std::fmt::Debug for BatchSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.backing {
            SnapshotBacking::Slab {
                slab, nodes, pool, ..
            } => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"slab")
                .field("slab_len", &slab.len())
                .field("nodes_len", &nodes.len())
                .field("pooled", &pool.is_some())
                .field("flags", &self.flags)
                .finish(),
            SnapshotBacking::InProcess { requests } => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"inprocess")
                .field("nodes_len", &requests.len())
                .field("flags", &self.flags)
                .finish(),
            SnapshotBacking::ShmSlot {
                node_count,
                slab_len,
                ..
            } => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"shm_slot")
                .field("slab_len", slab_len)
                .field("nodes_len", node_count)
                .field("flags", &self.flags)
                .finish(),
        }
    }
}

impl Drop for BatchSnapshot {
    fn drop(&mut self) {
        if let SnapshotBacking::Slab {
            slab, nodes, pool, ..
        } = &mut self.backing
            && let Some(pool) = pool.take()
        {
            let slab = std::mem::take(slab);
            let nodes = std::mem::take(nodes);
            pool.return_pair(slab, nodes);
        }
    }
}

impl BatchSnapshot {
    /// Create a new snapshot from slab data and transport nodes (no pool).
    pub fn new(slab: Vec<u8>, nodes: Vec<TransportNode>) -> Self {
        Self::new_with_flags(slab, nodes, 0)
    }

    /// Create a new snapshot with protocol flags (no pool).
    pub fn new_with_flags(slab: Vec<u8>, nodes: Vec<TransportNode>, flags: u32) -> Self {
        #[cfg(feature = "compression")]
        let decompressed_slab = Self::try_decompress_slab_opt(&slab, flags);
        Self {
            backing: SnapshotBacking::Slab {
                slab,
                nodes,
                pool: None,
                #[cfg(feature = "compression")]
                decompressed_slab,
            },
            flags,
        }
    }

    /// Create a pool-backed snapshot. Buffers return to the pool on drop.
    pub fn new_pooled(
        slab: Vec<u8>,
        nodes: Vec<TransportNode>,
        pool: std::sync::Arc<BufferPool>,
    ) -> Self {
        Self {
            backing: SnapshotBacking::Slab {
                slab,
                nodes,
                pool: Some(pool),
                #[cfg(feature = "compression")]
                decompressed_slab: None,
            },
            flags: 0,
        }
    }

    #[cfg(feature = "compression")]
    fn try_decompress_slab_opt(raw_slab: &[u8], flags: u32) -> Option<Vec<u8>> {
        if flags & crate::protocol::flags::COMPRESSED != 0 {
            let codec = crate::protocol::codec::CompressionCodec::from_flags(flags);
            crate::protocol::codec::decompress(raw_slab, codec).ok()
        } else {
            None
        }
    }

    /// Create a zero-copy snapshot directly from in-process `Bytes`-backed requests.
    pub fn from_inprocess(requests: Vec<InProcessRequest>) -> Self {
        Self {
            backing: SnapshotBacking::InProcess { requests },
            flags: 0,
        }
    }

    /// Create a zero-copy snapshot backed directly by an [`MpmcSlotView`].
    pub fn from_mpmc_slot(view: MpmcSlotView) -> Result<Arc<Self>, TransportError> {
        Self::from_shm_slot_holder_with_depth(ShmSlotHolder::Mpmc(view), 0)
    }

    /// Create a zero-copy snapshot backed directly by an SPSC [`SlotView`].
    pub fn from_spsc_slot(view: SlotView) -> Result<Arc<Self>, TransportError> {
        Self::from_shm_slot_holder_with_depth(ShmSlotHolder::Spsc(view), 0)
    }

    fn parse_overflow_header(
        raw: &[u8],
        depth: u8,
    ) -> Result<Option<(usize, String)>, TransportError> {
        let flags = u32::from_le_bytes(raw[0..4].try_into().unwrap());
        if flags != REQUEST_OVERFLOW_MAGIC {
            return Ok(None);
        }
        if depth >= 1 {
            return Err(TransportError::CorruptSegment(
                "nested SHM overflow envelope",
            ));
        }
        #[cfg(unix)]
        {
            let total_len = usize::try_from(u64::from_le_bytes(raw[4..12].try_into().unwrap()))
                .map_err(|_| TransportError::CorruptSegment("overflow length overflow"))?;
            let name_len = u32::from_le_bytes(raw[12..16].try_into().unwrap()) as usize;
            let expected_len =
                16usize
                    .checked_add(name_len)
                    .ok_or(TransportError::CorruptSegment(
                        "overflow header offset overflow",
                    ))?;
            if !(5..=128).contains(&name_len)
                || raw.len() != expected_len
                || !(raw[16..expected_len].starts_with(b"/vtb-")
                    || raw[16..expected_len].starts_with(b"/tmp/vtb-"))
            {
                return Err(TransportError::CorruptSegment("invalid overflow envelope"));
            }
            let name = std::str::from_utf8(&raw[16..expected_len])
                .map_err(|_| TransportError::CorruptSegment("invalid overflow region name"))?
                .to_owned();
            Ok(Some((total_len, name)))
        }
        #[cfg(not(unix))]
        {
            Err(TransportError::CorruptSegment(
                "overflow envelope unsupported",
            ))
        }
    }

    #[cfg(unix)]
    fn open_overflow_region(
        name: &str,
        total_len: usize,
    ) -> Result<crate::shm::ShmRegion, TransportError> {
        let region_res = crate::shm::ShmRegion::open_named(name, total_len);
        let _ = crate::shm::shm_unlink_named(name);
        let region = region_res.map_err(|err| match err {
            crate::shm::ShmError::InvalidSize => {
                TransportError::CorruptSegment("overflow region truncated")
            }
            _ => TransportError::CorruptSegment("failed to open overflow region"),
        })?;
        if total_len > region.len() {
            return Err(TransportError::CorruptSegment("overflow region truncated"));
        }
        Ok(region)
    }

    fn decompress_slab(raw_slab: &[u8], flags: u32) -> Result<Vec<u8>, TransportError> {
        #[cfg(feature = "compression")]
        {
            let codec = crate::protocol::codec::CompressionCodec::from_flags(flags);
            crate::protocol::codec::decompress(raw_slab, codec)
                .map_err(|_| TransportError::CorruptSegment("corrupt compressed slab"))
        }
        #[cfg(not(feature = "compression"))]
        {
            let _ = (raw_slab, flags);
            Err(TransportError::CorruptSegment(
                "compressed slab unsupported",
            ))
        }
    }

    fn from_shm_slot_holder_with_depth(
        slot: ShmSlotHolder,
        depth: u8,
    ) -> Result<Arc<Self>, TransportError> {
        let data = slot.as_slice();
        if data.len() < BATCH_HEADER_SIZE {
            return Err(TransportError::DeserializeFailed("too short"));
        }

        if let Some((total_len, name)) = Self::parse_overflow_header(data, depth)? {
            #[cfg(unix)]
            {
                drop(slot);
                let region = Self::open_overflow_region(&name, total_len)?;
                return Self::from_shm_slot_holder_with_depth(
                    ShmSlotHolder::Overflow {
                        region,
                        len: total_len,
                    },
                    depth + 1,
                );
            }
            #[cfg(not(unix))]
            {
                let _ = (total_len, name);
                return Err(TransportError::CorruptSegment(
                    "overflow envelope unsupported",
                ));
            }
        }

        let flags = u32::from_le_bytes(data[0..4].try_into().unwrap());
        let node_count = u32::from_le_bytes(data[4..8].try_into().unwrap()) as usize;
        let slab_len = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;

        let node_size = core::mem::size_of::<TransportNode>();
        let node_bytes = node_count
            .checked_mul(node_size)
            .ok_or(TransportError::DeserializeFailed("node_count overflow"))?;
        let slab_start = BATCH_HEADER_SIZE
            .checked_add(node_bytes)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        let expected = slab_start
            .checked_add(slab_len)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        if expected > data.len() {
            return Err(TransportError::DeserializeFailed("truncated"));
        }

        let nodes_ptr = data[BATCH_HEADER_SIZE..].as_ptr();
        if !(nodes_ptr as usize).is_multiple_of(core::mem::align_of::<TransportNode>()) {
            return Self::deserialize_from_with_depth(data, depth);
        }

        // SAFETY: alignment and bounds (`BATCH_HEADER_SIZE + node_bytes <= data.len()`) were
        // verified above, and `TransportNode` is `#[repr(C)]` with primitive integer fields only.
        let nodes =
            unsafe { core::slice::from_raw_parts(nodes_ptr.cast::<TransportNode>(), node_count) };

        if flags & crate::protocol::flags::COMPRESSED != 0 {
            let raw_slab = &data[slab_start..expected];
            let slab = Self::decompress_slab(raw_slab, flags)?;
            Self::validate_nodes(nodes, slab.len())?;
            return Ok(Arc::new(Self {
                backing: SnapshotBacking::Slab {
                    slab,
                    nodes: nodes.to_vec(),
                    pool: None,
                    #[cfg(feature = "compression")]
                    decompressed_slab: None,
                },
                flags,
            }));
        }

        Self::validate_nodes(nodes, slab_len)?;

        Ok(Arc::new(Self {
            backing: SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            },
            flags,
        }))
    }

    fn validate_nodes(nodes: &[TransportNode], slab_len: usize) -> Result<(), TransportError> {
        for node in nodes {
            let path_offset = node.path_offset as usize;
            let path_len = node.path_len as usize;
            let path_end = path_offset
                .checked_add(path_len)
                .ok_or(TransportError::CorruptSegment("path offset overflow"))?;
            if path_end > slab_len {
                return Err(TransportError::CorruptSegment("path out of bounds"));
            }

            let query_offset = node.query_offset as usize;
            let query_len = node.query_len as usize;
            let query_end = query_offset
                .checked_add(query_len)
                .ok_or(TransportError::CorruptSegment("query offset overflow"))?;
            if query_end > slab_len {
                return Err(TransportError::CorruptSegment("query out of bounds"));
            }

            let headers_offset = node.headers_offset as usize;
            let headers_len = node.headers_len as usize;
            let headers_end = headers_offset
                .checked_add(headers_len)
                .ok_or(TransportError::CorruptSegment("headers offset overflow"))?;
            if headers_end > slab_len {
                return Err(TransportError::CorruptSegment("headers out of bounds"));
            }

            let body_offset = node.body_offset as usize;
            let body_len = node.body_len as usize;
            let body_end = body_offset
                .checked_add(body_len)
                .ok_or(TransportError::CorruptSegment("body offset overflow"))?;
            if body_end > slab_len {
                return Err(TransportError::CorruptSegment("body out of bounds"));
            }

            let path_params_end = body_end.checked_add(node.path_params_len as usize).ok_or(
                TransportError::CorruptSegment("path params offset overflow"),
            )?;
            if path_params_end > slab_len {
                return Err(TransportError::CorruptSegment("path params out of bounds"));
            }

            if !matches!(
                node.peer_addr_len as usize,
                0 | PEER_ADDR_V4_LEN | PEER_ADDR_V6_LEN
            ) {
                return Err(TransportError::CorruptSegment("invalid peer addr length"));
            }
            let peer_addr_end = path_params_end
                .checked_add(node.peer_addr_len as usize)
                .ok_or(TransportError::CorruptSegment("peer addr offset overflow"))?;
            if peer_addr_end > slab_len {
                return Err(TransportError::CorruptSegment("peer addr out of bounds"));
            }

            let custom_method_len = usize::from(node.custom_method_len);
            if custom_method_len > MAX_CUSTOM_METHOD_LEN {
                return Err(TransportError::CorruptSegment(
                    "custom method exceeds max length",
                ));
            }
            let custom_method_end = peer_addr_end.checked_add(custom_method_len).ok_or(
                TransportError::CorruptSegment("custom method offset overflow"),
            )?;
            if custom_method_end > slab_len {
                return Err(TransportError::CorruptSegment(
                    "custom method out of bounds",
                ));
            }
        }
        Ok(())
    }

    #[inline]
    fn shm_nodes(slot: &ShmSlotHolder, node_count: usize) -> &[TransportNode] {
        let data = slot.as_slice();
        // SAFETY: `from_shm_slot_holder` verified `BATCH_HEADER_SIZE + node_count * size_of::<TransportNode>() <= data.len()`
        // and `align_of::<TransportNode>()` alignment; `slot` keeps the SHM mapping and slot lease alive.
        unsafe {
            core::slice::from_raw_parts(
                data[BATCH_HEADER_SIZE..].as_ptr().cast::<TransportNode>(),
                node_count,
            )
        }
    }

    /// Number of requests in this batch.
    pub fn len(&self) -> usize {
        match &self.backing {
            SnapshotBacking::Slab { nodes, .. } => nodes.len(),
            SnapshotBacking::InProcess { requests } => requests.len(),
            SnapshotBacking::ShmSlot { node_count, .. } => *node_count,
        }
    }

    /// Returns `true` if the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Protocol flags for this batch.
    pub fn flags(&self) -> u32 {
        self.flags
    }

    #[inline]
    fn slice_range(slab: &[u8], offset: u32, len: u32) -> Option<&[u8]> {
        if len == 0 {
            return None;
        }
        let start = offset as usize;
        let end = start.checked_add(len as usize)?;
        slab.get(start..end)
    }

    #[inline]
    fn shm_slab_slice(slot: &ShmSlotHolder, slab_start: usize, slab_len: usize) -> &[u8] {
        let Some(end) = slab_start.checked_add(slab_len) else {
            return b"";
        };
        slot.as_slice().get(slab_start..end).unwrap_or(b"")
    }

    /// Get the transport node at the given index.
    pub fn node(&self, index: usize) -> &TransportNode {
        match &self.backing {
            SnapshotBacking::Slab { nodes, .. } => &nodes[index],
            SnapshotBacking::InProcess { requests } => &requests[index].node,
            SnapshotBacking::ShmSlot {
                slot, node_count, ..
            } => &Self::shm_nodes(slot, *node_count)[index],
        }
    }

    /// Read path bytes for the request at `index`.
    pub fn path_bytes(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.path_offset, n.path_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => requests[index].path_bytes(),
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.path_offset, n.path_len).unwrap_or(b"")
            }
        }
    }

    /// Read path as a UTF-8 string.
    pub fn path(&self, index: usize) -> &str {
        match &self.backing {
            SnapshotBacking::InProcess { requests } => requests[index].path_str(),
            SnapshotBacking::Slab { .. } | SnapshotBacking::ShmSlot { .. } => {
                fast_utf8_str(self.path_bytes(index))
            }
        }
    }

    /// Read query bytes (None if no query string).
    pub fn query_bytes(&self, index: usize) -> Option<&[u8]> {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.query_offset, n.query_len)
            }
            SnapshotBacking::InProcess { requests } => requests[index].query_bytes(),
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.query_offset, n.query_len)
            }
        }
    }

    /// Read query as a UTF-8 string.
    pub fn query(&self, index: usize) -> Option<&str> {
        match &self.backing {
            SnapshotBacking::InProcess { requests } => requests[index].query_str(),
            SnapshotBacking::Slab { .. } | SnapshotBacking::ShmSlot { .. } => {
                self.query_bytes(index).map(fast_utf8_str)
            }
        }
    }

    /// Read raw encoded header bytes.
    pub fn headers_raw(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.headers_offset, n.headers_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => &requests[index].headers_raw,
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.headers_offset, n.headers_len).unwrap_or(b"")
            }
        }
    }

    /// Read body bytes.
    pub fn body(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.body_offset, n.body_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => &requests[index].body,
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.body_offset, n.body_len).unwrap_or(b"")
            }
        }
    }

    /// Read body as an owned [`bytes::Bytes`] buffer (`O(1)` clone for in-process snapshots).
    pub fn body_bytes_owned(&self, index: usize) -> bytes::Bytes {
        match &self.backing {
            SnapshotBacking::InProcess { requests } => requests[index].body.clone(),
            SnapshotBacking::Slab { .. } | SnapshotBacking::ShmSlot { .. } => {
                bytes::Bytes::copy_from_slice(self.body(index))
            }
        }
    }

    /// Read the router-matched path parameter bytes in [`encode_path_params`] format (empty when none matched).
    pub fn path_params_raw(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.path_params_offset(), n.path_params_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => &requests[index].path_params_raw,
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.path_params_offset(), n.path_params_len).unwrap_or(b"")
            }
        }
    }

    /// Decode the peer socket address for request `index`, if present.
    #[inline]
    pub fn peer_addr(&self, index: usize) -> Option<std::net::SocketAddr> {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                if n.peer_addr_len == 0 {
                    return None;
                }
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                let raw = Self::slice_range(s, n.peer_addr_offset(), n.peer_addr_len as u32)?;
                decode_peer_addr(raw)
            }
            SnapshotBacking::InProcess { requests } => requests[index].peer_addr(),
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                if n.peer_addr_len == 0 {
                    return None;
                }
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                let raw = Self::slice_range(s, n.peer_addr_offset(), n.peer_addr_len as u32)?;
                decode_peer_addr(raw)
            }
        }
    }

    /// Return the HTTP method name for request `index` without allocating.
    #[inline]
    pub fn method(&self, index: usize) -> &str {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                if n.method_tag != METHOD_TAG_CUSTOM {
                    return n.method_name();
                }
                if n.custom_method_len == 0 {
                    return "UNKNOWN";
                }
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.custom_method_offset(), u32::from(n.custom_method_len))
                    .and_then(|raw| std::str::from_utf8(raw).ok())
                    .filter(|m| !m.is_empty())
                    .unwrap_or("UNKNOWN")
            }
            SnapshotBacking::InProcess { requests } => {
                let req = &requests[index];
                if req.node.method_tag != METHOD_TAG_CUSTOM {
                    return req.node.method_name();
                }
                if req.custom_method.is_empty() {
                    return "UNKNOWN";
                }
                std::str::from_utf8(&req.custom_method).unwrap_or("UNKNOWN")
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                if n.method_tag != METHOD_TAG_CUSTOM {
                    return n.method_name();
                }
                if n.custom_method_len == 0 {
                    return "UNKNOWN";
                }
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.custom_method_offset(), u32::from(n.custom_method_len))
                    .and_then(|raw| std::str::from_utf8(raw).ok())
                    .filter(|m| !m.is_empty())
                    .unwrap_or("UNKNOWN")
            }
        }
    }

    /// Return the HTTP method name as a `'static` `Cow`, borrowing standard HTTP verbs without
    /// heap allocation and owning custom method names.
    #[inline]
    pub fn method_cow(&self, index: usize) -> std::borrow::Cow<'static, str> {
        let node = self.node(index);
        if node.method_tag != METHOD_TAG_CUSTOM {
            std::borrow::Cow::Borrowed(node.method_name())
        } else {
            std::borrow::Cow::Owned(self.method(index).to_owned())
        }
    }

    /// Compute the serialized size for ring slot allocation.
    ///
    /// Wire format: `[flags:u32][node_count:u32][slab_len:u32][pad:u32][nodes...][slab...]`
    pub fn serialized_size(&self) -> usize {
        match &self.backing {
            SnapshotBacking::Slab { slab, nodes, .. } => {
                let node_bytes = nodes.len() * core::mem::size_of::<TransportNode>();
                BATCH_HEADER_SIZE + node_bytes + slab.len()
            }
            SnapshotBacking::InProcess { requests } => {
                let node_bytes = requests.len() * core::mem::size_of::<TransportNode>();
                let slab_len: usize = requests
                    .iter()
                    .map(|r| {
                        r.path_bytes().len()
                            + r.query_bytes().map_or(0, <[u8]>::len)
                            + r.headers_raw.len()
                            + r.body.len()
                            + r.path_params_raw.len()
                            + r.node.peer_addr_len as usize
                            + r.custom_method.len().min(u8::MAX as usize)
                    })
                    .sum();
                BATCH_HEADER_SIZE + node_bytes + slab_len
            }
            SnapshotBacking::ShmSlot {
                slab_start,
                slab_len,
                ..
            } => *slab_start + *slab_len,
        }
    }

    /// Serialize this batch snapshot into a ring slot buffer.
    ///
    /// Returns the number of bytes written. The caller must ensure `slot`
    /// is at least `serialized_size()` bytes.
    ///
    /// # Panics
    /// Panics if the slot is too small.
    pub fn serialize_into(&self, slot: &mut [u8]) -> usize {
        let size = self.serialized_size();
        assert!(
            slot.len() >= size,
            "slot too small: {} < {}",
            slot.len(),
            size
        );

        match &self.backing {
            SnapshotBacking::Slab { slab, nodes, .. } => {
                let mut offset = 0;
                slot[offset..offset + 4].copy_from_slice(&self.flags.to_le_bytes());
                offset += 4;
                slot[offset..offset + 4].copy_from_slice(&(nodes.len() as u32).to_le_bytes());
                offset += 4;
                slot[offset..offset + 4].copy_from_slice(&(slab.len() as u32).to_le_bytes());
                offset += 4;
                slot[offset..offset + 4].copy_from_slice(&0u32.to_le_bytes());
                offset += 4;

                let node_bytes = nodes.len() * core::mem::size_of::<TransportNode>();
                if node_bytes > 0 {
                    // SAFETY: TransportNode is #[repr(C)], Copy, and contains only primitive types.
                    let src = nodes.as_ptr() as *const u8;
                    unsafe {
                        core::ptr::copy_nonoverlapping(
                            src,
                            slot[offset..].as_mut_ptr(),
                            node_bytes,
                        );
                    }
                    offset += node_bytes;
                }

                slot[offset..offset + slab.len()].copy_from_slice(slab);
                offset + slab.len()
            }
            SnapshotBacking::InProcess { requests } => {
                let mut writer = ShmBatchWriter::new(self.flags);
                writer.nodes.reserve(requests.len());
                writer.components.reserve(requests.len() * 4);
                for req in requests {
                    let path = req.path_bytes();
                    let query = req.query_bytes();
                    let mut node = req.node;
                    let custom_method_len = req.custom_method.len().min(u8::MAX as usize);
                    node.path_len = path.len() as u32;
                    node.query_len = query.map_or(0, <[u8]>::len) as u32;
                    node.headers_len = req.headers_raw.len() as u32;
                    node.body_len = req.body.len() as u32;
                    node.path_params_len = req.path_params_raw.len() as u32;
                    node.custom_method_len = custom_method_len as u8;
                    writer.nodes.push(node);
                    writer.components.push(path);
                    if let Some(q) = query {
                        writer.components.push(q);
                    }
                    writer.components.push(&req.headers_raw);
                    writer.components.push(&req.body);
                    if !req.path_params_raw.is_empty() {
                        writer.components.push(&req.path_params_raw);
                    }
                    let peer_bytes = req.peer_addr_bytes();
                    if !peer_bytes.is_empty() {
                        writer.components.push(peer_bytes);
                    }
                    if custom_method_len > 0 {
                        writer
                            .components
                            .push(&req.custom_method[..custom_method_len]);
                    }
                }
                writer.serialize_into(slot)
            }
            SnapshotBacking::ShmSlot { slot: shm_slot, .. } => {
                slot[..size].copy_from_slice(&shm_slot.as_slice()[..size]);
                size
            }
        }
    }

    /// Deserialize a batch snapshot from ring slot data.
    ///
    /// Copies nodes and slab from the slot into owned `Vec`s.
    pub fn deserialize_from(raw: &[u8]) -> Result<Arc<Self>, TransportError> {
        Self::deserialize_from_with_depth(raw, 0)
    }

    fn deserialize_from_with_depth(raw: &[u8], depth: u8) -> Result<Arc<Self>, TransportError> {
        if raw.len() < BATCH_HEADER_SIZE {
            return Err(TransportError::DeserializeFailed("too short"));
        }

        if let Some((total_len, name)) = Self::parse_overflow_header(raw, depth)? {
            #[cfg(unix)]
            {
                let region = Self::open_overflow_region(&name, total_len)?;
                // SAFETY: `open_overflow_region` verified `total_len <= region.len()` for this unlinked one-shot region.
                return Self::deserialize_from_with_depth(
                    unsafe { &region.as_slice()[..total_len] },
                    depth + 1,
                );
            }
            #[cfg(not(unix))]
            {
                let _ = (total_len, name);
                return Err(TransportError::CorruptSegment(
                    "overflow envelope unsupported",
                ));
            }
        }

        let flags = u32::from_le_bytes(raw[0..4].try_into().unwrap());
        let node_count = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
        let slab_len = u32::from_le_bytes(raw[8..12].try_into().unwrap()) as usize;
        // raw[12..16] is padding

        let node_size = core::mem::size_of::<TransportNode>();
        let node_bytes = node_count
            .checked_mul(node_size)
            .ok_or(TransportError::DeserializeFailed("node_count overflow"))?;
        let slab_offset = BATCH_HEADER_SIZE
            .checked_add(node_bytes)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        let expected = slab_offset
            .checked_add(slab_len)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        if expected > raw.len() {
            return Err(TransportError::DeserializeFailed("truncated"));
        }

        let mut nodes = vec![TransportNode::default(); node_count];
        if node_count > 0 {
            // SAFETY: TransportNode is #[repr(C)], all-primitive fields.
            // Source data was written by serialize_into with the same layout.
            let dst = nodes.as_mut_ptr() as *mut u8;
            unsafe {
                core::ptr::copy_nonoverlapping(raw[BATCH_HEADER_SIZE..].as_ptr(), dst, node_bytes);
            }
        }

        let raw_slab = &raw[slab_offset..expected];
        let slab = if flags & crate::protocol::flags::COMPRESSED != 0 {
            Self::decompress_slab(raw_slab, flags)?
        } else {
            raw_slab.to_vec()
        };

        Self::validate_nodes(&nodes, slab.len())?;

        Ok(Arc::new(Self {
            backing: SnapshotBacking::Slab {
                slab,
                nodes,
                pool: None,
                #[cfg(feature = "compression")]
                decompressed_slab: None,
            },
            flags,
        }))
    }
}

/// Fixed header size for batch snapshot wire format.
const BATCH_HEADER_SIZE: usize = 16; // flags(4) + node_count(4) + slab_len(4) + pad(4)
/// Magic marker (`"VQOV"`) for out-of-line SHM request batch overflow envelopes.
pub const REQUEST_OVERFLOW_MAGIC: u32 = 0x56_51_4F_56;

/// Helper for packing multiple request components into a single contiguous slab.
///
/// Per node, `components` holds the path, the query when `query_len > 0`, the headers,
/// the body, the path parameters when `path_params_len > 0`, the encoded peer socket
/// address when `peer_addr_len > 0`, and the custom HTTP method when `custom_method_len > 0`,
/// in that order.
pub struct ShmBatchWriter<'a> {
    pub nodes: Vec<TransportNode>,
    pub components: Vec<&'a [u8]>,
    pub flags: u32,
}

impl<'a> ShmBatchWriter<'a> {
    pub fn new(flags: u32) -> Self {
        Self {
            nodes: Vec::new(),
            components: Vec::new(),
            flags,
        }
    }

    pub fn serialized_size(&self) -> usize {
        let slab_len: usize = self.components.iter().map(|c| c.len()).sum();
        BATCH_HEADER_SIZE + self.nodes.len() * std::mem::size_of::<TransportNode>() + slab_len
    }

    /// Serialize this batch into `out` while retaining `nodes` and `components` heap allocations.
    pub fn serialize_into(&mut self, out: &mut [u8]) -> usize {
        let node_count = self.nodes.len() as u32;
        let slab_len: usize = self.components.iter().map(|c| c.len()).sum();

        let mut offset = 0;
        out[offset..offset + 4].copy_from_slice(&self.flags.to_le_bytes());
        offset += 4;
        out[offset..offset + 4].copy_from_slice(&node_count.to_le_bytes());
        offset += 4;
        out[offset..offset + 4].copy_from_slice(&(slab_len as u32).to_le_bytes());
        offset += 4;
        out[offset..offset + 4].fill(0); // padding
        offset += 4;

        // Pack nodes and resolve offsets
        let mut slab_offset = 0;
        for node in &mut self.nodes {
            node.path_offset = slab_offset as u32;
            slab_offset += node.path_len as usize;
            if node.query_len > 0 {
                node.query_offset = slab_offset as u32;
                slab_offset += node.query_len as usize;
            }
            node.headers_offset = slab_offset as u32;
            slab_offset += node.headers_len as usize;
            node.body_offset = slab_offset as u32;
            slab_offset += node.body_len as usize
                + node.path_params_len as usize
                + node.peer_addr_len as usize
                + node.custom_method_len as usize;
        }

        // SAFETY: `TransportNode` is `#[repr(C)]`, `Copy`, and contains only primitive integers.
        let nodes_bytes = unsafe {
            core::slice::from_raw_parts(
                self.nodes.as_ptr().cast::<u8>(),
                self.nodes.len() * std::mem::size_of::<TransportNode>(),
            )
        };
        out[offset..offset + nodes_bytes.len()].copy_from_slice(nodes_bytes);
        offset += nodes_bytes.len();

        for comp in &self.components {
            out[offset..offset + comp.len()].copy_from_slice(comp);
            offset += comp.len();
        }
        offset
    }

    /// Write an oversized batch into a named overflow SHM region while retaining scratch allocations.
    #[cfg(unix)]
    pub fn write_overflow_envelope(&mut self) -> Result<(String, Vec<u8>), crate::shm::ShmError> {
        let total_len = self.serialized_size();
        write_overflow_envelope_with(total_len, |buf| self.serialize_into(buf))
    }
}

#[cfg(unix)]
fn write_overflow_envelope_with(
    total_len: usize,
    serialize: impl FnOnce(&mut [u8]) -> usize,
) -> Result<(String, Vec<u8>), crate::shm::ShmError> {
    let (name, mut region) = crate::shm::ShmRegion::create_overflow_region("rq", total_len)?;
    // SAFETY: `region` was freshly created exclusively with at least `total_len` bytes.
    let written = serialize(unsafe { &mut region.as_mut_slice()[..total_len] });
    debug_assert_eq!(written, total_len);
    let name_bytes = name.as_bytes();
    let mut envelope = Vec::with_capacity(16 + name_bytes.len());
    envelope.extend_from_slice(&REQUEST_OVERFLOW_MAGIC.to_le_bytes());
    envelope.extend_from_slice(&(total_len as u64).to_le_bytes());
    envelope.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
    envelope.extend_from_slice(name_bytes);
    Ok((name, envelope))
}

impl BatchSnapshot {
    /// Write an oversized snapshot into a named overflow SHM region and return `(region_name, envelope)`.
    #[cfg(unix)]
    pub fn write_overflow_envelope(&self) -> Result<(String, Vec<u8>), crate::shm::ShmError> {
        let total_len = self.serialized_size();
        write_overflow_envelope_with(total_len, |buf| self.serialize_into(buf))
    }
}

/// Zero-allocation iterator over raw encoded headers.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn iter_raw_headers(data: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
    let mut pos = 0;
    std::iter::from_fn(move || {
        if pos >= data.len() {
            return None;
        }
        let name_len = data[pos] as usize;
        pos += 1;
        if pos + name_len > data.len() {
            pos = data.len();
            return None;
        }
        let name = &data[pos..pos + name_len];
        pos += name_len;

        if pos + 2 > data.len() {
            pos = data.len();
            return None;
        }
        let value_len = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if pos + value_len > data.len() {
            pos = data.len();
            return None;
        }
        let value = &data[pos..pos + value_len];
        pos += value_len;

        Some((name, value))
    })
}

/// Decode request text, treating malformed bytes as an empty field.
#[inline]
pub fn fast_utf8_str(bytes: &[u8]) -> &str {
    if bytes.is_ascii() {
        // SAFETY: Every ASCII byte is a complete one-byte UTF-8 code point.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    } else {
        std::str::from_utf8(bytes).unwrap_or("")
    }
}

/// Encoded size including the two length fields and wire limits.
#[inline]
pub fn compact_pair_len(name: &[u8], value: &[u8]) -> usize {
    3 + name.len().min(u8::MAX as usize) + value.len().min(u16::MAX as usize)
}

/// Append one `[name_len: u8][name][value_len: u16 LE][value]` pair in the compact header format.
///
/// Truncates `name` to `u8::MAX` bytes and `value` to `u16::MAX` bytes, the widest lengths the
/// format encodes.
#[inline]
pub fn push_compact_pair(buf: &mut Vec<u8>, name: &[u8], value: &[u8]) {
    let name_len = name.len().min(u8::MAX as usize);
    let value_len = value.len().min(u16::MAX as usize);
    buf.push(name_len as u8);
    buf.extend_from_slice(&name[..name_len]);
    buf.extend_from_slice(&(value_len as u16).to_le_bytes());
    buf.extend_from_slice(&value[..value_len]);
}

/// Encode headers into the compact binary format.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn encode_headers_compact<K: AsRef<[u8]>, V: AsRef<[u8]>>(headers: &[(K, V)]) -> Vec<u8> {
    if headers.is_empty() {
        return Vec::new();
    }
    let size: usize = headers
        .iter()
        .map(|(k, v)| compact_pair_len(k.as_ref(), v.as_ref()))
        .sum();
    let mut buf = Vec::with_capacity(size);
    for (name, value) in headers {
        push_compact_pair(&mut buf, name.as_ref(), value.as_ref());
    }
    buf
}

/// Encode router-matched path parameters in the compact header format.
///
/// Format per parameter: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`;
/// [`iter_raw_headers`] decodes it. Values stay percent-encoded as matched. Returns an
/// empty buffer, without allocating, when there are no parameters.
pub fn encode_path_params<'a>(
    params: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> bytes::Bytes {
    encode_path_params_vec(params).into()
}

fn encode_path_params_vec<'a>(params: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<u8> {
    let mut params = params.into_iter();
    let mut inline = [("", ""); 4];
    for i in 0..inline.len() {
        let Some(pair) = params.next() else {
            return encode_headers_compact(&inline[..i]);
        };
        inline[i] = pair;
    }
    let Some(next) = params.next() else {
        return encode_headers_compact(&inline);
    };
    let mut pairs = Vec::with_capacity(inline.len() + 1 + params.size_hint().0);
    pairs.extend(inline);
    pairs.push(next);
    pairs.extend(params);
    encode_headers_compact(&pairs)
}

/// Decode headers from the compact binary format.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn decode_headers_raw(data: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    iter_raw_headers(data)
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect()
}

// Compile-time layout assertions keeping `TransportNode` compact and 8-byte aligned.
const _: () = {
    assert!(std::mem::size_of::<TransportNode>() == 64);
    assert!(std::mem::align_of::<TransportNode>() == 8);
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_text_handles_non_ascii_and_invalid_bytes() {
        assert_eq!(fast_utf8_str(b"/health"), "/health");
        assert_eq!(fast_utf8_str("/東京".as_bytes()), "/東京");
        assert_eq!(fast_utf8_str(&[0xff]), "");
    }

    #[test]
    fn compact_params_reserve_only_the_encoded_size() {
        let name = "x".repeat(260);
        let value = "y".repeat(65540);
        for count in [0, 1, 3, 4, 5, 6] {
            let pairs = std::iter::repeat_n((name.as_str(), value.as_str()), count);
            let encoded = encode_path_params_vec(pairs);
            assert_eq!(encoded.len(), encoded.capacity());
            assert_eq!(encoded.len(), count * (3 + 255 + 65535));
            assert_eq!(iter_raw_headers(&encoded).count(), count);
        }
    }

    #[test]
    fn transport_node_layout_matches_ring_reader() {
        // Must match ring_reader.py _NODE_SIZE and _NODE_FMT
        assert_eq!(std::mem::size_of::<TransportNode>(), 64);
        assert_eq!(std::mem::align_of::<TransportNode>(), 8);

        // Verify field offsets via a zeroed node with known values
        let node = TransportNode {
            method_tag: 1,
            http_version_tag: 2,
            request_flags: 0,
            peer_addr_len: 0,
            path_params_len: 0,
            handler_id: 0x_DEAD_BEEF_CAFE_BABE,
            correlation_id: 0x_1234_5678_9ABC_DEF0,
            path_offset: 100,
            path_len: 200,
            query_offset: 300,
            query_len: 400,
            headers_offset: 500,
            headers_len: 600,
            body_offset: 700,
            body_len: 800,
            custom_method_len: 8,
            _reserved: [0; 7],
        };

        // SAFETY: `TransportNode` is a 64-byte `#[repr(C)]` struct of plain integer fields.
        let bytes: [u8; 64] = unsafe { std::mem::transmute::<TransportNode, [u8; 64]>(node) };

        // method_tag at offset 0
        assert_eq!(bytes[0], 1);
        // http_version_tag at offset 1
        assert_eq!(bytes[1], 2);
        // handler_id at offset 8 (LE)
        assert_eq!(
            u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            0x_DEAD_BEEF_CAFE_BABE
        );
        // correlation_id at offset 16
        assert_eq!(
            u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            0x_1234_5678_9ABC_DEF0
        );
        // path_offset at offset 24
        assert_eq!(u32::from_le_bytes(bytes[24..28].try_into().unwrap()), 100);
        // custom_method_len at offset 56
        assert_eq!(bytes[56], 8);
    }

    // --- DataSlab tests ---

    #[test]
    fn slab_write_and_snapshot() {
        let slab = DataSlab::new(1024);
        let (off, len) = slab.write(b"hello").unwrap();
        assert_eq!(off, 0);
        assert_eq!(len, 5);

        let snap = slab.snapshot();
        assert_eq!(&snap, b"hello");
    }

    #[test]
    fn slab_write_multiple() {
        let slab = DataSlab::new(1024);
        let (off1, _) = slab.write(b"hello").unwrap();
        let (off2, _) = slab.write(b"world").unwrap();
        assert_eq!(off1, 0);
        assert_eq!(off2, 5);

        let snap = slab.snapshot();
        assert_eq!(&snap, b"helloworld");
    }

    #[test]
    fn slab_full_returns_error() {
        let slab = DataSlab::new(4);
        slab.write(b"abc").unwrap();
        let err = slab.write(b"de").unwrap_err();
        assert!(matches!(err, TransportError::SlabFull(4)));
    }

    #[test]
    fn slab_reset_allows_reuse() {
        let slab = DataSlab::new(8);
        slab.write(b"12345678").unwrap();
        slab.reset();
        slab.write(b"abcd").unwrap();
        let snap = slab.snapshot();
        assert_eq!(&snap, b"abcd");
    }

    #[test]
    fn slab_empty_write_returns_zero() {
        let slab = DataSlab::new(8);
        let (off, len) = slab.write(b"").unwrap();
        assert_eq!(off, 0);
        assert_eq!(len, 0);
        assert_eq!(slab.used(), 0);
    }

    // --- TransportArena tests ---

    #[test]
    fn arena_push_and_snapshot() {
        let arena = TransportArena::new(4);
        let node = TransportNode {
            handler_id: 42,
            correlation_id: 1,
            path_len: 5,
            ..Default::default()
        };
        let idx = arena.push(node).unwrap();
        assert_eq!(idx, 0);
        assert_eq!(arena.len(), 1);

        let snap = arena.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].handler_id, 42);
    }

    #[test]
    fn arena_full_returns_error() {
        let arena = TransportArena::new(2);
        arena.push(TransportNode::default()).unwrap();
        arena.push(TransportNode::default()).unwrap();
        let err = arena.push(TransportNode::default()).unwrap_err();
        assert!(matches!(err, TransportError::ArenaFull(2)));
    }

    #[test]
    fn arena_reset_allows_reuse() {
        let arena = TransportArena::new(2);
        arena.push(TransportNode::default()).unwrap();
        arena.push(TransportNode::default()).unwrap();
        arena.reset();
        assert!(arena.is_empty());
        arena
            .push(TransportNode {
                handler_id: 99,
                ..Default::default()
            })
            .unwrap();
        let snap = arena.snapshot();
        assert_eq!(snap[0].handler_id, 99);
    }

    // --- TransportNode tests ---

    #[test]
    fn transport_node_method_names() {
        for (tag, name) in [
            (0, "GET"),
            (1, "POST"),
            (2, "PUT"),
            (3, "DELETE"),
            (4, "PATCH"),
            (5, "HEAD"),
            (6, "OPTIONS"),
            (7, "TRACE"),
            (8, "CONNECT"),
            (255, "UNKNOWN"),
        ] {
            let node = TransportNode {
                method_tag: tag,
                ..Default::default()
            };
            assert_eq!(node.method_name(), name);
        }
    }

    #[test]
    fn transport_node_http_versions() {
        for (tag, version) in [(0, "1.0"), (1, "1.1"), (2, "2"), (3, "3"), (255, "1.1")] {
            let node = TransportNode {
                http_version_tag: tag,
                ..Default::default()
            };
            assert_eq!(node.http_version(), version);
        }
    }

    // --- BatchSnapshot tests ---

    #[test]
    fn snapshot_accessors() {
        let mut slab = Vec::new();
        slab.extend_from_slice(b"/hello"); // 0..6
        slab.extend_from_slice(b"q=1"); // 6..9
        slab.extend_from_slice(b"raw-headers"); // 9..20
        slab.extend_from_slice(b"body data"); // 20..29

        let nodes = vec![TransportNode {
            method_tag: 0,
            http_version_tag: 1,
            request_flags: 0,
            peer_addr_len: 0,
            path_params_len: 0,
            handler_id: 42,
            correlation_id: 1,
            path_offset: 0,
            path_len: 6,
            query_offset: 6,
            query_len: 3,
            headers_offset: 9,
            headers_len: 11,
            body_offset: 20,
            body_len: 9,
            custom_method_len: 0,
            _reserved: [0; 7],
        }];

        let snapshot = BatchSnapshot::new(slab, nodes);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot.path(0), "/hello");
        assert_eq!(snapshot.query(0), Some("q=1"));
        assert_eq!(snapshot.headers_raw(0), b"raw-headers");
        assert_eq!(snapshot.body(0), b"body data");
        assert_eq!(snapshot.node(0).handler_id, 42);
        assert_eq!(snapshot.node(0).method_name(), "GET");
    }

    #[test]
    fn snapshot_empty_fields() {
        let nodes = vec![TransportNode::default()];
        let snapshot = BatchSnapshot::new(Vec::new(), nodes);
        assert_eq!(snapshot.path(0), "");
        assert_eq!(snapshot.query(0), None);
        assert_eq!(snapshot.headers_raw(0), &[] as &[u8]);
        assert_eq!(snapshot.body(0), &[] as &[u8]);
    }

    #[test]
    fn snapshot_multiple_nodes() {
        let mut slab = Vec::new();
        slab.extend_from_slice(b"/a"); // 0..2
        slab.extend_from_slice(b"/b"); // 2..4

        let nodes = vec![
            TransportNode {
                correlation_id: 1,
                path_offset: 0,
                path_len: 2,
                ..Default::default()
            },
            TransportNode {
                correlation_id: 2,
                path_offset: 2,
                path_len: 2,
                ..Default::default()
            },
        ];

        let snapshot = BatchSnapshot::new(slab, nodes);
        assert_eq!(snapshot.len(), 2);
        assert_eq!(snapshot.path(0), "/a");
        assert_eq!(snapshot.path(1), "/b");
    }

    // --- decode_headers_raw tests ---

    #[test]
    fn decode_empty_headers() {
        assert!(decode_headers_raw(&[]).is_empty());
    }

    #[test]
    fn decode_single_header() {
        let mut buf = Vec::new();
        let name = b"host";
        let value = b"localhost";
        buf.push(name.len() as u8);
        buf.extend_from_slice(name);
        buf.extend_from_slice(&(value.len() as u16).to_le_bytes());
        buf.extend_from_slice(value);

        let headers = decode_headers_raw(&buf);
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0], (b"host".to_vec(), b"localhost".to_vec()));
    }

    #[test]
    fn decode_multiple_headers() {
        let mut buf = Vec::new();
        for (name, value) in &[("host", "example.com"), ("content-type", "text/plain")] {
            buf.push(name.len() as u8);
            buf.extend_from_slice(name.as_bytes());
            buf.extend_from_slice(&(value.len() as u16).to_le_bytes());
            buf.extend_from_slice(value.as_bytes());
        }

        let headers = decode_headers_raw(&buf);
        assert_eq!(headers.len(), 2);
        assert_eq!(headers[0], (b"host".to_vec(), b"example.com".to_vec()));
        assert_eq!(
            headers[1],
            (b"content-type".to_vec(), b"text/plain".to_vec())
        );
    }

    #[test]
    fn decode_truncated_header_is_safe() {
        // Name length says 10 but only 3 bytes available
        let buf = vec![10u8, b'a', b'b', b'c'];
        let headers = decode_headers_raw(&buf);
        assert!(headers.is_empty());
    }

    #[test]
    fn batch_snapshot_serialize_empty() {
        let snap = BatchSnapshot::new(vec![], vec![]);
        assert_eq!(snap.serialized_size(), BATCH_HEADER_SIZE);

        let mut buf = vec![0u8; snap.serialized_size()];
        let written = snap.serialize_into(&mut buf);
        assert_eq!(written, BATCH_HEADER_SIZE);

        let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
        assert_eq!(deserialized.len(), 0);
        assert!(deserialized.is_empty());
    }

    #[test]
    fn batch_snapshot_serialize_single_node() {
        let slab = b"GET /hello HTTP/1.1\r\n".to_vec();
        let node = TransportNode {
            method_tag: 0,
            http_version_tag: 1,
            request_flags: 0,
            peer_addr_len: 0,
            path_params_len: 0,
            handler_id: 42,
            correlation_id: 99,
            path_offset: 4,
            path_len: 6,
            query_offset: 0,
            query_len: 0,
            headers_offset: 0,
            headers_len: 0,
            body_offset: 0,
            body_len: 0,
            custom_method_len: 0,
            _reserved: [0; 7],
        };

        let snap = BatchSnapshot::new(slab.clone(), vec![node]);
        let size = snap.serialized_size();
        assert_eq!(size, BATCH_HEADER_SIZE + 64 + slab.len());

        let mut buf = vec![0u8; size];
        snap.serialize_into(&mut buf);

        let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
        assert_eq!(deserialized.len(), 1);
        assert_eq!(deserialized.node(0).handler_id, 42);
        assert_eq!(deserialized.node(0).correlation_id, 99);
        assert_eq!(deserialized.node(0).method_tag, 0);
        assert_eq!(deserialized.node(0).path_offset, 4);
        assert_eq!(deserialized.node(0).path_len, 6);
        assert_eq!(deserialized.path(0), "/hello");
    }

    #[test]
    fn batch_snapshot_serialize_with_flags() {
        let snap = BatchSnapshot::new_with_flags(vec![0; 10], vec![], 0x41);
        let mut buf = vec![0u8; snap.serialized_size()];
        snap.serialize_into(&mut buf);

        let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
        assert_eq!(deserialized.flags(), 0x41);
    }

    #[test]
    fn batch_snapshot_serialize_multi_node() {
        let slab = vec![0u8; 256];
        let nodes: Vec<TransportNode> = (0..64)
            .map(|i| TransportNode {
                method_tag: 0,
                http_version_tag: 1,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: 0,
                handler_id: i as u64,
                correlation_id: i as u64 + 1000,
                path_offset: 0,
                path_len: 0,
                query_offset: 0,
                query_len: 0,
                headers_offset: 0,
                headers_len: 0,
                body_offset: 0,
                body_len: 0,
                custom_method_len: 0,
                _reserved: [0; 7],
            })
            .collect();

        let snap = BatchSnapshot::new(slab, nodes);
        assert_eq!(snap.len(), 64);

        let mut buf = vec![0u8; snap.serialized_size()];
        snap.serialize_into(&mut buf);

        let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
        assert_eq!(deserialized.len(), 64);
        for i in 0..64 {
            assert_eq!(deserialized.node(i).handler_id, i as u64);
            assert_eq!(deserialized.node(i).correlation_id, i as u64 + 1000);
        }
    }

    #[test]
    fn shm_batch_writer_places_path_params_after_each_body() {
        let params = encode_path_params([("tenant", "red"), ("id", "a%2Fb")]);
        let node = |params_len: usize, body: &[u8]| TransportNode {
            path_len: 4,
            headers_len: 0,
            body_len: body.len() as u32,
            path_params_len: params_len as u32,
            ..Default::default()
        };
        let mut writer = ShmBatchWriter {
            nodes: vec![node(params.len(), b"body"), node(0, b"xy")],
            components: vec![b"/one", b"body", &params, b"/two", b"xy"],
            flags: 0,
        };
        let mut wire = vec![0u8; writer.serialized_size()];
        writer.serialize_into(&mut wire);

        let snap = BatchSnapshot::deserialize_from(&wire).expect("deserialize");
        assert_eq!(size_of::<TransportNode>(), 64);
        assert_eq!(snap.body(0), b"body");
        assert_eq!(snap.path_params_raw(0), params.as_ref());
        assert_eq!(snap.path(1), "/two");
        assert_eq!(snap.body(1), b"xy");
        assert!(snap.path_params_raw(1).is_empty());
        let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(snap.path_params_raw(0)).collect();
        assert_eq!(
            decoded,
            vec![(&b"tenant"[..], &b"red"[..]), (&b"id"[..], &b"a%2Fb"[..])]
        );
    }

    #[test]
    fn path_params_past_the_slab_are_rejected() {
        let node = TransportNode {
            path_len: 2,
            body_offset: 2,
            body_len: 2,
            path_params_len: 1,
            ..Default::default()
        };
        assert!(matches!(
            BatchSnapshot::validate_nodes(&[node], 4),
            Err(TransportError::CorruptSegment("path params out of bounds"))
        ));
        assert!(BatchSnapshot::validate_nodes(&[node], 5).is_ok());
        assert!(encode_path_params(std::iter::empty()).is_empty());
    }

    #[test]
    fn batch_snapshot_deserialize_too_short() {
        let buf = vec![0u8; 8]; // less than BATCH_HEADER_SIZE
        assert!(BatchSnapshot::deserialize_from(&buf).is_err());
    }

    #[test]
    fn batch_snapshot_deserialize_truncated() {
        // Valid header claiming 10 nodes, but no node data
        let mut buf = vec![0u8; BATCH_HEADER_SIZE];
        buf[4..8].copy_from_slice(&10u32.to_le_bytes()); // node_count = 10
        assert!(BatchSnapshot::deserialize_from(&buf).is_err());
    }

    #[test]
    fn batch_snapshot_rejects_out_of_range_node_offsets() {
        let node = TransportNode {
            body_offset: 100,
            body_len: 50, // 100 + 50 = 150 > slab_len (10)
            ..Default::default()
        };
        let slab = vec![0u8; 10];
        let snap = BatchSnapshot::new(slab, vec![node]);
        let mut buf = vec![0u8; snap.serialized_size()];
        snap.serialize_into(&mut buf);

        let err =
            BatchSnapshot::deserialize_from(&buf).expect_err("should reject out of range offset");
        assert!(matches!(err, TransportError::CorruptSegment(_)));
    }

    #[cfg(unix)]
    fn build_overflow_envelope(name: &str, total_len: usize) -> Vec<u8> {
        let name_bytes = name.as_bytes();
        let mut envelope = Vec::with_capacity(16 + name_bytes.len());
        envelope.extend_from_slice(&REQUEST_OVERFLOW_MAGIC.to_le_bytes());
        envelope.extend_from_slice(&(total_len as u64).to_le_bytes());
        envelope.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
        envelope.extend_from_slice(name_bytes);
        envelope
    }

    #[cfg(unix)]
    #[test]
    fn batch_snapshot_rejects_nested_overflow_envelope() {
        let inner_env = build_overflow_envelope("/vtb-inner-fake", 64);
        let (outer_name, mut outer_region) =
            crate::shm::ShmRegion::create_overflow_region("rq-nested", inner_env.len())
                .expect("create outer overflow region");
        // SAFETY: `outer_region` was freshly created exclusively with at least `inner_env.len()` bytes.
        unsafe {
            outer_region.as_mut_slice()[..inner_env.len()].copy_from_slice(&inner_env);
        }
        let outer_env = build_overflow_envelope(&outer_name, inner_env.len());

        let err = BatchSnapshot::deserialize_from(&outer_env)
            .expect_err("nested overflow envelope must fail");
        assert!(matches!(err, TransportError::CorruptSegment(_)));
        let _ = crate::shm::shm_unlink_named(&outer_name);
    }

    #[cfg(unix)]
    #[test]
    fn batch_snapshot_rejects_truncated_overflow_region() {
        let (name, region) =
            crate::shm::ShmRegion::create_overflow_region("rq-trunc", 64).expect("create region");
        let oversize_len = region.len() + 4096;
        let envelope = build_overflow_envelope(&name, oversize_len);

        let err = BatchSnapshot::deserialize_from(&envelope)
            .expect_err("total_len > region.len() must fail");
        assert!(matches!(err, TransportError::CorruptSegment(_)));
        let _ = crate::shm::shm_unlink_named(&name);
    }

    #[cfg(feature = "compression")]
    #[test]
    fn batch_snapshot_rejects_corrupt_compressed_slab_and_oversized_node() {
        use crate::protocol::codec::{CompressionCodec, compress};

        let zstd_flags = CompressionCodec::Zstd.to_flags();
        let corrupt_buf = {
            let mut buf = vec![0u8; BATCH_HEADER_SIZE + 8];
            buf[0..4].copy_from_slice(&zstd_flags.to_le_bytes());
            buf[4..8].copy_from_slice(&0u32.to_le_bytes());
            buf[8..12].copy_from_slice(&8u32.to_le_bytes());
            buf[BATCH_HEADER_SIZE..].copy_from_slice(b"not-zstd");
            buf
        };
        let err =
            BatchSnapshot::deserialize_from(&corrupt_buf).expect_err("corrupt zstd slab must fail");
        assert!(matches!(err, TransportError::CorruptSegment(_)));

        let compressed = compress(b"short", CompressionCodec::Zstd);
        let overlong_node = TransportNode {
            path_offset: 0,
            path_len: 128,
            ..Default::default()
        };
        let node_size = core::mem::size_of::<TransportNode>();
        let mut bad_node_buf = vec![0u8; BATCH_HEADER_SIZE + node_size + compressed.len()];
        bad_node_buf[0..4].copy_from_slice(&zstd_flags.to_le_bytes());
        bad_node_buf[4..8].copy_from_slice(&1u32.to_le_bytes());
        bad_node_buf[8..12].copy_from_slice(&(compressed.len() as u32).to_le_bytes());
        // SAFETY: `overlong_node` is `#[repr(C)]` and `bad_node_buf` has `node_size` bytes reserved.
        unsafe {
            core::ptr::copy_nonoverlapping(
                (&raw const overlong_node).cast::<u8>(),
                bad_node_buf[BATCH_HEADER_SIZE..].as_mut_ptr(),
                node_size,
            );
        }
        bad_node_buf[BATCH_HEADER_SIZE + node_size..].copy_from_slice(&compressed);

        let err = BatchSnapshot::deserialize_from(&bad_node_buf)
            .expect_err("over-long node slice on compressed slab must fail");
        assert!(matches!(err, TransportError::CorruptSegment(_)));

        let layout = crate::buffer::RingLayout::new(4096, 4, crate::buffer::ChannelMode::Spsc);
        let region = std::sync::Arc::new(
            crate::shm::ShmRegion::create(layout.total_size).expect("create spsc shm"),
        );
        // SAFETY: `region` was freshly created with `layout.total_size` bytes for exclusive init.
        let ring = Arc::new(unsafe {
            crate::channel::SpscRing::initialize(region, layout, std::process::id(), 1)
                .expect("init spsc ring")
        });
        ring.try_send(&corrupt_buf, 0).expect("send corrupt buf");
        let view = ring.try_recv_view().expect("recv corrupt slot view");
        let slot_err = BatchSnapshot::from_spsc_slot(view)
            .expect_err("from_spsc_slot must reject corrupt compressed slab");
        assert!(matches!(slot_err, TransportError::CorruptSegment(_)));
    }

    #[test]
    fn snapshot_backing_accessors_never_panic_on_out_of_bounds_ranges() {
        let bad_node = TransportNode {
            path_offset: 5,
            path_len: 50,
            query_offset: u32::MAX,
            query_len: 10,
            headers_offset: 2,
            headers_len: 100,
            body_offset: 10,
            body_len: 1,
            ..Default::default()
        };
        let snap = BatchSnapshot::new(vec![b'a'; 4], vec![bad_node]);
        assert_eq!(snap.path_bytes(0), b"");
        assert_eq!(snap.query_bytes(0), None);
        assert_eq!(snap.headers_raw(0), b"");
        assert_eq!(snap.body(0), b"");
    }

    #[test]
    fn backend_parity_same_data() {
        use crate::transport::ring_pair::RingPairConfig;
        // Create a batch snapshot
        let slab = b"/api/users".to_vec();
        let node = TransportNode {
            method_tag: 0,
            http_version_tag: 1,
            request_flags: 0,
            peer_addr_len: 0,
            path_params_len: 0,
            handler_id: 7,
            correlation_id: 100,
            path_offset: 0,
            path_len: 10,
            query_offset: 0,
            query_len: 0,
            headers_offset: 0,
            headers_len: 0,
            body_offset: 0,
            body_len: 0,
            custom_method_len: 0,
            _reserved: [0; 7],
        };
        let snap = Arc::new(BatchSnapshot::new(slab, vec![node]));

        // InProcess path
        let (tx, rx) = crossbeam_channel::bounded(4);
        let transport_in = Transport::new_in_process(rx);
        tx.send(Arc::clone(&snap)).unwrap();
        let result_in = transport_in
            .poll_batch(Duration::from_millis(100))
            .expect("inprocess should receive");
        assert_eq!(result_in.len(), 1);
        assert_eq!(result_in.path(0), "/api/users");
        assert_eq!(result_in.node(0).handler_id, 7);

        // SharedMemory path
        let pair = crate::transport::ring_pair::RingPair::create(RingPairConfig::default())
            .expect("create pair");
        // Serialize into request ring
        let mut slot_buf = vec![0u8; snap.serialized_size()];
        snap.serialize_into(&mut slot_buf);
        pair.request_ring.try_send(&slot_buf, 0).expect("send");

        let transport_shm = Transport::new_shared_memory(Arc::new(pair));
        let result_shm = transport_shm
            .poll_batch(Duration::from_millis(100))
            .expect("shm should receive");

        // Verify parity
        assert_eq!(result_shm.len(), result_in.len());
        assert_eq!(result_shm.path(0), result_in.path(0));
        assert_eq!(result_shm.node(0).handler_id, result_in.node(0).handler_id);
        assert_eq!(
            result_shm.node(0).correlation_id,
            result_in.node(0).correlation_id
        );
    }

    #[test]
    fn batch_snapshot_stress_10k_round_trips() {
        use crate::transport::ring_pair::{RingPair, RingPairConfig};

        let pair = RingPair::create(RingPairConfig::default()).expect("create");

        for i in 0..10_000u64 {
            let slab = format!("/path/{i}").into_bytes();
            let path_len = slab.len() as u32;
            let node = TransportNode {
                method_tag: (i % 9) as u8,
                http_version_tag: 1,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: 0,
                handler_id: i,
                correlation_id: i + 1_000_000,
                path_offset: 0,
                path_len,
                query_offset: 0,
                query_len: 0,
                headers_offset: 0,
                headers_len: 0,
                body_offset: 0,
                body_len: 0,
                custom_method_len: 0,
                _reserved: [0; 7],
            };

            let snap = BatchSnapshot::new(slab, vec![node]);
            let mut buf = vec![0u8; snap.serialized_size()];
            snap.serialize_into(&mut buf);

            pair.request_ring.try_send(&buf, 0).expect("send");
            let mut recv_buf = vec![0u8; pair.request_ring.payload_capacity()];
            let len = pair.request_ring.try_recv(&mut recv_buf).expect("recv");

            let deserialized =
                BatchSnapshot::deserialize_from(&recv_buf[..len]).expect("deserialize");
            assert_eq!(deserialized.node(0).handler_id, i);
            assert_eq!(deserialized.node(0).correlation_id, i + 1_000_000);
            assert_eq!(deserialized.path(0), format!("/path/{i}"));
        }
    }

    #[test]
    fn inprocess_request_from_path_and_query_zero_copy_and_roundtrip() {
        let pq_full: http::uri::PathAndQuery = "/api/items?page=2&limit=10".parse().unwrap();
        let pq_empty_query: http::uri::PathAndQuery = "/?".parse().unwrap();
        let req_uri = InProcessRequest::from_path_and_query(
            0,
            1,
            7,
            101,
            pq_full,
            bytes::Bytes::new(),
            bytes::Bytes::from_static(b"hello"),
            bytes::Bytes::new(),
        );
        let req_empty_q = InProcessRequest::from_path_and_query(
            0,
            1,
            8,
            102,
            pq_empty_query,
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        );
        let req_bytes = InProcessRequest::new(
            1,
            1,
            9,
            103,
            bytes::Bytes::from_static(b"/legacy"),
            bytes::Bytes::from_static(b"k=v"),
            bytes::Bytes::new(),
            bytes::Bytes::from_static(b"payload"),
            bytes::Bytes::new(),
        );

        let snap = BatchSnapshot::from_inprocess(vec![req_uri, req_empty_q, req_bytes]);
        assert_eq!(snap.path(0), "/api/items");
        assert_eq!(snap.path_bytes(0), b"/api/items");
        assert_eq!(snap.query(0), Some("page=2&limit=10"));
        assert_eq!(snap.query_bytes(0), Some(&b"page=2&limit=10"[..]));

        assert_eq!(snap.path(1), "/");
        assert_eq!(snap.query(1), None);
        assert_eq!(snap.query_bytes(1), None);

        assert_eq!(snap.path(2), "/legacy");
        assert_eq!(snap.query(2), Some("k=v"));

        let mut wire = vec![0u8; snap.serialized_size()];
        let written = snap.serialize_into(&mut wire);
        assert_eq!(written, wire.len());
        let decoded = BatchSnapshot::deserialize_from(&wire).expect("deserialize roundtrip");
        assert_eq!(decoded.len(), 3);
        assert_eq!(decoded.path(0), "/api/items");
        assert_eq!(decoded.query(0), Some("page=2&limit=10"));
        assert_eq!(decoded.body(0), b"hello");
        assert_eq!(decoded.path(1), "/");
        assert_eq!(decoded.query(1), None);
        assert_eq!(decoded.path(2), "/legacy");
        assert_eq!(decoded.query(2), Some("k=v"));
        assert_eq!(decoded.body(2), b"payload");
    }

    #[test]
    fn peer_addr_roundtrip_and_validation() {
        let v4: std::net::SocketAddr = "203.0.113.42:54321".parse().unwrap();
        let v6: std::net::SocketAddr = "[2001:db8::7]:44321".parse().unwrap();
        let r_v4 = InProcessRequest::new(
            0,
            1,
            1,
            10,
            bytes::Bytes::from_static(b"/v4"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::from_static(b"ok"),
            bytes::Bytes::from_static(b"\x01\x00"),
        )
        .with_peer_addr(Some(v4));
        let r_v6 = InProcessRequest::new(
            0,
            2,
            2,
            11,
            bytes::Bytes::from_static(b"/v6"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        )
        .with_peer_addr(Some(v6));
        let r_none = InProcessRequest::new(
            0,
            1,
            3,
            12,
            bytes::Bytes::from_static(b"/none"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        );

        let snap = BatchSnapshot::from_inprocess(vec![r_v4, r_v6, r_none]);
        assert_eq!(snap.peer_addr(0), Some(v4));
        assert_eq!(snap.peer_addr(1), Some(v6));
        assert_eq!(snap.peer_addr(2), None);

        let mut wire = vec![0u8; snap.serialized_size()];
        let written = snap.serialize_into(&mut wire);
        assert_eq!(written, wire.len());
        let decoded = BatchSnapshot::deserialize_from(&wire).expect("roundtrip");
        assert_eq!(decoded.peer_addr(0), Some(v4));
        assert_eq!(decoded.path_params_raw(0), b"\x01\x00");
        assert_eq!(decoded.peer_addr(1), Some(v6));
        assert_eq!(decoded.peer_addr(2), None);

        let bad_node = TransportNode {
            peer_addr_len: 7,
            ..Default::default()
        };
        assert!(BatchSnapshot::validate_nodes(&[bad_node], 64).is_err());

        let oob_node = TransportNode {
            peer_addr_len: PEER_ADDR_V4_LEN as u8,
            ..Default::default()
        };
        assert!(BatchSnapshot::validate_nodes(&[oob_node], 4).is_err());
    }

    #[test]
    fn custom_method_tags_roundtrip_and_validation() {
        use std::borrow::Cow;

        for (name, expected_tag) in [
            ("GET", 0),
            ("get", 0),
            ("POST", 1),
            ("PUT", 2),
            ("DELETE", 3),
            ("PATCH", 4),
            ("HEAD", 5),
            ("OPTIONS", 6),
            ("TRACE", 7),
            ("trace", 7),
            ("CONNECT", 8),
            ("connect", 8),
            ("PROPFIND", METHOD_TAG_CUSTOM),
            ("MKCOL", METHOD_TAG_CUSTOM),
            ("PURGE", METHOD_TAG_CUSTOM),
        ] {
            assert_eq!(method_tag_from_str(name), expected_tag);
        }

        let peer: std::net::SocketAddr = "198.51.100.7:8080".parse().unwrap();
        let reqs = vec![
            InProcessRequest::new(
                method_tag_from_str("GET"),
                1,
                1,
                10,
                bytes::Bytes::from_static(b"/get"),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
            ),
            InProcessRequest::new(
                method_tag_from_str("TRACE"),
                1,
                2,
                11,
                bytes::Bytes::from_static(b"/trace"),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
            ),
            InProcessRequest::new(
                method_tag_from_str("CONNECT"),
                1,
                3,
                12,
                bytes::Bytes::from_static(b"/connect"),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
            ),
            InProcessRequest::new(
                method_tag_from_str("PROPFIND"),
                1,
                4,
                13,
                bytes::Bytes::from_static(b"/dav"),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::from_static(b"<xml/>"),
                encode_path_params([("dir", "docs")]),
            )
            .with_peer_addr(Some(peer))
            .try_with_custom_method(bytes::Bytes::from_static(b"PROPFIND"))
            .expect("valid custom method"),
            InProcessRequest::new(
                method_tag_from_str("MKCOL"),
                1,
                5,
                14,
                bytes::Bytes::from_static(b"/dav/new"),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
            )
            .with_custom_method(bytes::Bytes::from_static(b"MKCOL")),
            InProcessRequest::new(
                method_tag_from_str("PURGE"),
                1,
                6,
                15,
                bytes::Bytes::from_static(b"/cache"),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
                bytes::Bytes::new(),
            )
            .try_with_custom_method(bytes::Bytes::from_static(b"PURGE"))
            .expect("valid custom method"),
        ];

        let assert_methods = |snap: &BatchSnapshot| {
            let expected = [
                ("GET", false),
                ("TRACE", false),
                ("CONNECT", false),
                ("PROPFIND", true),
                ("MKCOL", true),
                ("PURGE", true),
            ];
            for (idx, (want, is_owned)) in expected.iter().enumerate() {
                assert_eq!(snap.method(idx), *want);
                let cow = snap.method_cow(idx);
                assert_eq!(cow.as_ref(), *want);
                if *is_owned {
                    assert!(matches!(cow, Cow::Owned(_)));
                } else {
                    assert!(matches!(cow, Cow::Borrowed(_)));
                }
            }
            assert_eq!(snap.peer_addr(3), Some(peer));
        };

        let inproc = BatchSnapshot::from_inprocess(reqs);
        assert_methods(&inproc);

        let mut wire = vec![0u8; inproc.serialized_size()];
        let written = inproc.serialize_into(&mut wire);
        assert_eq!(written, wire.len());
        let slab_snap = BatchSnapshot::deserialize_from(&wire).expect("slab deserialize");
        assert_methods(&slab_snap);

        let layout = crate::buffer::RingLayout::new(4096, 4, crate::buffer::ChannelMode::Spsc);
        let region =
            Arc::new(crate::shm::ShmRegion::create(layout.total_size).expect("create spsc shm"));
        // SAFETY: `region` was freshly created with `layout.total_size` bytes for exclusive init.
        let ring = Arc::new(unsafe {
            crate::channel::SpscRing::initialize(region, layout, std::process::id(), 1)
                .expect("init spsc ring")
        });
        ring.try_send(&wire, 0).expect("send to spsc");
        let view = ring.try_recv_view().expect("recv spsc view");
        let shm_snap = BatchSnapshot::from_spsc_slot(view).expect("shm snapshot");
        assert_methods(&shm_snap);

        let too_long = bytes::Bytes::from(vec![b'X'; MAX_CUSTOM_METHOD_LEN + 1]);
        let err = InProcessRequest::new(
            METHOD_TAG_CUSTOM,
            1,
            1,
            1,
            bytes::Bytes::from_static(b"/"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        )
        .try_with_custom_method(too_long.clone())
        .expect_err("must reject custom method > 64 bytes");
        assert!(matches!(
            err,
            TransportError::InvalidRequest("custom method exceeds max length")
        ));

        let clamped = InProcessRequest::new(
            METHOD_TAG_CUSTOM,
            1,
            1,
            1,
            bytes::Bytes::from_static(b"/"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        )
        .with_custom_method(too_long);
        assert_eq!(clamped.custom_method.len(), MAX_CUSTOM_METHOD_LEN);
        assert_eq!(
            clamped.node.custom_method_len as usize,
            MAX_CUSTOM_METHOD_LEN
        );

        let overlong_node = TransportNode {
            method_tag: METHOD_TAG_CUSTOM,
            custom_method_len: (MAX_CUSTOM_METHOD_LEN + 1) as u8,
            ..Default::default()
        };
        assert!(matches!(
            BatchSnapshot::validate_nodes(&[overlong_node], 128),
            Err(TransportError::CorruptSegment(
                "custom method exceeds max length"
            ))
        ));

        let oob_node = TransportNode {
            method_tag: METHOD_TAG_CUSTOM,
            body_offset: 0,
            body_len: 4,
            peer_addr_len: PEER_ADDR_V4_LEN as u8,
            custom_method_len: 8,
            ..Default::default()
        };
        assert!(matches!(
            BatchSnapshot::validate_nodes(&[oob_node], 12),
            Err(TransportError::CorruptSegment(
                "custom method out of bounds"
            ))
        ));
    }
}
