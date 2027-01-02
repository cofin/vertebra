mod headers;
mod node;
pub mod ring_pair;
mod snapshot;

pub use headers::{
    compact_pair_len, decode_headers_raw, encode_headers_compact, encode_headers_compact_iter,
    encode_path_params, fast_utf8_str, iter_raw_headers, push_compact_pair,
};
pub use node::{
    InProcessRequest, MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, NODE_FLAG_TLS, PEER_ADDR_V4_LEN,
    PEER_ADDR_V6_LEN, TransportNode, decode_peer_addr, encode_peer_addr, method_tag_from_str,
    node_request_flags,
};
pub use snapshot::{BatchSnapshot, REQUEST_OVERFLOW_MAGIC, ShmBatchWriter};

use std::sync::Arc;
use std::time::Duration;

use self::ring_pair::{ResponseData, RingPair, RingPairError};
use crate::channel::ChannelError;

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
        RingPairError::Shm(err) if err.is_permission_error() => TransportError::ShmPermissionDenied,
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

    /// Send a zero-copy `FLAG_FINAL | FLAG_ARROW_SHM_REF` descriptor frame through shared memory.
    pub fn send_arrow_shm_ref(
        &self,
        correlation_id: u64,
        status: u16,
        headers_raw: &[u8],
        shm_ref: &crate::ipc::ArrowShmRefFrame,
    ) -> Result<(), TransportError> {
        let encoded = crate::ipc::encode_arrow_shm_ref(shm_ref)
            .map_err(|_| TransportError::InvalidRequest("invalid ArrowShmRefFrame"))?;
        match &self.backend {
            Backend::InProcess(_) => Ok(()),
            Backend::SharedMemory(ring_pair) => {
                let flags = crate::ipc::FLAG_FINAL | crate::ipc::FLAG_ARROW_SHM_REF;
                match ring_pair.response_rings.send_response_with_flags(
                    correlation_id,
                    status,
                    flags,
                    headers_raw,
                    &encoded,
                ) {
                    Ok(()) => Ok(()),
                    Err(RingPairError::Channel(ChannelError::Full)) => {
                        let _ = ring_pair.response_notifier.notify();
                        ring_pair
                            .response_rings
                            .send_response_with_flags_blocking(
                                correlation_id,
                                status,
                                flags,
                                headers_raw,
                                &encoded,
                            )
                            .map_err(map_ring_pair_error)
                    }
                    Err(err) => Err(map_ring_pair_error(err)),
                }
            }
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
    #[error("empty request batch")]
    EmptyBatch,
    #[error("transport channel disconnected")]
    Disconnected,
    #[error("ring full")]
    RingFull,
    #[error("response too large")]
    ResponseTooLarge,
    #[error("shared-memory permission denied")]
    ShmPermissionDenied,
    #[error("batch deserialization failed: {0}")]
    DeserializeFailed(&'static str),
    #[error("corrupt transport segment: {0}")]
    CorruptSegment(&'static str),
    #[error("invalid request: {0}")]
    InvalidRequest(&'static str),
}

#[cfg(test)]
mod tests;
