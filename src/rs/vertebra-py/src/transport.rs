//! Vectorized batch FFI API and response submission.
//!
//! Connects Python workers to either:
//! - `BatchBridge` (in-process mode, default)
//! - `Transport::SharedMemory` (SHM mode, for forked workers)
//!
//! The transport mode is selected by the `mode` parameter of `init_transport()`.

mod capture;
pub use capture::TestResponseSink;

use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyList, PyTuple};

use vertebra_core::bridge::{BatchBridge, BridgeResponse, ResponseStreamFrame, StreamDelivery};
use vertebra_core::buffer::{ChannelMode, RingLayout};
use vertebra_core::ipc::{
    FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
};
use vertebra_core::tiered_ring::TieredRingConfig;
use vertebra_core::transport::ring_pair::RESPONSE_HEADER_SIZE;
use vertebra_core::transport::{Backend, Transport, TransportError, encode_headers_compact};

use crate::asgi::{FlushedProtocolResponse, PreparedRawBody, encode_py_headers_into};
use crate::request::RequestBatch;
use crate::response::Response;

/// Global SHM transport, set once by `init_transport(mode="shm")`.
static SHM_TRANSPORT: OnceLock<Transport> = OnceLock::new();
/// Serializes multi-thread producer writes to the single-producer SHM response rings.
#[derive(Default)]
struct ShmResponseLock {
    state: Mutex<ShmLockState>,
    cv: Condvar,
}

#[derive(Default)]
struct ShmLockState {
    locked: bool,
    waiters: usize,
}

static SHM_RESPONSE_LOCK: ShmResponseLock = ShmResponseLock {
    state: Mutex::new(ShmLockState {
        locked: false,
        waiters: 0,
    }),
    cv: Condvar::new(),
};
const DEFAULT_INPROCESS_SLAB_CAPACITY: usize = 4096 * 64;
const DEFAULT_INPROCESS_ARENA_CAPACITY: usize = 64;
const DEFAULT_INPROCESS_CHANNEL_DEPTH: usize = 4;

struct ShmResponseGuard<'a>(&'a ShmResponseLock);

impl Drop for ShmResponseGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.locked = false;
        let should_notify = state.waiters != 0;
        drop(state);
        if should_notify {
            self.0.cv.notify_one();
        }
    }
}

impl ShmResponseLock {
    #[inline]
    fn acquire(&self, py: Python<'_>) -> ShmResponseGuard<'_> {
        if let Ok(mut state) = self.state.try_lock()
            && !state.locked
        {
            state.locked = true;
            return ShmResponseGuard(self);
        }
        py.detach(|| self.acquire_detached())
    }

    #[inline]
    fn acquire_detached(&self) -> ShmResponseGuard<'_> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.locked {
            state.waiters += 1;
            state = self
                .cv
                .wait_while(state, |state| state.locked)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.waiters -= 1;
        }
        state.locked = true;
        ShmResponseGuard(self)
    }
}

/// Report whether `init_transport(mode="shm")` installed the SHM ring transport in this process.
#[inline]
pub(crate) fn shm_transport_initialized() -> bool {
    SHM_TRANSPORT.get().is_some()
}

/// Initialize the transport channel. Called once during worker startup.
///
/// # Modes
/// - `mode="inprocess"` (default): Uses the in-process `BatchBridge` (crossbeam channels).
/// - `mode="shm"`: Reads `VERTEBRA_*` env vars to reconstruct a `RingPair`
///   from inherited file descriptors. Used by forked worker processes.
#[pyfunction]
#[pyo3(name = "init_transport", signature = (mode="inprocess"))]
pub fn init_transport(mode: &str) -> PyResult<()> {
    match mode {
        "shm" => {
            #[cfg(unix)]
            {
                use std::sync::Arc;
                use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

                let config = RingPairConfig::default();
                let ring_pair = RingPair::from_env(config).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "failed to init SHM transport: {e}"
                    ))
                })?;

                let transport = Transport::new_shared_memory(Arc::new(ring_pair));
                SHM_TRANSPORT.set(transport).map_err(|_| {
                    pyo3::exceptions::PyRuntimeError::new_err("SHM transport already initialized")
                })?;

                Ok(())
            }
            #[cfg(not(unix))]
            {
                Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "SHM transport is not supported on this platform",
                ))
            }
        }
        _ => {
            match BatchBridge::init(
                DEFAULT_INPROCESS_ARENA_CAPACITY,
                DEFAULT_INPROCESS_SLAB_CAPACITY,
                DEFAULT_INPROCESS_CHANNEL_DEPTH,
                1,
            ) {
                Ok(()) => Ok(()),
                Err("bridge already initialized") => Ok(()),
                Err(e) => Err(pyo3::exceptions::PyRuntimeError::new_err(e.to_string())),
            }
        }
    }
}

/// Fetch the next batch of requests as a vectorized object. GIL released.
#[pyfunction]
#[pyo3(name = "get_batch", signature = (timeout_ms=100))]
pub fn get_batch(py: Python<'_>, timeout_ms: u64) -> PyResult<Option<RequestBatch>> {
    // SHM path: poll from SPSC ring
    if let Some(transport) = SHM_TRANSPORT.get() {
        if let Some(s) = transport.poll_batch_async() {
            return Ok(Some(RequestBatch::new(s)));
        }
        let snapshot = py.detach(|| transport.poll_batch(Duration::from_millis(timeout_ms)));
        return Ok(snapshot.map(RequestBatch::new));
    }

    // In-process path: poll from BatchBridge
    let bridge = BatchBridge::get().ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err(
            "transport not initialized; call init_transport() first",
        )
    })?;

    if let Some(s) = bridge.try_poll_batch() {
        return Ok(Some(RequestBatch::new(s)));
    }

    let snapshot = py.detach(|| bridge.poll_batch(Duration::from_millis(timeout_ms)));
    Ok(snapshot.map(RequestBatch::new))
}

/// Get the request notification FD for asyncio `loop.add_reader()`.
///
/// Available in SHM mode and single-consumer Embedded mode. Returns -1 otherwise.
#[pyfunction]
#[pyo3(name = "get_request_notify_fd")]
pub fn get_request_notify_fd() -> i32 {
    #[cfg(unix)]
    {
        if let Some(transport) = SHM_TRANSPORT.get()
            && let vertebra_core::transport::Backend::SharedMemory(rp) = transport.backend()
        {
            return rp.request_notifier.as_raw_fd();
        }
        if let Some(bridge) = BatchBridge::get() {
            return bridge.request_notify_fd();
        }
    }
    -1
}

#[pyfunction]
#[pyo3(name = "clear_request_notification")]
pub fn clear_request_notification() -> PyResult<()> {
    if let Some(transport) = SHM_TRANSPORT.get() {
        transport
            .clear_request()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("clear failed: {e}")))?;
        return Ok(());
    }
    if let Some(bridge) = BatchBridge::get() {
        bridge
            .clear_request_notification()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("clear failed: {e}")))?;
    }
    Ok(())
}

#[pyfunction]
#[pyo3(name = "try_get_batch")]
pub fn try_get_batch() -> PyResult<Option<RequestBatch>> {
    if let Some(transport) = SHM_TRANSPORT.get() {
        let snapshot = transport.poll_batch_async();
        return Ok(snapshot.map(RequestBatch::new));
    }
    if let Some(bridge) = BatchBridge::get() {
        let snapshot = bridge.try_poll_batch();
        return Ok(snapshot.map(RequestBatch::new));
    }
    Ok(None)
}

/// Arm Dekker sleep on the request queue (`true` when empty and safe to park).
#[pyfunction]
#[pyo3(name = "prepare_request_sleep")]
pub fn prepare_request_sleep() -> bool {
    if let Some(transport) = SHM_TRANSPORT.get() {
        return transport.prepare_request_sleep();
    }
    if let Some(bridge) = BatchBridge::get() {
        return bridge.prepare_request_sleep();
    }
    false
}

/// Cancel Dekker sleep on the request queue.
#[pyfunction]
#[pyo3(name = "cancel_request_sleep")]
pub fn cancel_request_sleep() {
    if let Some(transport) = SHM_TRANSPORT.get() {
        transport.cancel_request_sleep();
        return;
    }
    if let Some(bridge) = BatchBridge::get() {
        bridge.cancel_request_sleep();
    }
}

pub(crate) const ZERO_COPY_BYTES_THRESHOLD: usize = 4096;

#[inline]
pub(crate) fn extract_pybytes_into_bytes(obj: &Bound<'_, PyBytes>) -> Bytes {
    if obj.as_bytes().len() >= ZERO_COPY_BYTES_THRESHOLD {
        Bytes::from_owner(pyo3::pybacked::PyBackedBytes::from(obj.clone()))
    } else {
        Bytes::copy_from_slice(obj.as_bytes())
    }
}

const INLINE_SUBMIT_THRESHOLD: usize = 65_536;

#[inline]
pub(crate) fn with_buffer_slice<R>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    if let Ok(py_bytes) = obj.cast::<PyBytes>() {
        return f(py_bytes.as_bytes());
    }
    f(&crate::response::extract_byte_buffer(py, obj)?)
}

#[inline]
fn map_shm_submit_err((is_notify, err): (bool, TransportError)) -> PyErr {
    if is_notify {
        PyRuntimeError::new_err(format!("failed to notify supervisor: {err}"))
    } else {
        PyRuntimeError::new_err(format!("failed to send response: {err}"))
    }
}

#[inline]
fn send_shm_response_inline_or_detached(
    py: Python<'_>,
    transport: &Transport,
    pending_notification: &mut bool,
    request_id: u64,
    status: u16,
    headers_raw: &[u8],
    body: &[u8],
) -> Result<(), (bool, TransportError)> {
    let payload_len = headers_raw.len().saturating_add(body.len());
    if payload_len <= INLINE_SUBMIT_THRESHOLD {
        match transport.send_response(request_id, status, headers_raw, body) {
            Ok(()) => {
                *pending_notification = true;
                return Ok(());
            }
            Err(TransportError::RingFull) => {
                return py.detach(|| -> Result<(), (bool, TransportError)> {
                    transport.notify_response().map_err(|e| (true, e))?;
                    *pending_notification = false;
                    transport
                        .send_response_blocking(request_id, status, headers_raw, body)
                        .map_err(|e| (false, e))?;
                    *pending_notification = true;
                    Ok(())
                });
            }
            Err(err) => {
                flush_shm_response_notification(transport, pending_notification)
                    .map_err(|e| (true, e))?;
                return Err((false, err));
            }
        }
    }

    py.detach(|| -> Result<(), (bool, TransportError)> {
        send_shm_response_detached(
            transport,
            pending_notification,
            request_id,
            status,
            headers_raw,
            body,
        )
        .map_err(|e| (false, e))
    })
}

#[inline]
fn submit_bridge_responses(
    py: Python<'_>,
    bridge: &BatchBridge,
    bridge_responses: Vec<BridgeResponse>,
    total_bytes: usize,
) -> PyResult<()> {
    let res = if total_bytes <= INLINE_SUBMIT_THRESHOLD {
        bridge.submit_responses(bridge_responses)
    } else {
        py.detach(|| bridge.submit_responses(bridge_responses))
    };
    res.map_err(|e| PyRuntimeError::new_err(format!("failed to submit responses: {e}")))?;
    Ok(())
}

impl FlushedProtocolResponse {
    fn into_bridge_response(self, py: Python<'_>) -> BridgeResponse {
        BridgeResponse {
            request_id: self.request_id,
            status: self.status,
            headers_raw: self.headers_raw,
            body: self.body.into_bytes(py),
        }
    }
}

fn validate_stream_headers(frames: &[StreamFramePart<'_>], max_payload: usize) -> PyResult<()> {
    if max_payload == 0
        || frames
            .iter()
            .any(|frame| frame.headers_raw.len() > max_payload)
    {
        return Err(PyValueError::new_err(
            "stream frame headers exceed max_stream_frame_payload",
        ));
    }

    Ok(())
}

pub struct ResponseSubmitter;

impl ResponseSubmitter {
    pub fn submit_raw_inner(
        py: Python<'_>,
        request_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> PyResult<()> {
        if let Some(sink) = capture::active() {
            sink.record([BridgeResponse {
                request_id,
                status,
                headers_raw: Bytes::copy_from_slice(headers_raw),
                body: Bytes::copy_from_slice(body),
            }]);
            return Ok(());
        }
        if let Some(transport) = SHM_TRANSPORT.get() {
            let _shm_guard = SHM_RESPONSE_LOCK.acquire(py);
            let mut pending = false;
            send_shm_response_inline_or_detached(
                py,
                transport,
                &mut pending,
                request_id,
                status,
                headers_raw,
                body,
            )
            .map_err(map_shm_submit_err)?;
            flush_shm_response_notification(transport, &mut pending)
                .map_err(|e| map_shm_submit_err((true, e)))?;
            return Ok(());
        }

        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;

        let resp = BridgeResponse {
            request_id,
            status,
            headers_raw: if headers_raw.is_empty() {
                Bytes::new()
            } else {
                Bytes::copy_from_slice(headers_raw)
            },
            body: if body.is_empty() {
                Bytes::new()
            } else {
                Bytes::copy_from_slice(body)
            },
        };
        Self::submit_bridge_response(py, bridge, resp)
    }

    pub(crate) fn submit_flushed(py: Python<'_>, item: FlushedProtocolResponse) -> PyResult<()> {
        if let Some(sink) = capture::active() {
            let response = item.into_bridge_response(py);
            sink.record([response]);
            return Ok(());
        }
        if SHM_TRANSPORT.get().is_some() {
            return Self::submit_raw_inner(
                py,
                item.request_id,
                item.status,
                &item.headers_raw,
                item.body.as_slice(py),
            );
        }
        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;
        Self::submit_bridge_response(py, bridge, item.into_bridge_response(py))
    }

    fn submit_bridge_response(
        py: Python<'_>,
        bridge: &BatchBridge,
        resp: BridgeResponse,
    ) -> PyResult<()> {
        let payload_len = resp.headers_raw.len().saturating_add(resp.body.len());
        let res = if payload_len <= INLINE_SUBMIT_THRESHOLD {
            bridge.submit_response(resp)
        } else {
            py.detach(|| bridge.submit_response(resp))
        };
        res.map_err(|e| PyRuntimeError::new_err(format!("failed to submit response: {e}")))?;
        Ok(())
    }

    /// Submit owned flushed protocol responses, moving compact headers and owned bodies zero-copy on Embedded mode.
    pub(crate) fn submit_batch_flushed(
        py: Python<'_>,
        items: Vec<FlushedProtocolResponse>,
    ) -> PyResult<()> {
        if items.is_empty() {
            return Ok(());
        }

        if let Some(sink) = capture::active() {
            let responses: Vec<_> = items
                .into_iter()
                .map(|item| item.into_bridge_response(py))
                .collect();
            sink.record(responses);
            return Ok(());
        }
        if let Some(transport) = SHM_TRANSPORT.get() {
            let _shm_guard = SHM_RESPONSE_LOCK.acquire(py);
            let mut pending = false;
            for item in &items {
                send_shm_response_inline_or_detached(
                    py,
                    transport,
                    &mut pending,
                    item.request_id,
                    item.status,
                    item.headers_raw.as_ref(),
                    item.body.as_slice(py),
                )
                .map_err(map_shm_submit_err)?;
            }
            flush_shm_response_notification(transport, &mut pending)
                .map_err(|e| map_shm_submit_err((true, e)))?;
            return Ok(());
        }

        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;

        let mut total_bytes = 0usize;
        let mut bridge_responses = Vec::with_capacity(items.len());
        for item in items {
            let response = item.into_bridge_response(py);
            total_bytes = total_bytes
                .saturating_add(response.headers_raw.len())
                .saturating_add(response.body.len());
            bridge_responses.push(response);
        }

        submit_bridge_responses(py, bridge, bridge_responses, total_bytes)
    }

    pub fn submit_stream_frame_inner(
        py: Python<'_>,
        request_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> PyResult<()> {
        let frames = [StreamFramePart {
            flags,
            headers_raw,
            body,
        }];
        match Self::submit_stream_frames_inner(py, request_id, status, &frames)? {
            StreamDelivery::Accepted => Ok(()),
            StreamDelivery::Closed => Err(PyConnectionResetError::new_err("stream closed by peer")),
        }
    }

    /// Submit ordered stream frames for one response in a single GIL-detached section.
    ///
    /// Returns `StreamDelivery::Closed` once the peer is gone; frames after the close
    /// are skipped. In SHM mode a stream the supervisor reported closed is refused
    /// before anything is written.
    pub(crate) fn submit_stream_frames_inner(
        py: Python<'_>,
        request_id: u64,
        status: u16,
        frames: &[StreamFramePart<'_>],
    ) -> PyResult<StreamDelivery> {
        for frame in frames {
            if (frame.flags & FLAG_STREAMING) == 0 {
                return Err(PyValueError::new_err(
                    "stream frame flags must include STREAM_FLAG_STREAMING",
                ));
            }
        }

        if let Some(sink) = capture::active() {
            validate_stream_headers(frames, max_stream_frame_payload())?;
            capture::lock(&sink)
                .frames
                .extend(frames.iter().map(|frame| ResponseStreamFrame {
                    request_id,
                    status,
                    flags: frame.flags,
                    headers_raw: Bytes::copy_from_slice(frame.headers_raw),
                    body: Bytes::copy_from_slice(frame.body),
                }));
            return Ok(StreamDelivery::Accepted);
        }
        if let Some(transport) = SHM_TRANSPORT.get() {
            if closed_streams::reported_closed(request_id) {
                return Ok(StreamDelivery::Closed);
            }
            submit_shm_stream_frames(py, transport, request_id, status, frames)?;
            return Ok(StreamDelivery::Accepted);
        }

        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;

        let max_payload = default_max_stream_frame_payload();
        validate_stream_headers(frames, max_payload)?;

        py.detach(|| -> Result<StreamDelivery, TransportError> {
            let mut current_delivery = StreamDelivery::Accepted;
            for frame in frames {
                for_each_stream_chunk(
                    frame.flags,
                    frame.headers_raw,
                    frame.body,
                    max_payload,
                    |chunk_flags, chunk_headers, chunk_body| {
                        if current_delivery == StreamDelivery::Closed {
                            return Ok(());
                        }
                        let frame = ResponseStreamFrame {
                            request_id,
                            status,
                            flags: chunk_flags,
                            headers_raw: if chunk_headers.is_empty() {
                                Bytes::new()
                            } else {
                                Bytes::copy_from_slice(chunk_headers)
                            },
                            body: if chunk_body.is_empty() {
                                Bytes::new()
                            } else {
                                Bytes::copy_from_slice(chunk_body)
                            },
                        };
                        current_delivery = bridge.submit_stream_frame(frame)?;
                        Ok(())
                    },
                )?;
            }
            Ok(current_delivery)
        })
        .map_err(|e| PyRuntimeError::new_err(format!("failed to submit stream frame: {e}")))
    }
}

/// One frame of an ordered response stream: flags, compact headers, and body bytes.
#[derive(Clone, Copy)]
pub(crate) struct StreamFramePart<'a> {
    pub flags: u16,
    pub headers_raw: &'a [u8],
    pub body: &'a [u8],
}

/// Worker-side view of response streams whose clients went away.
///
/// Only streams a producer registers with [`register_stream`] are tracked, so routes that
/// never ask about client close touch no lock: [`reported_closed`] reads one atomic
/// counter first.
pub(crate) mod closed_streams {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{LazyLock, Mutex};

    use vertebra_core::bridge::{BatchBridge, ResponseStreamFrame, StreamDelivery};
    use vertebra_core::ipc::FLAG_STREAMING;
    use vertebra_core::transport::Backend;

    use super::SHM_TRANSPORT;

    struct Tracked {
        live: HashSet<u64>,
        closed: HashSet<u64>,
        drained: Vec<u64>,
    }

    static TRACKED: LazyLock<Mutex<Tracked>> = LazyLock::new(|| {
        Mutex::new(Tracked {
            live: HashSet::new(),
            closed: HashSet::new(),
            drained: Vec::new(),
        })
    });
    static LIVE: AtomicUsize = AtomicUsize::new(0);

    fn tracked() -> std::sync::MutexGuard<'static, Tracked> {
        TRACKED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Start tracking client close for `request_id` (SHM mode only).
    pub(crate) fn register_stream(request_id: u64) {
        if SHM_TRANSPORT.get().is_none() {
            return;
        }
        if tracked().live.insert(request_id) {
            LIVE.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Stop tracking `request_id` and drop any close notice recorded for it.
    pub(crate) fn forget_stream(request_id: u64) {
        if LIVE.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut tracked = tracked();
        tracked.closed.remove(&request_id);
        if tracked.live.remove(&request_id) {
            LIVE.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Whether a close notice for a tracked `request_id` was already drained (SHM mode).
    pub(crate) fn reported_closed(request_id: u64) -> bool {
        LIVE.load(Ordering::Acquire) != 0 && tracked().closed.contains(&request_id)
    }

    /// Whether the client of response stream `request_id` went away.
    ///
    /// SHM mode drains the supervisor's closed-stream ring into the tracked set and tests
    /// membership; ids no producer tracks are discarded. Embedded mode submits a
    /// zero-body continuation frame, which the ingress answers with `Closed` once the
    /// response body receiver is gone and otherwise ignores.
    pub(crate) fn stream_closed(request_id: u64) -> bool {
        if let Some(transport) = SHM_TRANSPORT.get() {
            let Backend::SharedMemory(ring_pair) = transport.backend() else {
                return false;
            };
            let mut guard = tracked();
            let tracked = &mut *guard;
            tracked.drained.clear();
            ring_pair.drain_closed_streams(&mut tracked.drained);
            for id in tracked.drained.drain(..) {
                if tracked.live.contains(&id) {
                    tracked.closed.insert(id);
                }
            }
            return tracked.closed.contains(&request_id);
        }
        let Some(bridge) = BatchBridge::get() else {
            return false;
        };
        let probe = ResponseStreamFrame {
            request_id,
            status: 200,
            flags: FLAG_STREAMING,
            headers_raw: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
        };
        matches!(
            bridge.submit_stream_frame(probe),
            Ok(StreamDelivery::Closed) | Err(_)
        )
    }
}

#[inline]
fn default_max_stream_frame_payload() -> usize {
    let tier = TieredRingConfig::default().xlarge;
    let layout = RingLayout::new(tier.slot_size, tier.slot_count, ChannelMode::Spsc);
    layout
        .slot_size
        .saturating_sub(8)
        .saturating_sub(RESPONSE_HEADER_SIZE)
}

#[inline]
fn transport_max_stream_frame_payload(transport: &Transport) -> usize {
    if let Backend::SharedMemory(rp) = transport.backend() {
        return rp.max_stream_frame_payload();
    }
    default_max_stream_frame_payload()
}

#[inline]
fn for_each_stream_chunk<E>(
    flags: u16,
    headers_raw: &[u8],
    body: &[u8],
    max_payload: usize,
    mut emit: impl FnMut(u16, &[u8], &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    if headers_raw.len().saturating_add(body.len()) <= max_payload {
        return emit(flags, headers_raw, body);
    }

    let terminal_mask = FLAG_FINAL | FLAG_ERROR | FLAG_TRAILERS;
    let first_base_flags = (flags & !terminal_mask) | FLAG_STREAMING;
    let first_body_len = max_payload
        .saturating_sub(headers_raw.len())
        .min(body.len());
    let first_is_last = first_body_len == body.len();
    let first_flags = if first_is_last {
        first_base_flags | (flags & terminal_mask)
    } else {
        first_base_flags
    };
    emit(first_flags, headers_raw, &body[..first_body_len])?;

    let mut offset = first_body_len;
    let cont_base_flags = first_base_flags & !FLAG_HEADERS_SENT;
    while offset < body.len() {
        let end = (offset + max_payload).min(body.len());
        let is_last = end == body.len();
        let chunk_flags = if is_last {
            cont_base_flags | (flags & terminal_mask)
        } else {
            cont_base_flags
        };
        emit(chunk_flags, b"", &body[offset..end])?;
        offset = end;
    }
    Ok(())
}

/// Return the maximum combined compact-header and body byte payload of a single `VRE2` stream frame.
#[pyfunction]
#[pyo3(name = "max_stream_frame_payload")]
pub fn max_stream_frame_payload() -> usize {
    if let Some(transport) = SHM_TRANSPORT.get() {
        return transport_max_stream_frame_payload(transport);
    }
    default_max_stream_frame_payload()
}

/// Submit an ordered streaming response frame across the active embedded or SHM transport.
#[pyfunction]
#[pyo3(
    name = "submit_stream_frame",
    signature = (request_id, status, flags, headers, body)
)]
pub fn submit_stream_frame(
    py: Python<'_>,
    request_id: u64,
    status: u16,
    flags: u16,
    headers: Option<&Bound<'_, PyAny>>,
    body: &Bound<'_, PyAny>,
) -> PyResult<()> {
    let mut headers_raw = Vec::new();
    if let Some(hdrs) = headers
        && !hdrs.is_none()
    {
        let mut has_cl = false;
        encode_py_headers_into(py, hdrs, &mut headers_raw, &mut has_cl)?;
    }
    with_buffer_slice(py, body, |body_slice| {
        ResponseSubmitter::submit_stream_frame_inner(
            py,
            request_id,
            status,
            flags,
            &headers_raw,
            body_slice,
        )
    })
}

/// Register or clear an in-process Python stream sink callback for unit testing.
#[pyfunction]
#[pyo3(name = "_set_stream_sink", signature = (sink=None))]
pub fn set_stream_sink_py(_py: Python<'_>, sink: Option<Py<PyAny>>) -> PyResult<()> {
    let bridge = BatchBridge::get().ok_or_else(|| {
        PyRuntimeError::new_err("transport not initialized; call init_transport() first")
    })?;
    let Some(cb) = sink else {
        bridge.clear_stream_sink();
        return Ok(());
    };
    bridge.set_stream_sink(Arc::new(move |frame: ResponseStreamFrame| {
        Python::attach(|py| {
            let pairs: Vec<(Bound<'_, PyBytes>, Bound<'_, PyBytes>)> = frame
                .iter_headers()
                .map(|(k, v)| (PyBytes::new(py, k), PyBytes::new(py, v)))
                .collect();
            let Ok(py_headers) = PyList::new(py, pairs) else {
                return StreamDelivery::Closed;
            };
            let py_body = PyBytes::new(py, &frame.body);
            match cb.call1(
                py,
                (
                    frame.request_id,
                    frame.status,
                    frame.flags,
                    py_headers,
                    py_body,
                ),
            ) {
                Ok(ret) => {
                    if ret.bind(py).is(PyBool::new(py, false)) {
                        StreamDelivery::Closed
                    } else {
                        StreamDelivery::Accepted
                    }
                }
                Err(_) => StreamDelivery::Closed,
            }
        })
    }));
    Ok(())
}

type RawBatchTupleParts<'py> = (u64, u16, Bound<'py, PyAny>, Option<Bound<'py, PyAny>>);

#[inline]
fn extract_batch_tuple_parts<'py>(item: &Bound<'py, PyAny>) -> PyResult<RawBatchTupleParts<'py>> {
    let tup = item.cast::<PyTuple>().map_err(|_| {
        PyTypeError::new_err("submit_batch_raw items must be Response instances or 3/4-tuples")
    })?;
    let len = tup.len();
    if len != 3 && len != 4 {
        return Err(PyValueError::new_err(
            "submit_batch_raw tuples must have 3 or 4 elements",
        ));
    }
    let req_id: u64 = tup.get_item(0)?.extract()?;
    let status: u16 = tup.get_item(1)?.extract()?;
    let body_obj = tup.get_item(2)?;
    let headers_obj = if len == 4 {
        let h = tup.get_item(3)?;
        if h.is_none() { None } else { Some(h) }
    } else {
        None
    };
    Ok((req_id, status, body_obj, headers_obj))
}

#[inline]
fn prepare_raw_body(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<PreparedRawBody> {
    if let Ok(py_bytes) = obj.cast::<PyBytes>() {
        if py_bytes.as_bytes().is_empty() {
            return Ok(PreparedRawBody::Empty);
        }
        return Ok(PreparedRawBody::PyBytes(py_bytes.clone().unbind()));
    }
    let body = crate::response::extract_byte_buffer(py, obj)?;
    Ok(if body.is_empty() {
        PreparedRawBody::Empty
    } else {
        PreparedRawBody::Shared(body)
    })
}

enum ShmBatchBytes {
    Prepared(PreparedRawBody),
    Bytes(Bytes),
}

impl ShmBatchBytes {
    #[inline]
    fn as_slice<'a>(&'a self, py: Python<'a>) -> &'a [u8] {
        match self {
            Self::Prepared(prepared) => prepared.as_slice(py),
            Self::Bytes(bytes) => bytes.as_ref(),
        }
    }
}

fn submit_batch_raw_shm(
    py: Python<'_>,
    transport: &Transport,
    items: &Bound<'_, PyAny>,
) -> PyResult<()> {
    let list_opt = items.cast::<PyList>().ok();
    let tuple_opt = if list_opt.is_none() {
        items.cast::<PyTuple>().ok()
    } else {
        None
    };

    let cap = if let Some(list) = list_opt {
        if list.is_empty() {
            return Ok(());
        }
        list.len()
    } else if let Some(tup) = tuple_opt {
        if tup.is_empty() {
            return Ok(());
        }
        tup.len()
    } else {
        items.len().unwrap_or(8)
    };

    let mut prepared: Vec<(u64, u16, ShmBatchBytes, ShmBatchBytes)> = Vec::with_capacity(cap);
    let mut prepare_one = |item: Bound<'_, PyAny>| -> PyResult<()> {
        if let Ok(py_resp) = item.cast::<Response>() {
            let resp = py_resp.borrow();
            let headers_vec = encode_headers_compact(&resp.headers);
            let headers = if headers_vec.is_empty() {
                ShmBatchBytes::Prepared(PreparedRawBody::Empty)
            } else {
                ShmBatchBytes::Prepared(PreparedRawBody::Owned(headers_vec))
            };
            let body = if resp.body.is_empty() {
                ShmBatchBytes::Prepared(PreparedRawBody::Empty)
            } else {
                ShmBatchBytes::Bytes(resp.body.clone())
            };
            prepared.push((resp.request_id, resp.status, body, headers));
            return Ok(());
        }
        let (req_id, status, body_obj, headers_obj) = extract_batch_tuple_parts(&item)?;
        let body = ShmBatchBytes::Prepared(prepare_raw_body(py, &body_obj)?);
        let headers = match headers_obj {
            Some(ref hdr) => ShmBatchBytes::Prepared(prepare_raw_body(py, hdr)?),
            None => ShmBatchBytes::Prepared(PreparedRawBody::Empty),
        };
        prepared.push((req_id, status, body, headers));
        Ok(())
    };

    if let Some(list) = list_opt {
        for item in list.iter() {
            prepare_one(item)?;
        }
    } else if let Some(tup) = tuple_opt {
        for item in tup.iter() {
            prepare_one(item)?;
        }
    } else {
        for item in items.try_iter()? {
            prepare_one(item?)?;
        }
    }

    if prepared.is_empty() {
        return Ok(());
    }

    let _shm_guard = SHM_RESPONSE_LOCK.acquire(py);
    let mut pending = false;
    for (req_id, status, body, headers) in &prepared {
        if let Err(err) = send_shm_response_inline_or_detached(
            py,
            transport,
            &mut pending,
            *req_id,
            *status,
            headers.as_slice(py),
            body.as_slice(py),
        ) {
            let _ = flush_shm_response_notification(transport, &mut pending);
            return Err(map_shm_submit_err(err));
        }
    }

    flush_shm_response_notification(transport, &mut pending)
        .map_err(|e| map_shm_submit_err((true, e)))?;
    Ok(())
}

/// Submit a batch of `Response` instances or raw `(request_id, status, body[, headers_raw])` tuples.
#[pyfunction]
#[pyo3(name = "submit_batch_raw", signature = (items))]
pub fn submit_batch_raw(py: Python<'_>, items: &Bound<'_, PyAny>) -> PyResult<()> {
    if let Some(sink) = capture::active() {
        let (records, _) = collect_batch(py, items)?;
        sink.record(records);
        return Ok(());
    }
    if let Some(transport) = SHM_TRANSPORT.get() {
        return submit_batch_raw_shm(py, transport, items);
    }

    let bridge = BatchBridge::get().ok_or_else(|| {
        PyRuntimeError::new_err("transport not initialized; call init_transport() first")
    })?;

    let (bridge_responses, total_bytes) = collect_batch(py, items)?;
    if bridge_responses.is_empty() {
        return Ok(());
    }

    submit_bridge_responses(py, bridge, bridge_responses, total_bytes)
}

fn collect_batch(
    py: Python<'_>,
    items: &Bound<'_, PyAny>,
) -> PyResult<(Vec<BridgeResponse>, usize)> {
    let cap = items.len().unwrap_or(8);
    let mut total_bytes = 0usize;
    let mut bridge_responses = Vec::with_capacity(cap);
    let mut collect_one = |item: Bound<'_, PyAny>| -> PyResult<()> {
        if let Ok(py_resp) = item.cast::<Response>() {
            let resp = py_resp.borrow();
            let headers_vec = encode_headers_compact(&resp.headers);
            let headers_raw = if headers_vec.is_empty() {
                Bytes::new()
            } else {
                Bytes::from(headers_vec)
            };
            let body = resp.body.clone();
            total_bytes = total_bytes
                .saturating_add(headers_raw.len())
                .saturating_add(body.len());
            bridge_responses.push(BridgeResponse {
                request_id: resp.request_id,
                status: resp.status,
                headers_raw,
                body,
            });
            return Ok(());
        }
        let (req_id, status, body_obj, headers_obj) = extract_batch_tuple_parts(&item)?;
        let body = prepare_raw_body(py, &body_obj)?.into_bytes(py);
        let headers_raw = match headers_obj {
            Some(hdr) => prepare_raw_body(py, &hdr)?.into_bytes(py),
            None => Bytes::new(),
        };
        total_bytes = total_bytes
            .saturating_add(headers_raw.len())
            .saturating_add(body.len());
        bridge_responses.push(BridgeResponse {
            request_id: req_id,
            status,
            headers_raw,
            body,
        });
        Ok(())
    };

    if let Ok(list) = items.cast::<PyList>() {
        for item in list.iter() {
            collect_one(item)?;
        }
    } else if let Ok(tup) = items.cast::<PyTuple>() {
        for item in tup.iter() {
            collect_one(item)?;
        }
    } else {
        for item in items.try_iter()? {
            collect_one(item?)?;
        }
    }

    Ok((bridge_responses, total_bytes))
}

fn send_shm_stream_frame_detached(
    transport: &Transport,
    pending_notification: &mut bool,
    request_id: u64,
    status: u16,
    flags: u16,
    headers_raw: &[u8],
    body: &[u8],
) -> Result<(), TransportError> {
    let Backend::SharedMemory(rp) = transport.backend() else {
        return Err(TransportError::Disconnected);
    };
    match rp.send_stream_frame(request_id, status, flags, headers_raw, body) {
        Ok(()) => {
            *pending_notification = true;
            Ok(())
        }
        Err(vertebra_core::transport::ring_pair::RingPairError::Channel(
            vertebra_core::channel::ChannelError::Full,
        )) => {
            transport.notify_response()?;
            *pending_notification = false;
            rp.send_stream_frame_blocking(request_id, status, flags, headers_raw, body)
                .map_err(|_| TransportError::Disconnected)?;
            *pending_notification = true;
            Ok(())
        }
        Err(_) => {
            flush_shm_response_notification(transport, pending_notification)?;
            Err(TransportError::Disconnected)
        }
    }
}

fn submit_shm_stream_frames(
    py: Python<'_>,
    transport: &Transport,
    request_id: u64,
    status: u16,
    frames: &[StreamFramePart<'_>],
) -> PyResult<()> {
    let max_payload = transport_max_stream_frame_payload(transport);
    if max_payload == 0
        || frames
            .iter()
            .any(|frame| frame.headers_raw.len() > max_payload)
    {
        return Err(PyValueError::new_err(
            "stream frame headers exceed max_stream_frame_payload",
        ));
    }
    py.detach(|| -> Result<(), (bool, TransportError)> {
        let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
        let mut pending = false;
        for frame in frames {
            for_each_stream_chunk(
                frame.flags,
                frame.headers_raw,
                frame.body,
                max_payload,
                |chunk_flags, chunk_headers, chunk_body| {
                    send_shm_stream_frame_detached(
                        transport,
                        &mut pending,
                        request_id,
                        status,
                        chunk_flags,
                        chunk_headers,
                        chunk_body,
                    )
                    .map_err(|e| (false, e))
                },
            )?;
        }
        flush_shm_response_notification(transport, &mut pending).map_err(|e| (true, e))?;
        Ok(())
    })
    .map_err(map_shm_submit_err)
}

fn flush_shm_response_notification(
    transport: &Transport,
    pending_notification: &mut bool,
) -> Result<(), TransportError> {
    if *pending_notification {
        let _ = transport.notify_response_if_sleeping()?;
        *pending_notification = false;
    }
    Ok(())
}

fn send_shm_response_detached(
    transport: &Transport,
    pending_notification: &mut bool,
    request_id: u64,
    status: u16,
    headers_raw: &[u8],
    body: &[u8],
) -> Result<(), TransportError> {
    match transport.send_response(request_id, status, headers_raw, body) {
        Ok(()) => {
            *pending_notification = true;
            Ok(())
        }
        Err(TransportError::RingFull) => {
            transport.notify_response()?;
            *pending_notification = false;

            transport.send_response_blocking(request_id, status, headers_raw, body)?;

            *pending_notification = true;
            Ok(())
        }
        Err(err) => {
            flush_shm_response_notification(transport, pending_notification)?;
            Err(err)
        }
    }
}

#[cfg(test)]
pub(crate) struct TestBridgeGuard {
    _guard: std::sync::MutexGuard<'static, ()>,
    pub(crate) bridge: &'static BatchBridge,
}

#[cfg(test)]
impl Drop for TestBridgeGuard {
    fn drop(&mut self) {
        self.bridge.clear_batch_response_sink();
        self.bridge.clear_response_sink();
        self.bridge.clear_stream_sink();
    }
}

#[cfg(test)]
pub(crate) fn lock_test_bridge() -> TestBridgeGuard {
    static TEST_BRIDGE_LOCK: Mutex<()> = Mutex::new(());
    let guard = TEST_BRIDGE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    init_transport("inprocess").expect("init inprocess bridge");
    let bridge = BatchBridge::get().expect("bridge initialized");
    bridge.clear_batch_response_sink();
    bridge.clear_response_sink();
    bridge.clear_stream_sink();
    TestBridgeGuard {
        _guard: guard,
        bridge,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    use super::*;

    #[test]
    fn test_sink_intercepts_internal_submissions() {
        let _guard = lock_test_bridge();
        Python::attach(|py| -> PyResult<()> {
            let sink = py.get_type::<TestResponseSink>().call0()?;
            sink.call_method0("__enter__")?;
            let response = |request_id| FlushedProtocolResponse {
                request_id,
                status: 200,
                headers_raw: Bytes::new(),
                body: PreparedRawBody::Empty,
            };
            ResponseSubmitter::submit_raw_inner(py, 1, 200, b"", b"raw")?;
            ResponseSubmitter::submit_flushed(py, response(2))?;
            ResponseSubmitter::submit_batch_flushed(py, vec![response(3), response(4)])?;
            ResponseSubmitter::submit_stream_frame_inner(
                py,
                5,
                200,
                FLAG_STREAMING,
                b"",
                b"chunk",
            )?;
            sink.call_method1("__exit__", (py.None(), py.None(), py.None()))?;
            assert_eq!(sink.getattr("responses")?.len()?, 4);
            assert_eq!(sink.getattr("stream_frames")?.len()?, 1);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn shm_lock_serializes_contending_producers() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let lock = ShmResponseLock::default();
        let busy = AtomicBool::new(false);
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..500 {
                        let _guard = lock.acquire_detached();
                        assert!(!busy.swap(true, Ordering::SeqCst));
                        busy.store(false, Ordering::SeqCst);
                    }
                });
            }
        });
        assert_eq!(lock.state.lock().unwrap().waiters, 0);
    }

    #[test]
    fn large_immutable_bodies_keep_python_storage_alive() {
        Python::attach(|py| {
            for size in [ZERO_COPY_BYTES_THRESHOLD - 1, ZERO_COPY_BYTES_THRESHOLD] {
                let original = PyBytes::new(py, &vec![42; size]);
                let body = extract_pybytes_into_bytes(&original);
                assert_eq!(
                    body.as_ptr() == original.as_bytes().as_ptr(),
                    size >= ZERO_COPY_BYTES_THRESHOLD
                );
                drop(original);
                assert_eq!(body.as_ref(), vec![42; size]);
            }
        });
    }

    #[test]
    fn shm_submit_notifies_and_recovers_from_mid_batch_ring_full() {
        let mut config = RingPairConfig::default();
        config.response_tiers.small.slot_count = 2;

        let pair = Arc::new(RingPair::create(config).expect("create ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));

        let drained_ids = Arc::new(Mutex::new(Vec::new()));
        let drained_ids_reader = Arc::clone(&drained_ids);
        let pair_reader = Arc::clone(&pair);

        let mut pending_notification = false;
        pyo3::Python::attach(|py| {
            let reader = std::thread::spawn(move || {
                loop {
                    while let Some(resp) = pair_reader
                        .response_rings
                        .try_recv_response()
                        .expect("drain response ring")
                    {
                        drained_ids_reader
                            .lock()
                            .expect("lock ids")
                            .push(resp.correlation_id);
                    }

                    if drained_ids_reader.lock().expect("lock ids").len() >= 2 {
                        break;
                    }

                    if pair_reader.prepare_response_sleep() {
                        assert!(
                            pair_reader
                                .response_notifier
                                .wait(5_000)
                                .expect("wait for response notification"),
                            "response notification should arrive"
                        );
                        pair_reader.cancel_response_sleep();
                        pair_reader
                            .response_notifier
                            .clear()
                            .expect("clear response notifier");
                    } else {
                        pair_reader.cancel_response_sleep();
                    }
                }
            });

            py.detach(|| {
                send_shm_response_detached(
                    &transport,
                    &mut pending_notification,
                    1,
                    200,
                    b"",
                    b"first",
                )
                .expect("send first response");
                send_shm_response_detached(
                    &transport,
                    &mut pending_notification,
                    2,
                    200,
                    b"",
                    b"second",
                )
                .expect("recover from ring full");

                flush_shm_response_notification(&transport, &mut pending_notification)
                    .expect("flush final notification");
            });

            py.detach(|| {
                reader.join().expect("reader thread should exit");
            });
        });

        let drained_ids = drained_ids.lock().expect("lock ids");
        assert_eq!(drained_ids.as_slice(), &[1, 2]);
    }

    #[test]
    fn shm_stream_frames_split_above_max_payload_and_recover_ring_full() {
        let default_pair =
            RingPair::create(RingPairConfig::default()).expect("create default ring pair");
        assert_eq!(
            default_max_stream_frame_payload(),
            default_pair.max_stream_frame_payload()
        );
        drop(default_pair);

        let mut config = RingPairConfig::compact();
        config.response_tiers.xlarge.slot_size = 4096;
        config.response_tiers.xlarge.slot_count = 2;

        let pair = Arc::new(RingPair::create(config).expect("create compact ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));
        let max_payload = transport_max_stream_frame_payload(&transport);
        assert_eq!(max_payload, pair.max_stream_frame_payload());

        let headers_raw =
            encode_headers_compact(&[(b"content-type".to_vec(), b"text/event-stream".to_vec())]);
        let body: Vec<u8> = (0..(max_payload * 2 + 37))
            .map(|idx| (idx % 251) as u8)
            .collect();

        let captured = Arc::new(Mutex::new(Vec::<(u64, u16, u16, Vec<u8>, Vec<u8>)>::new()));
        let captured_reader = Arc::clone(&captured);
        let pair_reader = Arc::clone(&pair);

        pyo3::Python::attach(|py| {
            let reader = std::thread::spawn(move || {
                loop {
                    pair_reader
                        .drain_frames_with(8, |frame| {
                            captured_reader.lock().expect("lock frames").push((
                                frame.correlation_id,
                                frame.status,
                                frame.flags,
                                frame.headers_raw.to_vec(),
                                frame.body.to_vec(),
                            ));
                        })
                        .expect("drain stream frames");

                    if captured_reader
                        .lock()
                        .expect("lock frames")
                        .last()
                        .is_some_and(|(_, _, flags, _, _)| (*flags & FLAG_FINAL) != 0)
                    {
                        break;
                    }

                    if pair_reader.prepare_response_sleep() {
                        assert!(
                            pair_reader
                                .response_notifier
                                .wait(5_000)
                                .expect("wait for stream frame notification"),
                            "stream frame notification should arrive"
                        );
                        pair_reader.cancel_response_sleep();
                        pair_reader
                            .response_notifier
                            .clear()
                            .expect("clear response notifier");
                    } else {
                        pair_reader.cancel_response_sleep();
                    }
                }
            });

            submit_shm_stream_frames(
                py,
                &transport,
                77,
                200,
                &[StreamFramePart {
                    flags: FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL,
                    headers_raw: &headers_raw,
                    body: &body,
                }],
            )
            .expect("submit multi-chunk SHM stream frames");

            py.detach(|| {
                reader.join().expect("reader thread should exit");
            });
        });

        let frames = captured.lock().expect("lock captured frames");
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0].0, 77);
        assert_eq!(frames[0].1, 200);
        assert_eq!(frames[0].2, FLAG_STREAMING | FLAG_HEADERS_SENT);
        assert_eq!(frames[0].3, headers_raw);

        assert_eq!(frames[1].2, FLAG_STREAMING);
        assert!(frames[1].3.is_empty());

        assert_eq!(frames[2].2, FLAG_STREAMING | FLAG_FINAL);
        assert!(frames[2].3.is_empty());

        let reassembled: Vec<u8> = frames.iter().flat_map(|f| f.4.iter().copied()).collect();
        assert_eq!(reassembled, body);
    }

    #[test]
    fn submit_stream_frame_validates_flags_and_closed_delivery() {
        let guard = lock_test_bridge();
        let bridge = guard.bridge;
        pyo3::Python::attach(|py| {
            let err =
                ResponseSubmitter::submit_stream_frame_inner(py, 1, 200, FLAG_FINAL, b"", b"x")
                    .expect_err("missing FLAG_STREAMING should fail");
            assert!(err.is_instance_of::<PyValueError>(py));

            bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Closed));

            let closed_err = ResponseSubmitter::submit_stream_frame_inner(
                py,
                9,
                200,
                FLAG_STREAMING | FLAG_HEADERS_SENT,
                b"",
                b"hello",
            )
            .expect_err("closed sink should raise ConnectionResetError");
            assert!(closed_err.is_instance_of::<PyConnectionResetError>(py));

            let noop_cb = py.None();
            set_stream_sink_py(py, Some(noop_cb)).expect("install py sink");
            set_stream_sink_py(py, None).expect("clear py sink");
            let unreg_err = ResponseSubmitter::submit_stream_frame_inner(
                py,
                10,
                200,
                FLAG_STREAMING | FLAG_HEADERS_SENT,
                b"",
                b"after-clear",
            )
            .expect_err("cleared sink should raise RuntimeError");
            assert!(unreg_err.is_instance_of::<PyRuntimeError>(py));

            bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Accepted));
            ResponseSubmitter::submit_stream_frame_inner(
                py,
                11,
                200,
                FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL,
                b"",
                b"rust-reinstalled",
            )
            .expect("rust sink works after _set_stream_sink(None)");
            bridge.clear_stream_sink();
        });
    }

    #[test]
    fn shm_response_lock_serializes_concurrent_multithreaded_producers() {
        let mut config = RingPairConfig::default();
        config.response_tiers.small.slot_count = 4;

        let pair = Arc::new(RingPair::create(config).expect("create ring pair"));
        let transport = Arc::new(Transport::new_shared_memory(Arc::clone(&pair)));

        const THREADS: u64 = 8;
        const PER_THREAD: u64 = 16;
        const TOTAL: usize = (THREADS * PER_THREAD) as usize;

        let pair_reader = Arc::clone(&pair);
        let reader = std::thread::spawn(move || {
            let mut seen = Vec::with_capacity(TOTAL);
            while seen.len() < TOTAL {
                while let Some(resp) = pair_reader
                    .response_rings
                    .try_recv_response()
                    .expect("drain response ring")
                {
                    let expected_body = format!("resp-{}", resp.correlation_id);
                    assert_eq!(resp.status, 200);
                    assert_eq!(resp.body.as_ref(), expected_body.as_bytes());
                    seen.push(resp.correlation_id);
                }
                if seen.len() >= TOTAL {
                    break;
                }
                if pair_reader.prepare_response_sleep() {
                    assert!(
                        pair_reader
                            .response_notifier
                            .wait(5_000)
                            .expect("wait for response notification"),
                        "timed out waiting for concurrent SHM responses"
                    );
                    pair_reader.cancel_response_sleep();
                    pair_reader
                        .response_notifier
                        .clear()
                        .expect("clear response notifier");
                } else {
                    pair_reader.cancel_response_sleep();
                }
            }
            seen
        });

        let barrier = Arc::new(std::sync::Barrier::new(THREADS as usize));
        let mut handles = Vec::with_capacity(THREADS as usize);
        for tid in 0..THREADS {
            let t = Arc::clone(&transport);
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                for j in 0..PER_THREAD {
                    let req_id = tid * PER_THREAD + j + 1;
                    let body = format!("resp-{req_id}");
                    let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
                    let mut pending = false;
                    send_shm_response_detached(&t, &mut pending, req_id, 200, b"", body.as_bytes())
                        .expect("send concurrent response");
                    flush_shm_response_notification(&t, &mut pending)
                        .expect("flush concurrent notification");
                }
            }));
        }

        for h in handles {
            h.join().expect("producer thread panicked");
        }
        let mut seen = reader.join().expect("reader thread panicked");
        seen.sort_unstable();
        let expected: Vec<u64> = (1..=(TOTAL as u64)).collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn submit_batch_flushed_preserves_owned_pointers_and_handles_variants() {
        let guard = lock_test_bridge();
        let bridge = guard.bridge;
        pyo3::Python::attach(|py| {
            let delivered: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
            let del_sink = Arc::clone(&delivered);
            bridge.set_batch_response_sink(Arc::new(move |resps| {
                del_sink.lock().unwrap().extend(resps);
            }));

            ResponseSubmitter::submit_batch_flushed(py, Vec::new()).expect("empty batch noop");
            assert!(delivered.lock().unwrap().is_empty());

            let headers_vec = b"\x04x-id\x01\x001".to_vec();
            let body_vec = b"zero-copy-body-payload".to_vec();
            let headers_ptr = headers_vec.as_ptr();
            let body_ptr = body_vec.as_ptr();

            let large_body = vec![b'L'; INLINE_SUBMIT_THRESHOLD + 128];
            let large_ptr = large_body.as_ptr();

            let py_bytes = PyBytes::new(py, b"from-pybytes").unbind();

            ResponseSubmitter::submit_batch_flushed(
                py,
                vec![
                    FlushedProtocolResponse {
                        request_id: 1,
                        status: 200,
                        headers_raw: headers_vec.into(),
                        body: PreparedRawBody::Owned(body_vec),
                    },
                    FlushedProtocolResponse {
                        request_id: 2,
                        status: 204,
                        headers_raw: Bytes::new(),
                        body: PreparedRawBody::Empty,
                    },
                    FlushedProtocolResponse {
                        request_id: 3,
                        status: 200,
                        headers_raw: Bytes::new(),
                        body: PreparedRawBody::PyBytes(py_bytes),
                    },
                ],
            )
            .expect("submit mixed flushed batch");

            ResponseSubmitter::submit_batch_flushed(
                py,
                vec![FlushedProtocolResponse {
                    request_id: 4,
                    status: 200,
                    headers_raw: Bytes::new(),
                    body: PreparedRawBody::Owned(large_body),
                }],
            )
            .expect("submit large detached batch");

            let shared = Bytes::from(b"shared payload".to_vec());
            let sink = Arc::clone(&delivered);
            bridge.set_response_sink(Arc::new(move |response| {
                sink.lock().unwrap().push(response);
            }));
            ResponseSubmitter::submit_flushed(
                py,
                FlushedProtocolResponse {
                    request_id: 5,
                    status: 200,
                    headers_raw: Bytes::new(),
                    body: PreparedRawBody::Shared(shared.clone()),
                },
            )
            .unwrap();
            let batch = delivered.lock().unwrap();
            assert_eq!(batch.len(), 5);
            assert_eq!(batch[4].body.as_ptr(), shared.as_ptr());
            assert_eq!(batch[0].headers_raw.as_ptr(), headers_ptr);
            assert_eq!(batch[0].body.as_ptr(), body_ptr);
            assert!(batch[1].headers_raw.is_empty());
            assert!(batch[1].body.is_empty());
            assert_eq!(batch[2].body.as_ref(), b"from-pybytes");
            assert_eq!(batch[3].body.as_ptr(), large_ptr);
            assert_eq!(batch[3].body.len(), INLINE_SUBMIT_THRESHOLD + 128);
        });
    }

    #[test]
    fn submit_batch_raw_preserves_zero_copy_response_bodies_on_bridge() {
        let guard = lock_test_bridge();
        let bridge = guard.bridge;
        pyo3::Python::attach(|py| {
            let batch_captured: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
            let bc = Arc::clone(&batch_captured);
            bridge.set_batch_response_sink(Arc::new(move |resps| {
                bc.lock().unwrap().extend(resps);
            }));

            let body_a = Bytes::from(b"batch-body-a".to_vec());
            let body_a_ptr = body_a.as_ptr();
            let body_b = Bytes::from(b"single-body-b".to_vec());
            let body_b_ptr = body_b.as_ptr();

            let resp_a = Py::new(
                py,
                Response {
                    status: 201,
                    body: body_a,
                    headers: vec![(b"x-mode".to_vec(), b"batch".to_vec())],
                    request_id: 41,
                },
            )
            .expect("create response a");
            let list_batch = PyList::new(py, [resp_a]).expect("create response list");
            submit_batch_raw(py, list_batch.as_any()).expect("submit_batch_raw list");

            let resp_b = Py::new(
                py,
                Response {
                    status: 202,
                    body: body_b,
                    headers: vec![(b"x-mode".to_vec(), b"single".to_vec())],
                    request_id: 42,
                },
            )
            .expect("create response b");
            let tuple_batch = PyTuple::new(py, [resp_b]).expect("create response tuple");
            submit_batch_raw(py, tuple_batch.as_any()).expect("submit_batch_raw tuple");

            let batch = batch_captured.lock().unwrap();
            assert_eq!(batch.len(), 2);
            assert_eq!(batch[0].request_id, 41);
            assert_eq!(batch[0].status, 201);
            assert_eq!(batch[0].body.as_ptr(), body_a_ptr);
            assert_eq!(
                batch[0].headers_raw.as_ref(),
                encode_headers_compact(&[(b"x-mode".to_vec(), b"batch".to_vec())]).as_slice()
            );
            assert_eq!(batch[1].request_id, 42);
            assert_eq!(batch[1].status, 202);
            assert_eq!(batch[1].body.as_ptr(), body_b_ptr);
            assert_eq!(
                batch[1].headers_raw.as_ref(),
                encode_headers_compact(&[(b"x-mode".to_vec(), b"single".to_vec())]).as_slice()
            );
        });
    }

    #[test]
    fn prepare_raw_body_preserves_immutable_storage_and_snapshots_mutable_views() {
        pyo3::Python::attach(|py| {
            let py_bytes = PyBytes::new(py, b"zero-copy-bytes");
            let bytes_ptr = py_bytes.as_bytes().as_ptr();
            let prepared_bytes =
                prepare_raw_body(py, py_bytes.as_any()).expect("prepare non-empty PyBytes");
            match &prepared_bytes {
                PreparedRawBody::PyBytes(inner) => {
                    assert_eq!(inner.bind(py).as_bytes().as_ptr(), bytes_ptr);
                }
                _ => panic!("expected PreparedRawBody::PyBytes"),
            }
            assert_eq!(prepared_bytes.as_slice(py), b"zero-copy-bytes");

            let empty_bytes = PyBytes::new(py, b"");
            let prepared_empty =
                prepare_raw_body(py, empty_bytes.as_any()).expect("prepare empty PyBytes");
            assert!(matches!(prepared_empty, PreparedRawBody::Empty));
            assert_eq!(prepared_empty.as_slice(py), b"");

            let locals = pyo3::types::PyDict::new(py);
            py.run(
                c"ba = bytearray(b'mutable-ba'); mv = memoryview(b'view-payload')",
                None,
                Some(&locals),
            )
            .expect("create bytearray and memoryview");

            let ba = locals.get_item("ba").unwrap().unwrap();
            let prepared_ba = prepare_raw_body(py, &ba).expect("prepare bytearray");
            assert!(matches!(prepared_ba, PreparedRawBody::Shared(_)));
            assert_eq!(prepared_ba.as_slice(py), b"mutable-ba");

            let mv = locals.get_item("mv").unwrap().unwrap();
            let prepared_mv = prepare_raw_body(py, &mv).expect("prepare memoryview");
            assert!(matches!(prepared_mv, PreparedRawBody::Shared(_)));
            assert_eq!(prepared_mv.as_slice(py), b"view-payload");

            let readonly = py
                .eval(c"memoryview(ba).toreadonly()", None, Some(&locals))
                .unwrap();
            with_buffer_slice(py, &readonly, |data| {
                ba.set_item(0, b'X')?;
                assert_eq!(data, b"mutable-ba");
                Ok(())
            })
            .unwrap();

            let payload = PyBytes::new(py, &[0; ZERO_COPY_BYTES_THRESHOLD + 2]);
            locals.set_item("payload", &payload).unwrap();
            let view = py
                .eval(c"memoryview(payload)[1:-1]", None, Some(&locals))
                .unwrap();
            let shared = prepare_raw_body(py, &view).unwrap().into_bytes(py);
            assert_eq!(shared.as_ptr(), payload.as_bytes()[1..].as_ptr());
            assert_eq!(shared.len(), ZERO_COPY_BYTES_THRESHOLD);
        });
    }

    #[test]
    fn submit_batch_raw_shm_extracts_before_locking_and_handles_errors() {
        let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));

        pyo3::Python::attach(|py| {
            let empty_list = PyList::empty(py);
            submit_batch_raw_shm(py, &transport, empty_list.as_any())
                .expect("empty list short-circuit");
            let empty_tuple = PyTuple::empty(py);
            submit_batch_raw_shm(py, &transport, empty_tuple.as_any())
                .expect("empty tuple short-circuit");
            assert!(
                pair.response_rings
                    .try_recv_response()
                    .expect("recv empty")
                    .is_none()
            );

            let reentrant_probe = pyo3::types::PyCFunction::new_closure(
                py,
                None,
                None,
                |args: &Bound<'_, PyTuple>, _| -> PyResult<()> {
                    let _guard = SHM_RESPONSE_LOCK.acquire(args.py());
                    Ok(())
                },
            )
            .expect("create reentrant probe");

            let locals = pyo3::types::PyDict::new(py);
            locals
                .set_item("probe_lock", reentrant_probe)
                .expect("set probe_lock");
            py.run(
                c"
compact_hdr = b'\\x04x-id\\x01\\x001'
list_batch = [
    (11, 200, b'bytes-body'),
    (12, 201, bytearray(b'ba-body'), compact_hdr),
    (13, 202, memoryview(b'mv-body'), memoryview(compact_hdr)),
]
def gen_batch():
    probe_lock()
    yield (21, 200, b'gen-bytes', None)
    probe_lock()
    yield (22, 204, bytearray(b'gen-ba'), compact_hdr)
def failing_gen():
    yield (31, 200, b'never-sent')
    raise RuntimeError('mid-batch boom')
",
                Some(&locals),
                Some(&locals),
            )
            .expect("define python batches");

            let list_batch = locals.get_item("list_batch").unwrap().unwrap();
            submit_batch_raw_shm(py, &transport, &list_batch).expect("submit list batch");

            let gen_fn = locals.get_item("gen_batch").unwrap().unwrap();
            let gen_iter = gen_fn.call0().expect("create generator");
            submit_batch_raw_shm(py, &transport, &gen_iter)
                .expect("submit generator batch without deadlock");

            let mut received = Vec::new();
            while let Some(resp) = pair
                .response_rings
                .try_recv_response()
                .expect("drain responses")
            {
                received.push(resp);
            }
            assert_eq!(received.len(), 5);
            assert_eq!(received[0].correlation_id, 11);
            assert_eq!(received[0].status, 200);
            assert!(received[0].headers_raw.is_empty());
            assert_eq!(received[0].body.as_ref(), b"bytes-body");

            assert_eq!(received[1].correlation_id, 12);
            assert_eq!(received[1].status, 201);
            assert_eq!(received[1].headers_raw.as_ref(), b"\x04x-id\x01\x001");
            assert_eq!(received[1].body.as_ref(), b"ba-body");

            assert_eq!(received[2].correlation_id, 13);
            assert_eq!(received[2].status, 202);
            assert_eq!(received[2].headers_raw.as_ref(), b"\x04x-id\x01\x001");
            assert_eq!(received[2].body.as_ref(), b"mv-body");

            assert_eq!(received[3].correlation_id, 21);
            assert_eq!(received[3].status, 200);
            assert!(received[3].headers_raw.is_empty());
            assert_eq!(received[3].body.as_ref(), b"gen-bytes");

            assert_eq!(received[4].correlation_id, 22);
            assert_eq!(received[4].status, 204);
            assert_eq!(received[4].headers_raw.as_ref(), b"\x04x-id\x01\x001");
            assert_eq!(received[4].body.as_ref(), b"gen-ba");

            let failing_fn = locals.get_item("failing_gen").unwrap().unwrap();
            let failing_iter = failing_fn.call0().expect("create failing generator");
            let err = submit_batch_raw_shm(py, &transport, &failing_iter)
                .expect_err("mid-batch generator error must propagate");
            assert!(err.is_instance_of::<PyRuntimeError>(py));
            assert!(err.to_string().contains("mid-batch boom"));
            assert!(
                pair.response_rings
                    .try_recv_response()
                    .expect("check zero partial frames")
                    .is_none(),
                "mid-batch extraction failure must submit zero SHM frames"
            );
        });
    }

    #[test]
    fn submit_batch_raw_shm_recovers_from_mid_batch_ring_full() {
        let mut config = RingPairConfig::default();
        config.response_tiers.small.slot_count = 2;

        let pair = Arc::new(RingPair::create(config).expect("create ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));
        let pair_reader = Arc::clone(&pair);

        pyo3::Python::attach(|py| {
            let reader = std::thread::spawn(move || {
                let mut drained = Vec::new();
                loop {
                    while let Some(resp) = pair_reader
                        .response_rings
                        .try_recv_response()
                        .expect("drain response ring")
                    {
                        drained.push((resp.correlation_id, resp.status, resp.body.to_vec()));
                    }
                    if drained.len() >= 4 {
                        break;
                    }
                    if pair_reader.prepare_response_sleep() {
                        assert!(
                            pair_reader
                                .response_notifier
                                .wait(5_000)
                                .expect("wait response notifier"),
                            "expected response notification"
                        );
                        pair_reader.cancel_response_sleep();
                        pair_reader
                            .response_notifier
                            .clear()
                            .expect("clear notifier");
                    } else {
                        pair_reader.cancel_response_sleep();
                    }
                }
                drained
            });

            let locals = pyo3::types::PyDict::new(py);
            py.run(
                c"
batch = (
    (1, 200, b'one'),
    (2, 201, bytearray(b'two')),
    (3, 202, memoryview(b'three')),
    (4, 203, b'four'),
)
",
                None,
                Some(&locals),
            )
            .expect("create tuple batch");
            let batch = locals.get_item("batch").unwrap().unwrap();
            submit_batch_raw_shm(py, &transport, &batch)
                .expect("submit batch across ring-full boundary");

            let drained = py.detach(|| reader.join().expect("reader thread joined"));
            assert_eq!(
                drained,
                vec![
                    (1, 200, b"one".to_vec()),
                    (2, 201, b"two".to_vec()),
                    (3, 202, b"three".to_vec()),
                    (4, 203, b"four".to_vec()),
                ]
            );
        });
    }

    #[test]
    fn submit_batch_raw_inprocess_delivers_mixed_containers_buffers_headers_and_handles_errors() {
        let guard = lock_test_bridge();
        let bridge = guard.bridge;
        let delivered: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
        let batch_sink = Arc::clone(&delivered);
        bridge.set_batch_response_sink(Arc::new(move |resps| {
            batch_sink.lock().unwrap().extend(resps);
        }));
        let single_sink = Arc::clone(&delivered);
        bridge.set_response_sink(Arc::new(move |resp| {
            single_sink.lock().unwrap().push(resp);
        }));

        pyo3::Python::attach(|py| {
            let empty_list = PyList::empty(py);
            submit_batch_raw(py, empty_list.as_any()).expect("empty list noop");
            let empty_tuple = PyTuple::empty(py);
            submit_batch_raw(py, empty_tuple.as_any()).expect("empty tuple noop");
            assert!(delivered.lock().unwrap().is_empty());

            let req = crate::request::Request::from_parts(
                py,
                "POST",
                "/batch",
                Some(PyBytes::new(py, b"anchored-batch-body").as_any()),
                Some(10),
                1,
                None,
                false,
                None,
                None,
                None,
                "1.1",
            )
            .expect("construct synthetic Request");

            let reentrant_submit = pyo3::types::PyCFunction::new_closure(
                py,
                None,
                None,
                |args: &Bound<'_, PyTuple>, _| -> PyResult<()> {
                    let py = args.py();
                    let body = PyBytes::new(py, b"reentrant-ok");
                    let inner = (1199u64, 200u16, body).into_pyobject(py)?;
                    let batch = PyTuple::new(py, [inner])?;
                    submit_batch_raw(py, batch.as_any())
                },
            )
            .expect("create reentrant submit closure");

            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("req", req).expect("set req");
            locals
                .set_item("reentrant_submit", reentrant_submit)
                .expect("set reentrant_submit");
            py.run(
                c"
compact_hdr = b'\\x0ccontent-type\\x0a\\x00text/plain'
items = [
    (1101, 200, b'bytes-payload'),
    (1102, 201, bytearray(b'bytearray-payload'), compact_hdr),
    (1103, 202, memoryview(b'memoryview-payload'), memoryview(compact_hdr)),
    (1104, 204, req.body_view, None),
]
items_tuple = tuple(items)
def empty_gen():
    yield from ()
def reentrant_gen():
    for idx, entry in enumerate(items):
        if idx == 1:
            reentrant_submit()
        yield entry
def failing_gen():
    yield (1201, 200, b'first-item', b'\\x04x-id\\x01\\x001')
    raise RuntimeError('simulated mid-batch failure')
large_item = [(1301, 200, b'L' * 70000, compact_hdr)]
recovery_item = [(1202, 200, b'recovery-item')]
bad_not_tuple = ['not-a-tuple']
bad_arity = [(1203, 200)]
",
                Some(&locals),
                Some(&locals),
            )
            .expect("define python test batches");

            let compact_hdr = b"\x0ccontent-type\x0a\x00text/plain";
            let expected_four = vec![
                (1101u64, 200u16, Vec::new(), b"bytes-payload".to_vec()),
                (
                    1102,
                    201,
                    compact_hdr.to_vec(),
                    b"bytearray-payload".to_vec(),
                ),
                (
                    1103,
                    202,
                    compact_hdr.to_vec(),
                    b"memoryview-payload".to_vec(),
                ),
                (1104, 204, Vec::new(), b"anchored-batch-body".to_vec()),
            ];

            let drain_tuples = || -> Vec<(u64, u16, Vec<u8>, Vec<u8>)> {
                delivered
                    .lock()
                    .unwrap()
                    .drain(..)
                    .map(|r| {
                        (
                            r.request_id,
                            r.status,
                            r.headers_raw.to_vec(),
                            r.body.to_vec(),
                        )
                    })
                    .collect()
            };

            // List container
            let items_list = locals.get_item("items").unwrap().unwrap();
            submit_batch_raw(py, &items_list).expect("submit list batch");
            assert_eq!(drain_tuples(), expected_four);

            // Tuple container
            let items_tuple = locals.get_item("items_tuple").unwrap().unwrap();
            submit_batch_raw(py, &items_tuple).expect("submit tuple batch");
            assert_eq!(drain_tuples(), expected_four);

            // Empty generator + re-entrant generator
            let empty_gen = locals
                .get_item("empty_gen")
                .unwrap()
                .unwrap()
                .call0()
                .unwrap();
            submit_batch_raw(py, &empty_gen).expect("submit empty generator");
            assert!(drain_tuples().is_empty());

            let reentrant_gen = locals
                .get_item("reentrant_gen")
                .unwrap()
                .unwrap()
                .call0()
                .unwrap();
            submit_batch_raw(py, &reentrant_gen).expect("submit reentrant generator");
            let mut expected_reentrant =
                vec![(1199u64, 200u16, Vec::new(), b"reentrant-ok".to_vec())];
            expected_reentrant.extend(expected_four.iter().cloned());
            assert_eq!(drain_tuples(), expected_reentrant);

            // Detached (> INLINE_SUBMIT_THRESHOLD) batch path
            let large_item = locals.get_item("large_item").unwrap().unwrap();
            submit_batch_raw(py, &large_item).expect("submit large detached batch");
            let drained_large = drain_tuples();
            assert_eq!(drained_large.len(), 1);
            assert_eq!(drained_large[0].0, 1301);
            assert_eq!(drained_large[0].1, 200);
            assert_eq!(drained_large[0].2, compact_hdr);
            assert_eq!(drained_large[0].3.len(), 70_000);
            assert!(drained_large[0].3.iter().all(|&b| b == b'L'));

            // Mid-iteration failure must propagate cleanly and deliver zero partial responses
            let failing_gen = locals
                .get_item("failing_gen")
                .unwrap()
                .unwrap()
                .call0()
                .unwrap();
            let err = submit_batch_raw(py, &failing_gen).expect_err("mid-batch error must fail");
            assert!(err.is_instance_of::<PyRuntimeError>(py));
            assert!(err.to_string().contains("simulated mid-batch failure"));
            assert!(
                drain_tuples().is_empty(),
                "mid-iteration failure must not deliver partial responses"
            );

            // Invalid element types and arities fail cleanly with zero deliveries
            let bad_not_tuple = locals.get_item("bad_not_tuple").unwrap().unwrap();
            let type_err = submit_batch_raw(py, &bad_not_tuple)
                .expect_err("non-tuple item must raise TypeError");
            assert!(type_err.is_instance_of::<PyTypeError>(py));
            assert!(
                type_err
                    .to_string()
                    .contains("submit_batch_raw items must be Response instances or 3/4-tuples")
            );
            let bad_arity = locals.get_item("bad_arity").unwrap().unwrap();
            let val_err =
                submit_batch_raw(py, &bad_arity).expect_err("2-tuple item must raise ValueError");
            assert!(val_err.is_instance_of::<PyValueError>(py));
            assert!(drain_tuples().is_empty());

            // Subsequent batch recovers cleanly after errors
            let recovery_item = locals.get_item("recovery_item").unwrap().unwrap();
            submit_batch_raw(py, &recovery_item).expect("recovery batch succeeds");
            assert_eq!(
                drain_tuples(),
                vec![(1202, 200, Vec::new(), b"recovery-item".to_vec())]
            );
        });
    }

    #[test]
    fn submit_batch_raw_accepts_response_zero_copy_and_mixed_tuples_on_bridge() {
        let guard = lock_test_bridge();
        let bridge = guard.bridge;
        let delivered: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
        let sink_buf = Arc::clone(&delivered);
        bridge.set_batch_response_sink(Arc::new(move |resps| {
            sink_buf.lock().unwrap().extend(resps);
        }));

        pyo3::Python::attach(|py| {
            let body_bytes = Bytes::from(b"zero-copy-response-body".to_vec());
            let body_ptr = body_bytes.as_ptr();
            let py_resp = Py::new(
                py,
                Response {
                    status: 200,
                    body: body_bytes,
                    headers: vec![(b"x-a".to_vec(), b"1".to_vec())],
                    request_id: 1,
                },
            )
            .expect("create Response");

            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("resp", py_resp).expect("set resp");
            py.run(
                c"
ba = bytearray(b'mutable-body')
mv = memoryview(bytearray(b'writable-mv'))
mixed_batch = [
    resp,
    (2, 201, b'ok'),
    (3, 202, ba),
    (4, 203, mv),
]
",
                Some(&locals),
                Some(&locals),
            )
            .expect("build mixed batch");

            let mixed_batch = locals.get_item("mixed_batch").unwrap().unwrap();
            submit_batch_raw(py, &mixed_batch).expect("submit mixed batch");

            py.run(
                c"
ba[:] = b'XXXXXXXXXXXX'
mv[:] = b'YYYYYYYYYYY'
",
                Some(&locals),
                Some(&locals),
            )
            .expect("mutate writable buffers after submit");

            let batch = delivered.lock().unwrap();
            assert_eq!(batch.len(), 4);
            assert_eq!(batch[0].request_id, 1);
            assert_eq!(batch[0].status, 200);
            assert_eq!(batch[0].body.as_ptr(), body_ptr);
            assert_eq!(
                batch[0].headers_raw.as_ref(),
                encode_headers_compact(&[(b"x-a".to_vec(), b"1".to_vec())]).as_slice()
            );
            assert_eq!(batch[1].request_id, 2);
            assert_eq!(batch[1].status, 201);
            assert!(batch[1].headers_raw.is_empty());
            assert_eq!(batch[1].body.as_ref(), b"ok");
            assert_eq!(batch[2].request_id, 3);
            assert_eq!(batch[2].body.as_ref(), b"mutable-body");
            assert_eq!(batch[3].request_id, 4);
            assert_eq!(batch[3].body.as_ref(), b"writable-mv");
        });
    }

    #[test]
    fn submit_batch_raw_shm_accepts_response_and_mixed_tuples() {
        let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));

        pyo3::Python::attach(|py| {
            let py_resp = Py::new(
                py,
                Response {
                    status: 200,
                    body: Bytes::from_static(b"shm-resp-body"),
                    headers: vec![(b"x-a".to_vec(), b"1".to_vec())],
                    request_id: 1,
                },
            )
            .expect("create Response");
            let empty_resp = Py::new(
                py,
                Response {
                    status: 204,
                    body: Bytes::new(),
                    headers: Vec::new(),
                    request_id: 2,
                },
            )
            .expect("create empty Response");

            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("resp", py_resp).expect("set resp");
            locals
                .set_item("empty_resp", empty_resp)
                .expect("set empty_resp");
            py.run(
                c"mixed = [resp, empty_resp, (3, 201, b'tuple-ok')]",
                Some(&locals),
                Some(&locals),
            )
            .expect("create mixed shm batch");

            let mixed = locals.get_item("mixed").unwrap().unwrap();
            submit_batch_raw_shm(py, &transport, &mixed).expect("submit mixed shm batch");

            let mut received = Vec::new();
            while let Some(resp) = pair
                .response_rings
                .try_recv_response()
                .expect("drain shm responses")
            {
                received.push(resp);
            }
            assert_eq!(received.len(), 3);
            assert_eq!(received[0].correlation_id, 1);
            assert_eq!(received[0].status, 200);
            assert_eq!(
                received[0].headers_raw.as_ref(),
                encode_headers_compact(&[(b"x-a".to_vec(), b"1".to_vec())]).as_slice()
            );
            assert_eq!(received[0].body.as_ref(), b"shm-resp-body");

            assert_eq!(received[1].correlation_id, 2);
            assert_eq!(received[1].status, 204);
            assert!(received[1].headers_raw.is_empty());
            assert!(received[1].body.is_empty());

            assert_eq!(received[2].correlation_id, 3);
            assert_eq!(received[2].status, 201);
            assert!(received[2].headers_raw.is_empty());
            assert_eq!(received[2].body.as_ref(), b"tuple-ok");
        });
    }
}
