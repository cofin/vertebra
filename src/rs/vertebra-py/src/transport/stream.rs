use super::submit::{
    ResponseSubmitter, flush_shm_response_notification, map_shm_submit_err, with_buffer_slice,
};
use super::{SHM_RESPONSE_LOCK, SHM_TRANSPORT};
use crate::asgi::encode_py_headers_into;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyList};
use std::sync::Arc;
use vertebra_core::bridge::{BatchBridge, ResponseStreamFrame, StreamDelivery};
use vertebra_core::buffer::{ChannelMode, RingLayout};
use vertebra_core::ipc::{
    FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
};
use vertebra_core::tiered_ring::TieredRingConfig;
use vertebra_core::transport::ring_pair::RESPONSE_HEADER_SIZE;
use vertebra_core::transport::{Backend, Transport, TransportError};

pub(super) fn validate_stream_headers(
    frames: &[StreamFramePart<'_>],
    max_payload: usize,
) -> PyResult<()> {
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

/// One frame of an ordered response stream: flags, compact headers, and body bytes.
#[derive(Clone, Copy)]
pub(crate) struct StreamFramePart<'a> {
    pub flags: u16,
    pub headers_raw: &'a [u8],
    pub body: &'a [u8],
}

/// Worker-side view of response streams whose clients went away.
///
/// Producers opt in with [`closed_streams::register_stream`]. When no streams are tracked,
/// [`closed_streams::reported_closed`] reads one atomic counter and skips the lock.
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
pub(super) fn default_max_stream_frame_payload() -> usize {
    let tier = TieredRingConfig::default().xlarge;
    let layout = RingLayout::new(tier.slot_size, tier.slot_count, ChannelMode::Spsc);
    layout
        .slot_size
        .saturating_sub(8)
        .saturating_sub(RESPONSE_HEADER_SIZE)
}

#[inline]
pub(super) fn transport_max_stream_frame_payload(transport: &Transport) -> usize {
    if let Backend::SharedMemory(rp) = transport.backend() {
        return rp.max_stream_frame_payload();
    }
    default_max_stream_frame_payload()
}

#[inline]
pub(super) fn for_each_stream_chunk<E>(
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

pub(super) fn submit_shm_stream_frames(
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
