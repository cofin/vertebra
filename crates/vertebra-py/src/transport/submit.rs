use super::stream::{
    StreamFramePart, default_max_stream_frame_payload, for_each_stream_chunk,
    max_stream_frame_payload, submit_shm_stream_frames, validate_stream_headers,
};
use super::{INLINE_SUBMIT_THRESHOLD, SHM_RESPONSE_LOCK, SHM_TRANSPORT, capture};
use crate::asgi::{FlushedProtocolResponse, PreparedRawBody};
use crate::response::Response;
use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple};
use vertebra_core::bridge::{
    BatchBridge, BridgeResponse, ResponseStreamFrame, StreamDelivery, TryStreamDelivery,
};
use vertebra_core::ipc::FLAG_STREAMING;
use vertebra_core::transport::{Transport, TransportError, encode_headers_compact};

#[inline]
pub(crate) fn with_buffer_slice<R>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    if let Ok(py_bytes) = obj.cast_exact::<PyBytes>() {
        return f(py_bytes.as_bytes());
    }
    f(&crate::response::extract_byte_buffer(py, obj)?)
}

#[inline]
pub(super) fn map_shm_submit_err((is_notify, err): (bool, TransportError)) -> PyErr {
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
    if let Err(err) = res {
        let msg = format!("failed to submit responses: {err}");
        drop(err);
        return Err(PyRuntimeError::new_err(msg));
    }
    Ok(())
}

fn send_shm_views_detached(
    transport: &Transport,
    views: &[(u64, u16, &[u8], &[u8])],
    mut pending: bool,
) -> Result<(), (bool, TransportError)> {
    for &(request_id, status, headers_raw, body) in views {
        if let Err(err) = send_shm_response_detached(
            transport,
            &mut pending,
            request_id,
            status,
            headers_raw,
            body,
        ) {
            let _ = flush_shm_response_notification(transport, &mut pending);
            return Err((false, err));
        }
    }
    flush_shm_response_notification(transport, &mut pending).map_err(|e| (true, e))
}

fn send_shm_batch(
    py: Python<'_>,
    transport: &Transport,
    views: &[(u64, u16, &[u8], &[u8])],
    total_bytes: usize,
) -> PyResult<()> {
    let _shm_guard = SHM_RESPONSE_LOCK.acquire(py);
    if total_bytes > INLINE_SUBMIT_THRESHOLD {
        return py
            .detach(|| send_shm_views_detached(transport, views, false))
            .map_err(map_shm_submit_err);
    }
    let mut pending = false;
    for (idx, &(request_id, status, headers_raw, body)) in views.iter().enumerate() {
        match transport.send_response(request_id, status, headers_raw, body) {
            Ok(()) => {
                pending = true;
            }
            Err(TransportError::RingFull) => {
                let remainder = &views[idx..];
                return py
                    .detach(|| send_shm_views_detached(transport, remainder, pending))
                    .map_err(map_shm_submit_err);
            }
            Err(err) => {
                let _ = flush_shm_response_notification(transport, &mut pending);
                return Err(map_shm_submit_err((false, err)));
            }
        }
    }
    flush_shm_response_notification(transport, &mut pending)
        .map_err(|e| map_shm_submit_err((true, e)))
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

pub struct ResponseSubmitter;

impl ResponseSubmitter {
    fn submit_shm_raw(
        py: Python<'_>,
        transport: &Transport,
        request_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> PyResult<()> {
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
            .map_err(|e| map_shm_submit_err((true, e)))
    }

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
            return Self::submit_shm_raw(py, transport, request_id, status, headers_raw, body);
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
        if let Some(transport) = SHM_TRANSPORT.get() {
            return Self::submit_shm_raw(
                py,
                transport,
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
        if payload_len <= INLINE_SUBMIT_THRESHOLD {
            bridge
                .submit_response(resp)
                .map_err(|e| PyRuntimeError::new_err(format!("failed to submit response: {e}")))?;
            return Ok(());
        }
        let res = py.detach(|| bridge.submit_response(resp));
        if let Err(err) = res {
            return Err(PyRuntimeError::new_err(format!(
                "failed to submit response: {err}"
            )));
        }
        Ok(())
    }

    /// Submit owned flushed protocol responses, moving compact headers and owned bodies zero-copy on Embedded mode.
    pub(crate) fn submit_batch_flushed(
        py: Python<'_>,
        mut items: Vec<FlushedProtocolResponse>,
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
            type FlushedResponseView<'a> = (u64, u16, &'a [u8], &'a [u8]);
            let mut total_bytes = 0usize;
            let mut views: smallvec::SmallVec<[FlushedResponseView<'_>; 64]> =
                smallvec::SmallVec::with_capacity(items.len());
            for item in &items {
                let hdrs = item.headers_raw.as_ref();
                let body = item.body.as_slice(py);
                total_bytes = total_bytes
                    .saturating_add(hdrs.len())
                    .saturating_add(body.len());
                views.push((item.request_id, item.status, hdrs, body));
            }
            return send_shm_batch(py, transport, &views, total_bytes);
        }

        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;
        if items.len() == 1
            && let Some(only) = items.pop()
        {
            return Self::submit_bridge_response(py, bridge, only.into_bridge_response(py));
        }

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
            return submit_shm_stream_frames(py, transport, request_id, status, frames);
        }

        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;

        let max_payload = default_max_stream_frame_payload();
        validate_stream_headers(frames, max_payload)?;

        let total_bytes = frames.iter().fold(0usize, |acc, frame| {
            acc.saturating_add(frame.headers_raw.len())
                .saturating_add(frame.body.len())
        });
        if total_bytes <= INLINE_SUBMIT_THRESHOLD {
            let mut pending: Vec<ResponseStreamFrame> = Vec::new();
            let mut hit_would_block = false;
            let mut closed = false;
            let inline_res = (|| -> Result<(), TransportError> {
                for frame in frames {
                    for_each_stream_chunk(
                        frame.flags,
                        frame.headers_raw,
                        frame.body,
                        max_payload,
                        |chunk_flags, chunk_headers, chunk_body| {
                            if closed {
                                return Ok(());
                            }
                            let chunk_frame = ResponseStreamFrame {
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
                            if hit_would_block {
                                pending.push(chunk_frame);
                                return Ok(());
                            }
                            match bridge.try_submit_stream_frame(chunk_frame)? {
                                TryStreamDelivery::Accepted => Ok(()),
                                TryStreamDelivery::Closed => {
                                    closed = true;
                                    Ok(())
                                }
                                TryStreamDelivery::WouldBlock(returned) => {
                                    hit_would_block = true;
                                    pending.push(returned);
                                    Ok(())
                                }
                            }
                        },
                    )?;
                }
                Ok(())
            })();
            match inline_res {
                Err(e) => {
                    return Err(PyRuntimeError::new_err(format!(
                        "failed to submit stream frame: {e}"
                    )));
                }
                Ok(()) if closed => return Ok(StreamDelivery::Closed),
                Ok(()) if !hit_would_block => return Ok(StreamDelivery::Accepted),
                Ok(()) => {
                    return py
                        .detach(|| -> Result<StreamDelivery, TransportError> {
                            let mut current_delivery = StreamDelivery::Accepted;
                            for chunk_frame in pending {
                                if current_delivery == StreamDelivery::Closed {
                                    break;
                                }
                                current_delivery = bridge.submit_stream_frame(chunk_frame)?;
                            }
                            Ok(current_delivery)
                        })
                        .map_err(|e| {
                            PyRuntimeError::new_err(format!("failed to submit stream frame: {e}"))
                        });
                }
            }
        }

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
pub(super) fn prepare_raw_body(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<PreparedRawBody> {
    if let Ok(py_bytes) = obj.cast_exact::<PyBytes>() {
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

pub(super) fn submit_batch_raw_shm(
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

    let mut total_bytes = 0usize;
    let mut views: Vec<(u64, u16, &[u8], &[u8])> = Vec::with_capacity(prepared.len());
    for (req_id, status, body, headers) in &prepared {
        let hdrs = headers.as_slice(py);
        let body_slice = body.as_slice(py);
        total_bytes = total_bytes
            .saturating_add(hdrs.len())
            .saturating_add(body_slice.len());
        views.push((*req_id, *status, hdrs, body_slice));
    }
    send_shm_batch(py, transport, &views, total_bytes)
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

pub(super) fn flush_shm_response_notification(
    transport: &Transport,
    pending_notification: &mut bool,
) -> Result<(), TransportError> {
    if *pending_notification {
        let _ = transport.notify_response_if_sleeping()?;
        *pending_notification = false;
    }
    Ok(())
}

pub(super) fn send_shm_response_detached(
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
