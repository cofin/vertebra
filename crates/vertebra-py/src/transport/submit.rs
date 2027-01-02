use super::stream::{
    StreamFramePart, default_max_stream_frame_payload, for_each_stream_chunk,
    max_stream_frame_payload, submit_shm_stream_frames, submit_shm_stream_frames_on_transport,
    transport_max_stream_frame_payload, validate_stream_headers,
};
use super::{INLINE_SUBMIT_THRESHOLD, SHM_RESPONSE_LOCK, SHM_TRANSPORT, capture};
use crate::asgi::{FlushedProtocolResponse, PreparedRawBody};
use crate::db::cursor::ArrowShmHandoff;
use crate::response::Response;
use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple};
use vertebra_core::bridge::{
    BatchBridge, BridgeResponse, ResponseStreamFrame, StreamDelivery, TryStreamDelivery,
};
use vertebra_core::ipc::{ArrowShmRefFrame, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::transport::ring_pair::{MAX_OVERFLOW_RESPONSE_SIZE, RESPONSE_HEADER_SIZE};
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

#[derive(Clone, Copy)]
struct ShmBatchView<'a> {
    request_id: u64,
    status: u16,
    headers_raw: &'a [u8],
    body: &'a [u8],
    handoff: Option<&'a ArrowShmHandoff>,
}

#[inline]
fn exceeds_overflow_limit(headers_raw: &[u8], body: &[u8]) -> bool {
    RESPONSE_HEADER_SIZE
        .saturating_add(headers_raw.len())
        .saturating_add(body.len())
        > MAX_OVERFLOW_RESPONSE_SIZE
}

fn submit_shm_streaming_fallback(
    py: Python<'_>,
    transport: &Transport,
    request_id: u64,
    status: u16,
    headers_raw: &[u8],
    body: &[u8],
) -> PyResult<()> {
    let frames = [StreamFramePart {
        flags: FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL,
        headers_raw,
        body,
    }];
    let max_payload = transport_max_stream_frame_payload(transport);
    validate_stream_headers(&frames, max_payload)?;
    py.detach(|| submit_shm_stream_frames_on_transport(transport, request_id, status, &frames))
        .map_err(map_shm_submit_err)?;
    Ok(())
}

fn send_shm_batch(
    py: Python<'_>,
    transport: &Transport,
    views: &[ShmBatchView<'_>],
    total_bytes: usize,
) -> PyResult<()> {
    let has_handoff_or_oversized = views
        .iter()
        .any(|v| v.handoff.is_some() || exceeds_overflow_limit(v.headers_raw, v.body));

    if !has_handoff_or_oversized && total_bytes <= INLINE_SUBMIT_THRESHOLD {
        let shm_guard = SHM_RESPONSE_LOCK.acquire(py);
        let mut pending = false;
        let mut fallback_idx: Option<usize> = None;
        for (idx, view) in views.iter().enumerate() {
            match transport.send_response(view.request_id, view.status, view.headers_raw, view.body)
            {
                Ok(()) => {
                    pending = true;
                }
                Err(TransportError::RingFull) => {
                    let flush_res =
                        py.detach(|| -> Result<Option<usize>, (bool, TransportError)> {
                            for (rem_offset, rem) in views[idx..].iter().enumerate() {
                                match send_shm_response_detached(
                                    transport,
                                    &mut pending,
                                    rem.request_id,
                                    rem.status,
                                    rem.headers_raw,
                                    rem.body,
                                ) {
                                    Ok(()) => {}
                                    Err(
                                        TransportError::ResponseTooLarge
                                        | TransportError::ShmPermissionDenied,
                                    ) => {
                                        let _ = flush_shm_response_notification(
                                            transport,
                                            &mut pending,
                                        );
                                        return Ok(Some(idx + rem_offset));
                                    }
                                    Err(err) => {
                                        let _ = flush_shm_response_notification(
                                            transport,
                                            &mut pending,
                                        );
                                        return Err((false, err));
                                    }
                                }
                            }
                            flush_shm_response_notification(transport, &mut pending)
                                .map_err(|e| (true, e))?;
                            Ok(None)
                        });
                    drop(shm_guard);
                    return match flush_res {
                        Ok(None) => Ok(()),
                        Ok(Some(fb_idx)) => {
                            let fb = &views[fb_idx];
                            submit_shm_streaming_fallback(
                                py,
                                transport,
                                fb.request_id,
                                fb.status,
                                fb.headers_raw,
                                fb.body,
                            )?;
                            if fb_idx + 1 < views.len() {
                                send_shm_batch_general(py, transport, &views[fb_idx + 1..])?;
                            }
                            Ok(())
                        }
                        Err(err) => Err(map_shm_submit_err(err)),
                    };
                }
                Err(TransportError::ResponseTooLarge | TransportError::ShmPermissionDenied) => {
                    let _ = flush_shm_response_notification(transport, &mut pending);
                    fallback_idx = Some(idx);
                    break;
                }
                Err(err) => {
                    let _ = flush_shm_response_notification(transport, &mut pending);
                    return Err(map_shm_submit_err((false, err)));
                }
            }
        }
        let flush_res = flush_shm_response_notification(transport, &mut pending);
        drop(shm_guard);
        flush_res.map_err(|e| map_shm_submit_err((true, e)))?;
        if let Some(fb_idx) = fallback_idx {
            let fb = &views[fb_idx];
            submit_shm_streaming_fallback(
                py,
                transport,
                fb.request_id,
                fb.status,
                fb.headers_raw,
                fb.body,
            )?;
            if fb_idx + 1 < views.len() {
                send_shm_batch_general(py, transport, &views[fb_idx + 1..])?;
            }
        }
        return Ok(());
    }

    send_shm_batch_general(py, transport, views)
}

fn send_shm_batch_general(
    py: Python<'_>,
    transport: &Transport,
    views: &[ShmBatchView<'_>],
) -> PyResult<()> {
    let mut idx = 0usize;
    while idx < views.len() {
        let item = &views[idx];
        if item.handoff.is_none() && exceeds_overflow_limit(item.headers_raw, item.body) {
            submit_shm_streaming_fallback(
                py,
                transport,
                item.request_id,
                item.status,
                item.headers_raw,
                item.body,
            )?;
            idx += 1;
            continue;
        }

        let shm_guard = SHM_RESPONSE_LOCK.acquire(py);
        let mut pending = false;
        let mut fallback_idx: Option<usize> = None;

        while idx < views.len() {
            let item = &views[idx];
            if let Some(handoff) = item.handoff
                && handoff.try_claim_handoff()
            {
                let shm_ref = ArrowShmRefFrame {
                    payload_offset: handoff.payload_offset,
                    payload_len: handoff.payload_len,
                    unlink_on_open: true,
                    shm_name: handoff.shm_name.clone(),
                };
                let res = py.detach(|| {
                    transport.send_arrow_shm_ref(
                        item.request_id,
                        item.status,
                        item.headers_raw,
                        &shm_ref,
                    )
                });
                match res {
                    Ok(()) => {
                        handoff.commit_handoff();
                        pending = true;
                        idx += 1;
                        continue;
                    }
                    Err(TransportError::ResponseTooLarge | TransportError::ShmPermissionDenied) => {
                        handoff.abort_handoff();
                        let _ = flush_shm_response_notification(transport, &mut pending);
                        fallback_idx = Some(idx);
                        break;
                    }
                    Err(err) => {
                        handoff.abort_handoff();
                        let _ = flush_shm_response_notification(transport, &mut pending);
                        return Err(map_shm_submit_err((false, err)));
                    }
                }
            }

            if exceeds_overflow_limit(item.headers_raw, item.body) {
                let _ = flush_shm_response_notification(transport, &mut pending);
                fallback_idx = Some(idx);
                break;
            }

            match send_shm_response_inline_or_detached(
                py,
                transport,
                &mut pending,
                item.request_id,
                item.status,
                item.headers_raw,
                item.body,
            ) {
                Ok(()) => {
                    idx += 1;
                }
                Err((
                    false,
                    TransportError::ResponseTooLarge | TransportError::ShmPermissionDenied,
                )) => {
                    let _ = flush_shm_response_notification(transport, &mut pending);
                    fallback_idx = Some(idx);
                    break;
                }
                Err(err) => {
                    let _ = flush_shm_response_notification(transport, &mut pending);
                    return Err(map_shm_submit_err(err));
                }
            }
        }

        let flush_res = flush_shm_response_notification(transport, &mut pending);
        drop(shm_guard);
        flush_res.map_err(|e| map_shm_submit_err((true, e)))?;

        if let Some(fb_idx) = fallback_idx {
            let item = &views[fb_idx];
            submit_shm_streaming_fallback(
                py,
                transport,
                item.request_id,
                item.status,
                item.headers_raw,
                item.body,
            )?;
            idx = fb_idx + 1;
        }
    }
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
        Self::submit_shm_raw_with_handoff(
            py,
            transport,
            request_id,
            status,
            headers_raw,
            body,
            None,
        )
    }

    fn submit_shm_raw_with_handoff(
        py: Python<'_>,
        transport: &Transport,
        request_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
        handoff: Option<&ArrowShmHandoff>,
    ) -> PyResult<()> {
        if let Some(handoff) = handoff
            && handoff.try_claim_handoff()
        {
            let shm_ref = ArrowShmRefFrame {
                payload_offset: handoff.payload_offset,
                payload_len: handoff.payload_len,
                unlink_on_open: true,
                shm_name: handoff.shm_name.clone(),
            };
            let shm_guard = SHM_RESPONSE_LOCK.acquire(py);
            let mut pending = false;
            let res = py
                .detach(|| transport.send_arrow_shm_ref(request_id, status, headers_raw, &shm_ref));
            match res {
                Ok(()) => {
                    handoff.commit_handoff();
                    pending = true;
                    let flush_res = flush_shm_response_notification(transport, &mut pending);
                    drop(shm_guard);
                    return flush_res.map_err(|e| map_shm_submit_err((true, e)));
                }
                Err(TransportError::ResponseTooLarge | TransportError::ShmPermissionDenied) => {
                    handoff.abort_handoff();
                    let _ = flush_shm_response_notification(transport, &mut pending);
                    drop(shm_guard);
                    return submit_shm_streaming_fallback(
                        py,
                        transport,
                        request_id,
                        status,
                        headers_raw,
                        body,
                    );
                }
                Err(err) => {
                    handoff.abort_handoff();
                    let _ = flush_shm_response_notification(transport, &mut pending);
                    drop(shm_guard);
                    return Err(map_shm_submit_err((false, err)));
                }
            }
        }

        if exceeds_overflow_limit(headers_raw, body) {
            return submit_shm_streaming_fallback(
                py,
                transport,
                request_id,
                status,
                headers_raw,
                body,
            );
        }

        let shm_guard = SHM_RESPONSE_LOCK.acquire(py);
        let mut pending = false;
        match send_shm_response_inline_or_detached(
            py,
            transport,
            &mut pending,
            request_id,
            status,
            headers_raw,
            body,
        ) {
            Ok(()) => {
                let flush_res = flush_shm_response_notification(transport, &mut pending);
                drop(shm_guard);
                flush_res.map_err(|e| map_shm_submit_err((true, e)))
            }
            Err((
                false,
                TransportError::ResponseTooLarge | TransportError::ShmPermissionDenied,
            )) => {
                let _ = flush_shm_response_notification(transport, &mut pending);
                drop(shm_guard);
                submit_shm_streaming_fallback(py, transport, request_id, status, headers_raw, body)
            }
            Err(err) => {
                let _ = flush_shm_response_notification(transport, &mut pending);
                drop(shm_guard);
                Err(map_shm_submit_err(err))
            }
        }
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
            return Self::submit_shm_raw_with_handoff(
                py,
                transport,
                item.request_id,
                item.status,
                &item.headers_raw,
                item.body.as_slice(py),
                item.body.arrow_shm_handoff(),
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
            let mut total_bytes = 0usize;
            let mut views: smallvec::SmallVec<[ShmBatchView<'_>; 64]> =
                smallvec::SmallVec::with_capacity(items.len());
            for item in &items {
                let hdrs = item.headers_raw.as_ref();
                let body = item.body.as_slice(py);
                total_bytes = total_bytes
                    .saturating_add(hdrs.len())
                    .saturating_add(body.len());
                views.push(ShmBatchView {
                    request_id: item.request_id,
                    status: item.status,
                    headers_raw: hdrs,
                    body,
                    handoff: item.body.arrow_shm_handoff(),
                });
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
    let (body, handoff) = crate::response::extract_byte_buffer_with_handoff(py, obj)?;
    Ok(if body.is_empty() {
        PreparedRawBody::Empty
    } else if let Some(handoff) = handoff {
        PreparedRawBody::SharedShm(body, handoff)
    } else {
        PreparedRawBody::Shared(body)
    })
}

enum ShmBatchBytes {
    Prepared(PreparedRawBody),
    Bytes(Bytes),
    Shm(Bytes, ArrowShmHandoff),
}

impl ShmBatchBytes {
    #[inline]
    fn as_slice<'a>(&'a self, py: Python<'a>) -> &'a [u8] {
        match self {
            Self::Prepared(prepared) => prepared.as_slice(py),
            Self::Bytes(bytes) | Self::Shm(bytes, _) => bytes.as_ref(),
        }
    }

    #[inline]
    fn arrow_shm_handoff(&self) -> Option<&ArrowShmHandoff> {
        match self {
            Self::Prepared(prepared) => prepared.arrow_shm_handoff(),
            Self::Shm(_, handoff) => Some(handoff),
            Self::Bytes(_) => None,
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
            } else if let Some(ref handoff) = resp.arrow_shm_handoff {
                ShmBatchBytes::Shm(resp.body.clone(), handoff.clone())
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
    let mut views: Vec<ShmBatchView<'_>> = Vec::with_capacity(prepared.len());
    for (req_id, status, body, headers) in &prepared {
        let hdrs = headers.as_slice(py);
        let body_slice = body.as_slice(py);
        total_bytes = total_bytes
            .saturating_add(hdrs.len())
            .saturating_add(body_slice.len());
        views.push(ShmBatchView {
            request_id: *req_id,
            status: *status,
            headers_raw: hdrs,
            body: body_slice,
            handoff: body.arrow_shm_handoff(),
        });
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_ipc::writer::StreamWriter;
    use pyo3::types::{PyBytes, PyList};
    use vertebra_core::ipc::{
        FLAG_ARROW_SHM_REF, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, decode_arrow_shm_ref,
    };
    use vertebra_core::shm::{ShmRegion, set_force_overflow_eperm, shm_unlink_named};
    use vertebra_core::transport::ring_pair::{
        MAX_OVERFLOW_RESPONSE_SIZE, RingPair, RingPairConfig,
    };
    use vertebra_db::arrow_shm::{SHM_ARROW_MAGIC, ShmArrowFrameHeader};
    use vertebra_db::py_async::wrap_shm_region_capsule;

    use super::*;
    use crate::db::ArrowCursor;

    struct ForceOverflowEpermGuard(bool);

    impl ForceOverflowEpermGuard {
        fn enable() -> Self {
            Self(set_force_overflow_eperm(true))
        }
    }

    impl Drop for ForceOverflowEpermGuard {
        fn drop(&mut self) {
            set_force_overflow_eperm(self.0);
        }
    }

    fn make_sample_ipc() -> Vec<u8> {
        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
        )])
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        buf
    }

    #[cfg(unix)]
    fn make_vtbarrow_file(tag: &str, payload: &[u8]) -> (String, Arc<ShmRegion>) {
        let pid = std::process::id();
        let path = format!("/tmp/vtb-sub-{tag}-{pid}");
        let _ = shm_unlink_named(&path);
        let frame_len = ShmArrowFrameHeader::SIZE + payload.len();
        let mut region = ShmRegion::create_file_backed(&path, frame_len).unwrap();
        let hdr = ShmArrowFrameHeader {
            magic: *SHM_ARROW_MAGIC,
            byte_len: payload.len() as u64,
        }
        .to_bytes();
        // SAFETY: `region` is exclusively owned during test setup.
        unsafe {
            let s = region.as_mut_slice();
            s[..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr);
            s[ShmArrowFrameHeader::SIZE..frame_len].copy_from_slice(payload);
        }
        (path, Arc::new(region))
    }

    #[cfg(unix)]
    #[test]
    fn named_arrow_cursors_emit_flag_arrow_shm_ref_and_disarm_unlink() {
        let pair = Arc::new(RingPair::create(RingPairConfig::compact()).expect("create ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));
        let ipc = make_sample_ipc();

        Python::attach(|py| {
            // 1. Named Region cursor via Response in submit_batch_raw_shm
            let (reg_path, reg_arc) = make_vtbarrow_file("reg", &ipc);
            let reg_cursor = Py::new(
                py,
                ArrowCursor::from_shm_region(reg_path.clone(), ipc.len(), 4, reg_arc),
            )
            .unwrap();
            let reg_resp = Py::new(
                py,
                Response::new(
                    py,
                    200,
                    Some(reg_cursor.bind(py).clone().into_any()),
                    None,
                    11,
                )
                .unwrap(),
            )
            .unwrap();

            // 2. Named Capsule cursor via raw tuple (prepare_raw_body)
            let (cap_path, cap_arc) = make_vtbarrow_file("cap", &ipc);
            let py_cap = wrap_shm_region_capsule(py, cap_arc).unwrap();
            let cap_cursor = Py::new(
                py,
                ArrowCursor::_from_shm_capsule(py, Some(cap_path.clone()), ipc.len(), 4, &py_cap)
                    .unwrap(),
            )
            .unwrap();

            // 3. Anonymous Region cursor (must NOT emit FLAG_ARROW_SHM_REF)
            let mut anon_reg =
                ShmRegion::create_in_process(ShmArrowFrameHeader::SIZE + ipc.len()).unwrap();
            let hdr = ShmArrowFrameHeader {
                magic: *SHM_ARROW_MAGIC,
                byte_len: ipc.len() as u64,
            }
            .to_bytes();
            // SAFETY: `anon_reg` is exclusively owned during test setup.
            unsafe {
                let s = anon_reg.as_mut_slice();
                s[..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr);
                s[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + ipc.len()]
                    .copy_from_slice(&ipc);
            }
            let anon_cursor = Py::new(
                py,
                ArrowCursor::from_shm_region(
                    "/vtb-anon-sub".to_owned(),
                    ipc.len(),
                    4,
                    Arc::new(anon_reg),
                ),
            )
            .unwrap();
            let anon_resp = Py::new(
                py,
                Response::new(
                    py,
                    200,
                    Some(anon_cursor.bind(py).clone().into_any()),
                    None,
                    13,
                )
                .unwrap(),
            )
            .unwrap();

            // 4. Bytes cursor (must NOT emit FLAG_ARROW_SHM_REF)
            let bytes_cursor = Py::new(
                py,
                ArrowCursor::from_ipc_bytes(py, PyBytes::new(py, &ipc).as_any()).unwrap(),
            )
            .unwrap();
            let bytes_resp = Py::new(
                py,
                Response::new(
                    py,
                    200,
                    Some(bytes_cursor.bind(py).clone().into_any()),
                    None,
                    14,
                )
                .unwrap(),
            )
            .unwrap();

            let cap_tuple = PyTuple::new(
                py,
                [
                    12u64.into_pyobject(py).unwrap().into_any(),
                    200u16.into_pyobject(py).unwrap().into_any(),
                    cap_cursor.bind(py).clone().into_any(),
                ],
            )
            .unwrap();
            let batch = PyList::new(
                py,
                [
                    reg_resp.bind(py).clone().into_any(),
                    cap_tuple.into_any(),
                    anon_resp.bind(py).clone().into_any(),
                    bytes_resp.bind(py).clone().into_any(),
                ],
            )
            .unwrap();

            submit_batch_raw_shm(py, &transport, batch.as_any()).unwrap();

            // Drop all worker cursors & responses; named segments must remain openable for ingress.
            drop(batch);
            drop(reg_resp);
            drop(reg_cursor);
            drop(cap_cursor);
            drop(py_cap);
            drop(anon_resp);
            drop(anon_cursor);
            drop(bytes_resp);
            drop(bytes_cursor);

            let mut frames = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(2);
            while frames.len() < 4 && Instant::now() < deadline {
                if let Some(resp) = pair.response_rings.try_recv_response().unwrap() {
                    frames.push(resp);
                } else {
                    std::thread::yield_now();
                }
            }
            assert_eq!(frames.len(), 4);

            let by_id = |id: u64| frames.iter().find(|f| f.correlation_id == id).unwrap();

            let f11 = by_id(11);
            assert_ne!(f11.flags & FLAG_ARROW_SHM_REF, 0);
            assert_ne!(f11.flags & FLAG_FINAL, 0);
            let desc11 = decode_arrow_shm_ref(&f11.body).unwrap();
            assert_eq!(desc11.shm_name, reg_path);
            assert_eq!(desc11.payload_offset, ShmArrowFrameHeader::SIZE as u64);
            assert_eq!(desc11.payload_len, ipc.len() as u64);
            assert!(desc11.unlink_on_open);
            let opened11 = ShmRegion::open_named(&reg_path, ShmArrowFrameHeader::SIZE + ipc.len())
                .expect("disarmed Region segment must stay openable by ingress");
            // SAFETY: segment is immutable after publication.
            assert_eq!(
                unsafe {
                    &opened11.as_slice()
                        [ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + ipc.len()]
                },
                ipc.as_slice()
            );
            drop(opened11);
            shm_unlink_named(&reg_path).unwrap();

            let f12 = by_id(12);
            assert_ne!(f12.flags & FLAG_ARROW_SHM_REF, 0);
            let desc12 = decode_arrow_shm_ref(&f12.body).unwrap();
            assert_eq!(desc12.shm_name, cap_path);
            assert_eq!(desc12.payload_offset, ShmArrowFrameHeader::SIZE as u64);
            assert_eq!(desc12.payload_len, ipc.len() as u64);
            let opened12 = ShmRegion::open_named(&cap_path, ShmArrowFrameHeader::SIZE + ipc.len())
                .expect("disarmed Capsule segment must stay openable by ingress");
            drop(opened12);
            shm_unlink_named(&cap_path).unwrap();

            let f13 = by_id(13);
            assert_eq!(f13.flags & FLAG_ARROW_SHM_REF, 0);
            assert_eq!(f13.body.as_ref(), ipc.as_slice());

            let f14 = by_id(14);
            assert_eq!(f14.flags & FLAG_ARROW_SHM_REF, 0);
            assert_eq!(f14.body.as_ref(), ipc.as_slice());

            // 5. Duplicate memoryview slices / responses from one cursor: only first claims VASR,
            //    second falls back cleanly to standard VRE2 inline bytes without double-unlink.
            let (dup_path, dup_arc) = make_vtbarrow_file("dup", &ipc);
            let dup_cursor = Py::new(
                py,
                ArrowCursor::from_shm_region(dup_path.clone(), ipc.len(), 4, dup_arc),
            )
            .unwrap();
            let mv = pyo3::types::PyMemoryView::from(dup_cursor.bind(py)).unwrap();
            let slice1 = mv
                .get_item(pyo3::types::PySlice::new(py, 0, 16, 1))
                .unwrap();
            let slice2 = mv
                .get_item(pyo3::types::PySlice::new(py, 16, 32, 1))
                .unwrap();
            let dup_resp1 =
                Py::new(py, Response::new(py, 200, Some(slice1), None, 15).unwrap()).unwrap();
            let dup_resp2 =
                Py::new(py, Response::new(py, 200, Some(slice2), None, 16).unwrap()).unwrap();

            // 6. cursor.release() before submit falls back cleanly to standard VRE2 bytes
            let (rel_path, rel_arc) = make_vtbarrow_file("rel", &ipc);
            let rel_cursor = Py::new(
                py,
                ArrowCursor::from_shm_region(rel_path.clone(), ipc.len(), 4, rel_arc),
            )
            .unwrap();
            let rel_resp = Py::new(
                py,
                Response::new(
                    py,
                    200,
                    Some(rel_cursor.bind(py).clone().into_any()),
                    None,
                    17,
                )
                .unwrap(),
            )
            .unwrap();
            assert!(rel_cursor.get().release(py));
            assert!(!std::path::Path::new(&rel_path).exists());

            // 7. Attached cursor (`ArrowCursor::new`) never hands off or unlinks producer segment
            let (att_path, att_owner_arc) = make_vtbarrow_file("att", &ipc);
            let att_cursor = Py::new(
                py,
                ArrowCursor::new(att_path.clone(), ipc.len(), 4).unwrap(),
            )
            .unwrap();
            let att_resp = Py::new(
                py,
                Response::new(
                    py,
                    200,
                    Some(att_cursor.bind(py).clone().into_any()),
                    None,
                    18,
                )
                .unwrap(),
            )
            .unwrap();

            let batch2 = PyList::new(
                py,
                [
                    dup_resp1.bind(py).clone().into_any(),
                    dup_resp2.bind(py).clone().into_any(),
                    rel_resp.bind(py).clone().into_any(),
                    att_resp.bind(py).clone().into_any(),
                ],
            )
            .unwrap();
            submit_batch_raw_shm(py, &transport, batch2.as_any()).unwrap();
            drop(batch2);
            drop(mv);
            drop(dup_resp1);
            drop(dup_resp2);
            drop(dup_cursor);
            drop(rel_resp);
            drop(rel_cursor);
            drop(att_resp);
            drop(att_cursor);

            let mut frames2 = Vec::new();
            let deadline2 = Instant::now() + Duration::from_secs(2);
            while frames2.len() < 4 && Instant::now() < deadline2 {
                if let Some(resp) = pair.response_rings.try_recv_response().unwrap() {
                    frames2.push(resp);
                } else {
                    std::thread::yield_now();
                }
            }
            assert_eq!(frames2.len(), 4);
            let by_id2 = |id: u64| frames2.iter().find(|f| f.correlation_id == id).unwrap();

            let f15 = by_id2(15);
            assert_ne!(f15.flags & FLAG_ARROW_SHM_REF, 0);
            let desc15 = decode_arrow_shm_ref(&f15.body).unwrap();
            assert_eq!(desc15.shm_name, dup_path);
            assert_eq!(desc15.payload_offset, ShmArrowFrameHeader::SIZE as u64);
            assert_eq!(desc15.payload_len, 16);
            assert!(std::path::Path::new(&dup_path).exists());
            shm_unlink_named(&dup_path).unwrap();

            let f16 = by_id2(16);
            assert_eq!(f16.flags & FLAG_ARROW_SHM_REF, 0);
            assert_eq!(f16.body.as_ref(), &ipc[16..32]);

            let f17 = by_id2(17);
            assert_eq!(f17.flags & FLAG_ARROW_SHM_REF, 0);
            assert_eq!(f17.body.as_ref(), ipc.as_slice());

            let f18 = by_id2(18);
            assert_eq!(f18.flags & FLAG_ARROW_SHM_REF, 0);
            assert_eq!(f18.body.as_ref(), ipc.as_slice());
            assert!(
                std::path::Path::new(&att_path).exists(),
                "attached cursor submit must never unlink producer segment"
            );
            drop(att_owner_arc);
            assert!(!std::path::Path::new(&att_path).exists());
        });
    }

    #[cfg(unix)]
    #[test]
    fn eperm_and_over_64mib_fallback_avoid_shm_response_lock_deadlock() {
        let pair = Arc::new(RingPair::create(RingPairConfig::compact()).expect("create ring pair"));
        let transport = Transport::new_shared_memory(Arc::clone(&pair));

        // 1. Simulated EPERM on overflow response (> xlarge slot) through BOTH submit_shm_raw
        //    and send_shm_batch with normal items before and after the fallback item.
        let overflow_size = pair.max_stream_frame_payload() + 8192;
        let overflow_payload: Vec<u8> = (0..overflow_size).map(|i| (i % 251) as u8).collect();
        let expected_eperm = overflow_payload.clone();

        let reader_pair = Arc::clone(&pair);
        let reader = std::thread::spawn(move || {
            let mut collected: std::collections::HashMap<u64, (u16, Vec<u8>, bool, usize)> =
                std::collections::HashMap::new();
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                let mut drained = false;
                while let Some(frame) = reader_pair.response_rings.try_recv_response().unwrap() {
                    drained = true;
                    let entry = collected
                        .entry(frame.correlation_id)
                        .or_insert_with(|| (frame.status, Vec::new(), false, 0));
                    entry.1.extend_from_slice(&frame.body);
                    entry.3 += 1;
                    if frame.flags & FLAG_FINAL != 0 {
                        entry.2 = true;
                    }
                    if frame.flags & FLAG_STREAMING != 0 && !frame.body.is_empty() {
                        let _ = reader_pair.push_stream_credit(frame.correlation_id, 1);
                    }
                }
                let done_count = collected.values().filter(|v| v.2).count();
                if done_count >= 4 {
                    break;
                }
                if !drained {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            collected
        });

        {
            let _eperm = ForceOverflowEpermGuard::enable();
            Python::attach(|py| {
                // Single submit_shm_raw fallback under EPERM
                ResponseSubmitter::submit_shm_raw(py, &transport, 100, 200, b"", &overflow_payload)
                    .expect("submit_shm_raw EPERM fallback must succeed without deadlock");

                // Batch send_shm_batch with normal item before (101), EPERM fallback item (102),
                // and normal item after (103)
                let views = [
                    ShmBatchView {
                        request_id: 101,
                        status: 201,
                        headers_raw: b"",
                        body: b"before",
                        handoff: None,
                    },
                    ShmBatchView {
                        request_id: 102,
                        status: 200,
                        headers_raw: b"",
                        body: &overflow_payload,
                        handoff: None,
                    },
                    ShmBatchView {
                        request_id: 103,
                        status: 202,
                        headers_raw: b"",
                        body: b"after",
                        handoff: None,
                    },
                ];
                let total = views.iter().map(|v| v.body.len()).sum();
                send_shm_batch(py, &transport, &views, total)
                    .expect("send_shm_batch EPERM fallback must succeed without deadlock");
            });
        }

        let collected = reader.join().unwrap();
        assert_eq!(collected.len(), 4);
        assert!(collected[&100].2);
        assert_eq!(collected[&100].1, expected_eperm);
        assert!(collected[&100].3 >= 2, "EPERM fallback must stream chunks");
        assert_eq!(collected[&101].1, b"before");
        assert_eq!(collected[&102].1, expected_eperm);
        assert_eq!(collected[&103].1, b"after");

        // 2. > MAX_OVERFLOW_RESPONSE_SIZE (64 MiB + 4 KiB) pre-routed fallback in send_shm_batch
        let over_64_len = MAX_OVERFLOW_RESPONSE_SIZE + 4096;
        let over_64_body = vec![0x5Au8; over_64_len];
        let reader_pair2 = Arc::clone(&pair);
        let reader2 = std::thread::spawn(move || {
            let mut sizes: std::collections::HashMap<u64, (usize, bool, bool)> =
                std::collections::HashMap::new();
            let deadline = Instant::now() + Duration::from_secs(15);
            while Instant::now() < deadline {
                let mut drained = false;
                while let Some(frame) = reader_pair2.response_rings.try_recv_response().unwrap() {
                    drained = true;
                    let entry = sizes
                        .entry(frame.correlation_id)
                        .or_insert((0, false, false));
                    entry.0 += frame.body.len();
                    if frame.flags & FLAG_HEADERS_SENT != 0 {
                        entry.1 = true;
                    }
                    if frame.flags & FLAG_FINAL != 0 {
                        entry.2 = true;
                    }
                    if frame.flags & FLAG_STREAMING != 0 && !frame.body.is_empty() {
                        let _ = reader_pair2.push_stream_credit(frame.correlation_id, 1);
                    }
                }
                if sizes.values().filter(|v| v.2).count() >= 3 {
                    break;
                }
                if !drained {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            sizes
        });

        Python::attach(|py| {
            let views = [
                ShmBatchView {
                    request_id: 201,
                    status: 200,
                    headers_raw: b"",
                    body: b"head",
                    handoff: None,
                },
                ShmBatchView {
                    request_id: 202,
                    status: 200,
                    headers_raw: b"",
                    body: &over_64_body,
                    handoff: None,
                },
                ShmBatchView {
                    request_id: 203,
                    status: 200,
                    headers_raw: b"",
                    body: b"tail",
                    handoff: None,
                },
            ];
            let total = views.iter().map(|v| v.body.len()).sum();
            send_shm_batch(py, &transport, &views, total)
                .expect(">64 MiB batch fallback must succeed without deadlock");
        });

        let sizes = reader2.join().unwrap();
        assert_eq!(sizes.get(&201), Some(&(4, false, true)));
        assert_eq!(sizes.get(&202), Some(&(over_64_len, true, true)));
        assert_eq!(sizes.get(&203), Some(&(4, false, true)));
    }
}
