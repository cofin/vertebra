//! Rust-native ASGI 3.0 HTTP protocol state machine (`AsgiProtocol`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use pyo3::exceptions::{
    PyConnectionResetError, PyIOError, PyKeyError, PyRuntimeError, PyTypeError,
};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBool, PyBytes, PyDict, PyList, PyString, PyTuple};

use vertebra_core::ipc::{
    FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
};
use vertebra_core::transport::{BatchSnapshot, decode_headers_raw, push_compact_pair};

use crate::file_io::read_file_range_sync;
use crate::response::Response;
use crate::transport::{
    ResponseSubmitter, closed_streams, shm_transport_initialized, with_buffer_slice,
};

use super::awaitables::{EmptyAwaitable, ValueAwaitable, get_empty_awaitable};
use super::finalize::{
    ERROR_413_BODY, ERROR_413_HEADERS_RAW, ERROR_500_BODY, ERROR_500_HEADERS_RAW,
    FlushedProtocolResponse, PreparedRawBody, is_payload_too_large,
};
use super::scope::mark_immortal_if_supported;

static EMPTY_HTTP_REQUEST_DICT: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();
static HTTP_DISCONNECT_DICT: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();

fn build_http_request_dict<'py>(py: Python<'py>, body: &[u8]) -> PyResult<Bound<'py, PyDict>> {
    if body.is_empty() {
        let tmpl = EMPTY_HTTP_REQUEST_DICT.get_or_try_init(py, || -> PyResult<Py<PyDict>> {
            let d = PyDict::new(py);
            d.set_item(pyo3::intern!(py, "type"), pyo3::intern!(py, "http.request"))?;
            d.set_item(pyo3::intern!(py, "body"), PyBytes::new(py, b""))?;
            d.set_item(pyo3::intern!(py, "more_body"), PyBool::new(py, false))?;
            mark_immortal_if_supported(d.as_any());
            Ok(d.unbind())
        })?;
        return tmpl.bind(py).copy();
    }
    let d = PyDict::new(py);
    d.set_item(pyo3::intern!(py, "type"), pyo3::intern!(py, "http.request"))?;
    d.set_item(pyo3::intern!(py, "body"), PyBytes::new(py, body))?;
    d.set_item(pyo3::intern!(py, "more_body"), PyBool::new(py, false))?;
    Ok(d)
}

fn build_http_disconnect_dict<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
    let tmpl = HTTP_DISCONNECT_DICT.get_or_try_init(py, || -> PyResult<Py<PyDict>> {
        let d = PyDict::new(py);
        d.set_item(
            pyo3::intern!(py, "type"),
            pyo3::intern!(py, "http.disconnect"),
        )?;
        mark_immortal_if_supported(d.as_any());
        Ok(d.unbind())
    })?;
    tmpl.bind(py).copy()
}

pub(crate) enum AsgiBodySource {
    Snapshot {
        batch: Arc<BatchSnapshot>,
        index: usize,
    },
    Owned(Bytes),
}

impl AsgiBodySource {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Snapshot { batch, index } => batch.body(*index),
            Self::Owned(b) => b.as_ref(),
        }
    }
}

#[derive(Default)]
struct AsgiProtocolState {
    body_received: bool,
    started: bool,
    complete: bool,
    submitted: bool,
    immediate_submit: bool,
    streaming: bool,
    stream_closed: bool,
    expects_trailers: bool,
    trailers_done: bool,
    has_content_length: bool,
    registered_disconnect: bool,
    status: u16,
    headers_raw: Vec<u8>,
    trailers_raw: Vec<u8>,
    single_body_py: Option<Py<PyBytes>>,
    body_buf: Vec<u8>,
    disconnect_future: Option<Py<PyAny>>,
    loop_obj: Option<Py<PyAny>>,
}

struct PendingStreamFlush {
    status: u16,
    flags: u16,
    headers_raw: Vec<u8>,
    body: Vec<u8>,
}

#[inline]
fn extract_header_component_bytes<R>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        return f(b.as_bytes());
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return f(s.to_str()?.as_bytes());
    }
    with_buffer_slice(py, obj, f)
}

#[inline]
fn encode_header_pair(
    py: Python<'_>,
    pair: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
) -> PyResult<()> {
    let (k, v) = if let Ok(tup) = pair.cast::<PyTuple>() {
        if tup.len() != 2 {
            return Err(PyTypeError::new_err("header pair must have 2 elements"));
        }
        (tup.get_item(0)?, tup.get_item(1)?)
    } else if let Ok(lst) = pair.cast::<PyList>() {
        if lst.len() != 2 {
            return Err(PyTypeError::new_err("header pair must have 2 elements"));
        }
        (lst.get_item(0)?, lst.get_item(1)?)
    } else {
        (pair.get_item(0)?, pair.get_item(1)?)
    };
    extract_header_component_bytes(py, &k, |kb| {
        if kb.eq_ignore_ascii_case(b"content-length") {
            *has_content_length = true;
        }
        extract_header_component_bytes(py, &v, |vb| {
            push_compact_pair(out, kb, vb);
            Ok(())
        })
    })
}

pub(crate) fn encode_py_headers_into(
    py: Python<'_>,
    headers_obj: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
) -> PyResult<()> {
    if headers_obj.is_none() {
        return Ok(());
    }
    if let Ok(list) = headers_obj.cast::<PyList>() {
        if out.capacity() == 0 && !list.is_empty() {
            out.reserve(list.len() * 32);
        }
        for item in list.iter() {
            encode_header_pair(py, &item, out, has_content_length)?;
        }
        return Ok(());
    }
    if let Ok(tup) = headers_obj.cast::<PyTuple>() {
        if out.capacity() == 0 && !tup.is_empty() {
            out.reserve(tup.len() * 32);
        }
        for item in tup.iter() {
            encode_header_pair(py, &item, out, has_content_length)?;
        }
        return Ok(());
    }
    for item in headers_obj.try_iter()? {
        let item = item?;
        encode_header_pair(py, &item, out, has_content_length)?;
    }
    Ok(())
}

/// Split an SSE field value on CRLF, LF, or standalone CR, preserving trailing empty lines.
fn for_each_sse_line(text: &str, mut emit: impl FnMut(&str)) {
    let bytes = text.as_bytes();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\r' => {
                emit(&text[start..i]);
                if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                    i += 2;
                } else {
                    i += 1;
                }
                start = i;
            }
            b'\n' => {
                emit(&text[start..i]);
                i += 1;
                start = i;
            }
            _ => {
                i += 1;
            }
        }
    }
    emit(&text[start..]);
}

fn encode_sse_message_into(message: &Bound<'_, PyDict>, out: &mut Vec<u8>) -> PyResult<()> {
    let data_opt = message.get_item("data")?;
    let event_opt = message.get_item("event")?;
    let id_opt = message.get_item("id")?;
    let retry_opt = message.get_item("retry")?;
    let comment_opt = message.get_item("comment")?;

    let data_str = match data_opt {
        Some(ref v) if !v.is_none() => Some(v.str()?.to_str()?.to_owned()),
        _ => None,
    };
    let has_event = event_opt.as_ref().is_some_and(|v| !v.is_none());
    let has_id = id_opt.as_ref().is_some_and(|v| !v.is_none());
    let has_retry = retry_opt.as_ref().is_some_and(|v| !v.is_none());
    let has_comment = comment_opt.as_ref().is_some_and(|v| !v.is_none());

    if data_str.as_deref().unwrap_or("").is_empty()
        && !has_event
        && !has_id
        && !has_retry
        && !has_comment
    {
        return Ok(());
    }

    if let Some(ref c) = comment_opt
        && !c.is_none()
    {
        let c_str = c.str()?;
        let s = c_str.to_str()?;
        for_each_sse_line(s, |line| {
            out.extend_from_slice(b": ");
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        });
    }
    if let Some(ref id_v) = id_opt
        && !id_v.is_none()
    {
        let id_s = id_v.str()?;
        let clean: String = id_s
            .to_str()?
            .chars()
            .filter(|&ch| ch != '\r' && ch != '\n' && ch != '\0')
            .collect();
        if !clean.is_empty() {
            out.extend_from_slice(b"id: ");
            out.extend_from_slice(clean.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
    if let Some(ref ev_v) = event_opt
        && !ev_v.is_none()
    {
        let ev_s = ev_v.str()?;
        let clean: String = ev_s
            .to_str()?
            .chars()
            .filter(|&ch| ch != '\r' && ch != '\n' && ch != '\0')
            .collect();
        if !clean.is_empty() {
            out.extend_from_slice(b"event: ");
            out.extend_from_slice(clean.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
    if let Some(ref r_v) = retry_opt
        && let Ok(retry_num) = r_v.extract::<i64>()
        && retry_num >= 0
    {
        out.extend_from_slice(b"retry: ");
        out.extend_from_slice(retry_num.to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if let Some(ref d) = data_str {
        for_each_sse_line(d, |line| {
            out.extend_from_slice(b"data: ");
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        });
    }
    out.extend_from_slice(b"\r\n");
    Ok(())
}

/// Rust-native ASGI 3.0 HTTP protocol state machine (`receive`, `send`).
#[pyclass(name = "AsgiProtocol", frozen, immutable_type)]
pub struct AsgiProtocol {
    body_source: AsgiBodySource,
    request_id: u64,
    direct_submit: bool,
    state: Mutex<AsgiProtocolState>,
    disconnected: AtomicBool,
}

impl AsgiProtocol {
    /// Borrow method, path, and request id for error logging without allocating.
    pub(crate) fn error_context(&self) -> (Option<&str>, Option<&str>, u64) {
        match &self.body_source {
            AsgiBodySource::Snapshot { batch, index } => (
                Some(batch.method(*index)),
                Some(batch.path(*index)),
                self.request_id,
            ),
            AsgiBodySource::Owned(_) => (None, None, self.request_id),
        }
    }

    pub(crate) fn from_batch(
        batch: Arc<BatchSnapshot>,
        index: usize,
        loop_obj: Option<Py<PyAny>>,
    ) -> Self {
        let request_id = batch.node(index).correlation_id;
        Self {
            body_source: AsgiBodySource::Snapshot { batch, index },
            request_id,
            direct_submit: true,
            state: Mutex::new(AsgiProtocolState {
                status: 200,
                immediate_submit: false,
                loop_obj,
                ..AsgiProtocolState::default()
            }),
            disconnected: AtomicBool::new(false),
        }
    }

    #[inline]
    fn materialize_single_into_buf(py: Python<'_>, st: &mut AsgiProtocolState) {
        if let Some(prev_py) = st.single_body_py.take() {
            let bytes_slice = prev_py.bind(py).as_bytes();
            st.body_buf.extend_from_slice(bytes_slice);
        }
    }

    #[inline]
    fn extract_prepared_from_guard(
        request_id: u64,
        st: &mut AsgiProtocolState,
    ) -> FlushedProtocolResponse {
        st.submitted = true;
        let body = if let Some(py_b) = st.single_body_py.take() {
            PreparedRawBody::PyBytes(py_b)
        } else if !st.body_buf.is_empty() {
            PreparedRawBody::Owned(std::mem::take(&mut st.body_buf))
        } else {
            PreparedRawBody::Empty
        };
        FlushedProtocolResponse {
            request_id,
            status: st.status,
            headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
            body,
        }
    }

    #[inline]
    fn prepare_stream_chunk_locked(
        st: &mut AsgiProtocolState,
        chunk: &[u8],
        more_body: bool,
    ) -> PyResult<Option<PendingStreamFlush>> {
        if st.stream_closed {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        if !st.streaming {
            st.streaming = true;
            st.submitted = true;
            let headers_raw = std::mem::take(&mut st.headers_raw);
            let mut flags = FLAG_STREAMING | FLAG_HEADERS_SENT;
            if !more_body {
                st.complete = true;
                if !st.expects_trailers || st.trailers_done {
                    flags |= FLAG_FINAL;
                    st.stream_closed = true;
                }
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags,
                headers_raw,
                body: chunk.to_vec(),
            }));
        }

        if more_body {
            if chunk.is_empty() {
                return Ok(None);
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags: FLAG_STREAMING,
                headers_raw: Vec::new(),
                body: chunk.to_vec(),
            }));
        }

        st.complete = true;
        if st.expects_trailers && !st.trailers_done {
            if chunk.is_empty() {
                return Ok(None);
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags: FLAG_STREAMING,
                headers_raw: Vec::new(),
                body: chunk.to_vec(),
            }));
        }

        st.stream_closed = true;
        Ok(Some(PendingStreamFlush {
            status: st.status,
            flags: FLAG_STREAMING | FLAG_FINAL,
            headers_raw: Vec::new(),
            body: chunk.to_vec(),
        }))
    }

    fn flush_stream_chunk(&self, py: Python<'_>, flush: PendingStreamFlush) -> PyResult<()> {
        if self.disconnected.load(Ordering::Acquire) {
            if let Ok(mut st) = self.state.lock() {
                st.stream_closed = true;
            }
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        match ResponseSubmitter::submit_stream_frame_inner(
            py,
            self.request_id,
            flush.status,
            flush.flags,
            &flush.headers_raw,
            &flush.body,
        ) {
            Ok(()) => Ok(()),
            Err(err) => {
                if err.is_instance_of::<PyConnectionResetError>(py) {
                    if let Ok(mut st) = self.state.lock() {
                        st.stream_closed = true;
                    }
                    let _ = self.notify_disconnect(py);
                }
                Err(err)
            }
        }
    }

    pub(crate) fn take_completed_for_batch(
        &self,
        py: Python<'_>,
        is_return: bool,
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let mut finalize_stream_status: Option<u16> = None;
        let maybe_unary = {
            let Ok(mut st) = self.state.lock() else {
                return Ok(None);
            };
            if st.streaming {
                if is_return && self.direct_submit && !st.stream_closed {
                    st.stream_closed = true;
                    st.complete = true;
                    finalize_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else {
                let ready = if is_return {
                    true
                } else {
                    st.complete && (!st.expects_trailers || st.trailers_done)
                };
                if !ready {
                    st.immediate_submit = true;
                    None
                } else if !st.started {
                    st.submitted = true;
                    Some(FlushedProtocolResponse {
                        request_id: self.request_id,
                        status: 500,
                        headers_raw: Bytes::from_static(ERROR_500_HEADERS_RAW),
                        body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                    })
                } else {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                }
            }
        };
        if let Some(status) = finalize_stream_status {
            closed_streams::forget_stream_with_py(py, self.request_id);
            match ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_FINAL,
                b"",
                b"",
            ) {
                Ok(()) => {}
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                    let _ = self.notify_disconnect(py);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(maybe_unary)
    }

    #[inline]
    pub(crate) fn is_streaming_open(&self) -> bool {
        self.state
            .lock()
            .is_ok_and(|st| st.streaming && !st.stream_closed)
    }

    pub(crate) fn take_error_for_batch(
        &self,
        py: Python<'_>,
        err: &PyErr,
    ) -> Option<FlushedProtocolResponse> {
        let payload_too_large = is_payload_too_large(py, err);
        let mut error_stream_status: Option<u16> = None;
        let maybe_unary = {
            let mut st = self.state.lock().ok()?;
            if st.streaming {
                if self.direct_submit && !st.stream_closed {
                    st.stream_closed = true;
                    error_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else if payload_too_large {
                if st.started {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                } else {
                    st.submitted = true;
                    Some(FlushedProtocolResponse {
                        request_id: self.request_id,
                        status: 413,
                        headers_raw: Bytes::from_static(ERROR_413_HEADERS_RAW),
                        body: PreparedRawBody::Owned(ERROR_413_BODY.to_vec()),
                    })
                }
            } else {
                st.submitted = true;
                Some(FlushedProtocolResponse {
                    request_id: self.request_id,
                    status: 500,
                    headers_raw: Bytes::from_static(ERROR_500_HEADERS_RAW),
                    body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                })
            }
        };
        if let Some(status) = error_stream_status {
            closed_streams::forget_stream_with_py(py, self.request_id);
            let _ = ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_ERROR,
                b"",
                b"",
            );
        }
        maybe_unary
    }

    pub(crate) fn finalize_async_return(&self, py: Python<'_>) -> PyResult<()> {
        let mut finalize_stream_status: Option<u16> = None;
        let maybe_resp = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            if !self.direct_submit {
                None
            } else if st.streaming {
                if !st.stream_closed {
                    st.stream_closed = true;
                    st.complete = true;
                    finalize_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else if !st.started {
                st.submitted = true;
                Some(FlushedProtocolResponse {
                    request_id: self.request_id,
                    status: 500,
                    headers_raw: Bytes::from_static(ERROR_500_HEADERS_RAW),
                    body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                })
            } else {
                Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
            }
        };
        if let Some(status) = finalize_stream_status {
            closed_streams::forget_stream_with_py(py, self.request_id);
            match ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_FINAL,
                b"",
                b"",
            ) {
                Ok(()) => {}
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                    let _ = self.notify_disconnect(py);
                }
                Err(err) => return Err(err),
            }
            return Ok(());
        }
        if let Some(flushed) = maybe_resp {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }
        Ok(())
    }

    pub(crate) fn finalize_async_error(&self, py: Python<'_>) -> PyResult<()> {
        self.finalize_async_error_status(py, false)
    }

    pub(crate) fn finalize_async_error_status(
        &self,
        py: Python<'_>,
        payload_too_large: bool,
    ) -> PyResult<()> {
        let mut error_stream_status: Option<u16> = None;
        let maybe_resp = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            if !self.direct_submit {
                None
            } else if st.streaming {
                if !st.stream_closed {
                    st.stream_closed = true;
                    error_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else if payload_too_large {
                if st.started {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                } else {
                    st.submitted = true;
                    Some(FlushedProtocolResponse {
                        request_id: self.request_id,
                        status: 413,
                        headers_raw: Bytes::from_static(ERROR_413_HEADERS_RAW),
                        body: PreparedRawBody::Owned(ERROR_413_BODY.to_vec()),
                    })
                }
            } else {
                st.submitted = true;
                Some(FlushedProtocolResponse {
                    request_id: self.request_id,
                    status: 500,
                    headers_raw: Bytes::from_static(ERROR_500_HEADERS_RAW),
                    body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                })
            }
        };
        if let Some(status) = error_stream_status {
            closed_streams::forget_stream_with_py(py, self.request_id);
            let _ = ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_ERROR,
                b"",
                b"",
            );
            return Ok(());
        }
        if let Some(flushed) = maybe_resp {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }
        Ok(())
    }
}

#[pymethods]
impl AsgiProtocol {
    #[new]
    #[pyo3(signature = (body=None, request_id=0, *, direct_submit=false, loop_obj=None))]
    pub fn py_new(
        py: Python<'_>,
        body: Option<&Bound<'_, PyAny>>,
        request_id: u64,
        direct_submit: bool,
        loop_obj: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let owned = match body {
            Some(b) if !b.is_none() => crate::response::extract_buffer_bytes(py, b)?,
            _ => Bytes::new(),
        };
        Ok(Self {
            body_source: AsgiBodySource::Owned(owned),
            request_id,
            direct_submit,
            state: Mutex::new(AsgiProtocolState {
                status: 200,
                immediate_submit: direct_submit,
                loop_obj,
                ..AsgiProtocolState::default()
            }),
            disconnected: AtomicBool::new(false),
        })
    }

    pub fn receive(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
        if !st.body_received {
            st.body_received = true;
            drop(st);
            let msg = build_http_request_dict(py, self.body_source.as_slice())?;
            return Ok(ValueAwaitable::with_value(py, msg.into_any().unbind())?.into_any());
        }

        if self.disconnected.load(Ordering::Acquire) {
            drop(st);
            let disc = build_http_disconnect_dict(py)?;
            return Ok(ValueAwaitable::with_value(py, disc.into_any().unbind())?.into_any());
        }

        if let Some(ref fut) = st.disconnect_future {
            return Ok(fut.clone_ref(py));
        }

        let fut = if let Some(ref lp) = st.loop_obj {
            lp.bind(py)
                .call_method0(pyo3::intern!(py, "create_future"))?
        } else {
            let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
            let lp = asyncio.call_method0(pyo3::intern!(py, "get_running_loop"))?;
            lp.call_method0(pyo3::intern!(py, "create_future"))?
        };
        let fut_py = fut.unbind();
        st.disconnect_future = Some(fut_py.clone_ref(py));
        Ok(fut_py)
    }

    pub fn body_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.body_source.as_slice())
    }

    pub fn __call__(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        message: &Bound<'_, PyDict>,
    ) -> PyResult<Py<PyAny>> {
        slf.get().send_with_ref(py, message, slf)
    }

    #[pyo3(signature = (status, headers=None, body=None))]
    pub fn send_raw_response(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Option<&Bound<'_, PyAny>>,
        body: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<EmptyAwaitable>> {
        let mut immediate_flush: Option<FlushedProtocolResponse> = None;
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            if st.started {
                return Err(PyRuntimeError::new_err(
                    "Duplicate 'http.response.start' message",
                ));
            }
            st.started = true;
            st.complete = true;
            st.status = status;
            if let Some(hdrs) = headers {
                let mut has_cl = st.has_content_length;
                encode_py_headers_into(py, hdrs, &mut st.headers_raw, &mut has_cl)?;
                st.has_content_length = has_cl;
            }
            if let Some(body_obj) = body
                && !body_obj.is_none()
            {
                if let Ok(py_b) = body_obj.cast::<PyBytes>() {
                    if !py_b.as_bytes().is_empty() {
                        st.single_body_py = Some(py_b.clone().unbind());
                    }
                } else {
                    with_buffer_slice(py, body_obj, |slice| {
                        if !slice.is_empty() {
                            st.body_buf.extend_from_slice(slice);
                        }
                        Ok(())
                    })?;
                }
            }
            if self.direct_submit && st.immediate_submit && !st.submitted {
                immediate_flush = Some(Self::extract_prepared_from_guard(self.request_id, &mut st));
            }
        }
        if let Some(flushed) = immediate_flush {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }
        get_empty_awaitable(py)
    }

    pub fn send(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        message: &Bound<'_, PyDict>,
    ) -> PyResult<Py<PyAny>> {
        slf.get().send_with_ref(py, message, slf)
    }

    pub fn notify_disconnect(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnected.store(true, Ordering::Release);
        let maybe_fut = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            st.disconnect_future.take()
        };
        if let Some(fut) = maybe_fut {
            let disc = build_http_disconnect_dict(py)?;
            let _ = fut
                .bind(py)
                .call_method1(pyo3::intern!(py, "set_result"), (disc,));
        }
        Ok(())
    }

    #[getter]
    pub fn started(&self) -> bool {
        self.state.lock().is_ok_and(|st| st.started)
    }

    #[getter]
    pub fn complete(&self) -> bool {
        self.state.lock().is_ok_and(|st| st.complete)
    }

    #[getter]
    pub fn status(&self) -> u16 {
        self.state.lock().map_or(200, |st| st.status)
    }

    pub fn take_response(&self, py: Python<'_>) -> PyResult<Response> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
        if !st.started {
            return Err(PyRuntimeError::new_err(
                "ASGI application did not send 'http.response.start' before completing",
            ));
        }
        let body = if let Some(py_b) = st.single_body_py.take() {
            Bytes::copy_from_slice(py_b.bind(py).as_bytes())
        } else {
            Bytes::from(std::mem::take(&mut st.body_buf))
        };
        let headers = decode_headers_raw(&st.headers_raw);
        st.headers_raw.clear();
        Ok(Response {
            status: st.status,
            body,
            headers,
            request_id: self.request_id,
        })
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(st) = self.state.try_lock() {
            visit.call(&st.single_body_py)?;
            visit.call(&st.disconnect_future)?;
            visit.call(&st.loop_obj)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let (single_body, disconnect_future, loop_obj) = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                st.single_body_py.take(),
                st.disconnect_future.take(),
                st.loop_obj.take(),
            )
        };
        drop((single_body, disconnect_future, loop_obj));
    }
}

impl AsgiProtocol {
    fn send_with_ref(
        &self,
        py: Python<'_>,
        message: &Bound<'_, PyDict>,
        slf: &Bound<'_, Self>,
    ) -> PyResult<Py<PyAny>> {
        let type_obj = message
            .get_item(pyo3::intern!(py, "type"))?
            .ok_or_else(|| PyKeyError::new_err("type"))?;
        let msg_type = type_obj.cast::<PyString>()?.to_str()?;

        let mut immediate_flush: Option<FlushedProtocolResponse> = None;
        let mut stream_flushes: [Option<PendingStreamFlush>; 2] = [None, None];
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;

            match msg_type {
                "http.response.start" => {
                    if st.started {
                        return Err(PyRuntimeError::new_err(
                            "Duplicate 'http.response.start' message",
                        ));
                    }
                    st.started = true;
                    let status_obj = message
                        .get_item(pyo3::intern!(py, "status"))?
                        .ok_or_else(|| PyKeyError::new_err("status"))?;
                    st.status = status_obj.extract::<u16>()?;
                    if let Some(tr) = message.get_item(pyo3::intern!(py, "trailers"))? {
                        st.expects_trailers = tr.is_truthy()?;
                    }
                    if let Some(hdrs) = message.get_item(pyo3::intern!(py, "headers"))? {
                        let mut has_cl = st.has_content_length;
                        encode_py_headers_into(py, &hdrs, &mut st.headers_raw, &mut has_cl)?;
                        st.has_content_length = has_cl;
                    }
                }
                "http.response.body" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.body' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.body' after response was already complete",
                        ));
                    }
                    let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                        Some(v) => v.is_truthy()?,
                        None => false,
                    };
                    if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                        let body_item = message.get_item(pyo3::intern!(py, "body"))?;
                        stream_flushes[0] = match body_item {
                            Some(ref body_obj) if !body_obj.is_none() => {
                                with_buffer_slice(py, body_obj, |slice| {
                                    Self::prepare_stream_chunk_locked(&mut st, slice, more_body)
                                })?
                            }
                            _ => Self::prepare_stream_chunk_locked(&mut st, b"", more_body)?,
                        };
                    } else {
                        if let Some(body_obj) = message.get_item(pyo3::intern!(py, "body"))?
                            && !body_obj.is_none()
                        {
                            if !more_body && st.body_buf.is_empty() && st.single_body_py.is_none() {
                                if let Ok(py_b) = body_obj.cast::<PyBytes>() {
                                    if !py_b.as_bytes().is_empty() {
                                        st.single_body_py = Some(py_b.clone().unbind());
                                    }
                                } else {
                                    with_buffer_slice(py, &body_obj, |slice| {
                                        if !slice.is_empty() {
                                            st.body_buf.extend_from_slice(slice);
                                        }
                                        Ok(())
                                    })?;
                                }
                            } else {
                                Self::materialize_single_into_buf(py, &mut st);
                                with_buffer_slice(py, &body_obj, |slice| {
                                    if !slice.is_empty() {
                                        st.body_buf.extend_from_slice(slice);
                                    }
                                    Ok(())
                                })?;
                            }
                        }
                        if !more_body {
                            st.complete = true;
                            if self.direct_submit
                                && st.immediate_submit
                                && !st.submitted
                                && (!st.expects_trailers || st.trailers_done)
                            {
                                immediate_flush = Some(Self::extract_prepared_from_guard(
                                    self.request_id,
                                    &mut st,
                                ));
                            }
                        }
                    }
                }
                "http.response.zerocopysend" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.zerocopysend' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.zerocopysend' after response was already complete",
                        ));
                    }
                    let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                        Some(v) => v.is_truthy()?,
                        None => false,
                    };
                    if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                        let buf_item = message.get_item(pyo3::intern!(py, "buffer"))?;
                        stream_flushes[0] = match buf_item {
                            Some(ref buf_obj) if !buf_obj.is_none() => {
                                with_buffer_slice(py, buf_obj, |slice| {
                                    Self::prepare_stream_chunk_locked(&mut st, slice, more_body)
                                })?
                            }
                            _ => Self::prepare_stream_chunk_locked(&mut st, b"", more_body)?,
                        };
                    } else {
                        if let Some(buf_obj) = message.get_item(pyo3::intern!(py, "buffer"))?
                            && !buf_obj.is_none()
                        {
                            Self::materialize_single_into_buf(py, &mut st);
                            with_buffer_slice(py, &buf_obj, |slice| {
                                if !slice.is_empty() {
                                    st.body_buf.extend_from_slice(slice);
                                }
                                Ok(())
                            })?;
                        }
                        if !more_body {
                            st.complete = true;
                            if self.direct_submit
                                && st.immediate_submit
                                && !st.submitted
                                && (!st.expects_trailers || st.trailers_done)
                            {
                                immediate_flush = Some(Self::extract_prepared_from_guard(
                                    self.request_id,
                                    &mut st,
                                ));
                            }
                        }
                    }
                }
                "http.response.pathsend" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.pathsend' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.pathsend' after response was already complete",
                        ));
                    }
                    let path_obj = message
                        .get_item(pyo3::intern!(py, "path"))?
                        .ok_or_else(|| PyKeyError::new_err("path"))?;
                    let path_buf: std::path::PathBuf = path_obj.extract()?;
                    let path_str = path_buf.to_string_lossy().into_owned();
                    drop(st);
                    let path_clone = path_str.clone();
                    let file_bytes = py
                        .detach(|| read_file_range_sync(&path_clone, None, None))
                        .map_err(|e| {
                            PyIOError::new_err(format!("failed to read file {path_str}: {e}"))
                        })?;

                    let mut st_after = self
                        .state
                        .lock()
                        .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
                    if st_after.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.pathsend' after response was already complete",
                        ));
                    }
                    if self.direct_submit && (st_after.streaming || st_after.expects_trailers) {
                        stream_flushes[0] =
                            Self::prepare_stream_chunk_locked(&mut st_after, &file_bytes, false)?;
                        drop(st_after);
                        if let Some(flush) = stream_flushes[0].take() {
                            self.flush_stream_chunk(py, flush)?;
                        }
                        return Ok(get_empty_awaitable(py)?.into_any());
                    }
                    Self::materialize_single_into_buf(py, &mut st_after);
                    if !st_after.has_content_length {
                        let cl_val = file_bytes.len().to_string();
                        push_compact_pair(
                            &mut st_after.headers_raw,
                            b"content-length",
                            cl_val.as_bytes(),
                        );
                        st_after.has_content_length = true;
                    }
                    st_after.body_buf.extend_from_slice(&file_bytes);
                    st_after.complete = true;
                    if self.direct_submit
                        && st_after.immediate_submit
                        && !st_after.submitted
                        && (!st_after.expects_trailers || st_after.trailers_done)
                    {
                        immediate_flush = Some(Self::extract_prepared_from_guard(
                            self.request_id,
                            &mut st_after,
                        ));
                    }
                    drop(st_after);
                    if let Some(flushed) = immediate_flush {
                        ResponseSubmitter::submit_raw_inner(
                            py,
                            flushed.request_id,
                            flushed.status,
                            &flushed.headers_raw,
                            flushed.body.as_slice(py),
                        )?;
                    }
                    return Ok(get_empty_awaitable(py)?.into_any());
                }
                "http.response.trailers" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.trailers' before 'http.response.start'",
                        ));
                    }
                    if st.trailers_done {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.trailers' after trailers were already complete",
                        ));
                    }
                    if let Some(hdrs) = message.get_item(pyo3::intern!(py, "headers"))? {
                        let mut has_cl = false;
                        encode_py_headers_into(py, &hdrs, &mut st.trailers_raw, &mut has_cl)?;
                    }
                    let more_trailers =
                        match message.get_item(pyo3::intern!(py, "more_trailers"))? {
                            Some(v) => v.is_truthy()?,
                            None => false,
                        };
                    if !more_trailers {
                        st.trailers_done = true;
                        st.complete = true;
                        if self.direct_submit {
                            if st.stream_closed {
                                return Err(PyConnectionResetError::new_err(
                                    "stream closed by peer",
                                ));
                            }
                            let mut slot = 0usize;
                            if !st.streaming {
                                st.streaming = true;
                                st.submitted = true;
                                stream_flushes[slot] = Some(PendingStreamFlush {
                                    status: st.status,
                                    flags: FLAG_STREAMING | FLAG_HEADERS_SENT,
                                    headers_raw: std::mem::take(&mut st.headers_raw),
                                    body: Vec::new(),
                                });
                                slot += 1;
                            }
                            st.submitted = true;
                            st.stream_closed = true;
                            stream_flushes[slot] = Some(PendingStreamFlush {
                                status: st.status,
                                flags: FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL,
                                headers_raw: std::mem::take(&mut st.trailers_raw),
                                body: Vec::new(),
                            });
                        }
                    }
                }
                "http.response.sse" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.sse' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.sse' after response was already complete",
                        ));
                    }
                    let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                        Some(v) => v.is_truthy()?,
                        None => false,
                    };
                    if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                        let mut sse_buf = Vec::new();
                        encode_sse_message_into(message, &mut sse_buf)?;
                        stream_flushes[0] =
                            Self::prepare_stream_chunk_locked(&mut st, &sse_buf, more_body)?;
                    } else {
                        Self::materialize_single_into_buf(py, &mut st);
                        encode_sse_message_into(message, &mut st.body_buf)?;
                        if !more_body {
                            st.complete = true;
                            if self.direct_submit
                                && st.immediate_submit
                                && !st.submitted
                                && (!st.expects_trailers || st.trailers_done)
                            {
                                immediate_flush = Some(Self::extract_prepared_from_guard(
                                    self.request_id,
                                    &mut st,
                                ));
                            }
                        }
                    }
                }
                other => {
                    return Err(PyRuntimeError::new_err(format!(
                        "Unexpected ASGI send message type: {other:?}"
                    )));
                }
            }
        }

        let has_stream_flush = stream_flushes.iter().any(Option::is_some);
        for flush in stream_flushes.into_iter().flatten() {
            self.flush_stream_chunk(py, flush)?;
        }

        if let Some(flushed) = immediate_flush {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }

        if has_stream_flush && self.direct_submit && shm_transport_initialized() {
            let (is_done, need_register, cached_loop) = {
                let st = self
                    .state
                    .lock()
                    .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
                (
                    st.complete || st.stream_closed,
                    !st.registered_disconnect,
                    st.loop_obj.as_ref().map(|l| l.clone_ref(py)),
                )
            };
            if is_done {
                closed_streams::forget_stream_with_py(py, self.request_id);
            } else {
                let loop_bound = if let Some(lp) = cached_loop {
                    lp.into_bound(py)
                } else {
                    let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
                    let lp = asyncio.call_method0(pyo3::intern!(py, "get_running_loop"))?;
                    if let Ok(mut st) = self.state.lock()
                        && st.loop_obj.is_none()
                    {
                        st.loop_obj = Some(lp.clone().unbind());
                    }
                    lp
                };
                if need_register {
                    let cb = slf
                        .getattr(pyo3::intern!(py, "notify_disconnect"))?
                        .unbind();
                    match closed_streams::register_disconnect_callback(
                        py,
                        self.request_id,
                        &loop_bound,
                        cb,
                    ) {
                        Ok(()) => {
                            if let Ok(mut st) = self.state.lock() {
                                st.registered_disconnect = true;
                            }
                        }
                        Err(err) => {
                            if let Ok(mut st) = self.state.lock() {
                                st.stream_closed = true;
                            }
                            return Err(err);
                        }
                    }
                }
                if let Some(fut) =
                    closed_streams::wait_credit_future(py, self.request_id, &loop_bound)?
                {
                    return Ok(fut);
                }
            }
        }

        Ok(get_empty_awaitable(py)?.into_any())
    }
}
