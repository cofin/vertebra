//! Rust-native ASGI 3.0 HTTP protocol state machine (`AsgiProtocol`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use pyo3::exceptions::{
    PyConnectionResetError, PyIOError, PyKeyError, PyRuntimeError, PyTypeError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBool, PyBytes, PyDict, PyList, PyString, PyTuple};

use vertebra_core::ipc::{
    FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
};
use vertebra_core::transport::{BatchSnapshot, decode_headers_raw, push_compact_pair};

use super::channel::encode_sse_message_into;
use crate::response::Response;
use crate::response::read_file_range_sync;
use crate::transport::{
    ResponseSubmitter, closed_streams, shm_transport_initialized, with_buffer_slice,
};

use super::awaitables::{EmptyAwaitable, ValueAwaitable, get_empty_awaitable};
use super::finalize::{
    ERROR_413_BODY, ERROR_413_HEADERS_RAW, FlushedProtocolResponse, PreparedRawBody,
    is_payload_too_large,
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

#[derive(Clone)]
pub(crate) enum AsgiBodySource {
    Snapshot {
        batch: Arc<BatchSnapshot>,
        index: usize,
    },
    Owned(Bytes),
}

impl AsgiBodySource {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Snapshot { batch, index } => batch.body(*index),
            Self::Owned(b) => b.as_ref(),
        }
    }

    #[inline]
    pub(crate) fn error_context(&self, request_id: u64) -> (Option<&str>, Option<&str>, u64) {
        match self {
            Self::Snapshot { batch, index } => (
                Some(batch.method(*index)),
                Some(batch.path(*index)),
                request_id,
            ),
            Self::Owned(_) => (None, None, request_id),
        }
    }
}

pub(crate) fn create_loop_future<'py>(
    py: Python<'py>,
    cached_loop: Option<&Py<PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    if let Some(lp) = cached_loop {
        lp.bind(py).call_method0(pyo3::intern!(py, "create_future"))
    } else {
        super::batch::asyncio_get_running_loop(py)?.call_method0(pyo3::intern!(py, "create_future"))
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
    body: PreparedRawBody,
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
fn extract_header_pair<'py>(
    pair: &Bound<'py, PyAny>,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyAny>)> {
    if let Ok(tup) = pair.cast::<PyTuple>() {
        if tup.len() != 2 {
            return Err(PyTypeError::new_err("header pair must have 2 elements"));
        }
        Ok((tup.get_item(0)?, tup.get_item(1)?))
    } else if let Ok(lst) = pair.cast::<PyList>() {
        if lst.len() != 2 {
            return Err(PyTypeError::new_err("header pair must have 2 elements"));
        }
        Ok((lst.get_item(0)?, lst.get_item(1)?))
    } else {
        Ok((pair.get_item(0)?, pair.get_item(1)?))
    }
}

pub(crate) fn for_each_py_header_pair<'py>(
    headers_obj: &Bound<'py, PyAny>,
    out: &mut Vec<u8>,
    mut on_pair: impl FnMut(&Bound<'py, PyAny>, &Bound<'py, PyAny>, &mut Vec<u8>) -> PyResult<()>,
) -> PyResult<()> {
    if headers_obj.is_none() {
        return Ok(());
    }
    if let Ok(list) = headers_obj.cast::<PyList>() {
        if out.capacity() == 0 && !list.is_empty() {
            out.reserve(list.len() * 32);
        }
        for item in list.iter() {
            let (k, v) = extract_header_pair(&item)?;
            on_pair(&k, &v, out)?;
        }
        return Ok(());
    }
    if let Ok(tup) = headers_obj.cast::<PyTuple>() {
        if out.capacity() == 0 && !tup.is_empty() {
            out.reserve(tup.len() * 32);
        }
        for item in tup.iter() {
            let (k, v) = extract_header_pair(&item)?;
            on_pair(&k, &v, out)?;
        }
        return Ok(());
    }
    for item in headers_obj.try_iter()? {
        let item = item?;
        let (k, v) = extract_header_pair(&item)?;
        on_pair(&k, &v, out)?;
    }
    Ok(())
}

pub(crate) fn encode_py_headers_into(
    py: Python<'_>,
    headers_obj: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
) -> PyResult<()> {
    for_each_py_header_pair(headers_obj, out, |k, v, buf| {
        extract_header_component_bytes(py, k, |kb| {
            extract_header_component_bytes(py, v, |vb| {
                if !push_compact_pair(buf, kb, vb) {
                    return Err(PyValueError::new_err("header exceeds compact wire limits"));
                }
                if kb.eq_ignore_ascii_case(b"content-length") {
                    *has_content_length = true;
                }
                Ok(())
            })
        })
    })
}

/// Rust-native ASGI 3.0 HTTP protocol state machine (`receive`, `send`).
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "AsgiProtocol", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "AsgiProtocol", frozen, immutable_type)
)]
pub struct AsgiProtocol {
    body_source: AsgiBodySource,
    request_id: u64,
    direct_submit: bool,
    state: Mutex<AsgiProtocolState>,
    disconnected: AtomicBool,
}

impl AsgiProtocol {
    #[inline]
    fn lock_state(&self) -> PyResult<MutexGuard<'_, AsgiProtocolState>> {
        self.state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))
    }

    #[inline]
    fn ensure_body_writable(st: &AsgiProtocolState, msg_type: &str) -> PyResult<()> {
        if !st.started {
            return Err(PyRuntimeError::new_err(format!(
                "Received '{msg_type}' before 'http.response.start'"
            )));
        }
        if st.complete {
            return Err(PyRuntimeError::new_err(format!(
                "Received '{msg_type}' after response was already complete"
            )));
        }
        Ok(())
    }

    #[inline]
    fn finish_unary_body_locked(
        &self,
        st: &mut AsgiProtocolState,
    ) -> Option<FlushedProtocolResponse> {
        st.complete = true;
        if self.direct_submit
            && st.immediate_submit
            && !st.submitted
            && (!st.expects_trailers || st.trailers_done)
        {
            Some(Self::extract_prepared_from_guard(self.request_id, st))
        } else {
            None
        }
    }

    /// Borrow method, path, and request id for error logging without allocating.
    pub(crate) fn error_context(&self) -> (Option<&str>, Option<&str>, u64) {
        self.body_source.error_context(self.request_id)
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
        body: PreparedRawBody,
        body_empty: bool,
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
                body,
            }));
        }

        if more_body {
            if body_empty {
                return Ok(None);
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags: FLAG_STREAMING,
                headers_raw: Vec::new(),
                body,
            }));
        }

        st.complete = true;
        if st.expects_trailers && !st.trailers_done {
            if body_empty {
                return Ok(None);
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags: FLAG_STREAMING,
                headers_raw: Vec::new(),
                body,
            }));
        }

        st.stream_closed = true;
        Ok(Some(PendingStreamFlush {
            status: st.status,
            flags: FLAG_STREAMING | FLAG_FINAL,
            headers_raw: Vec::new(),
            body,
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
            flush.body.as_slice(py),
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

    fn take_completed_locked(
        &self,
        py: Python<'_>,
        mut st: MutexGuard<'_, AsgiProtocolState>,
        is_return: bool,
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let mut finalize_stream_status: Option<u16> = None;
        let maybe_unary = {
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
                    Some(FlushedProtocolResponse::error_500(self.request_id))
                } else {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                }
            }
        };
        drop(st);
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

    pub(crate) fn take_completed_for_batch(
        &self,
        py: Python<'_>,
        is_return: bool,
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let Ok(st) = self.state.lock() else {
            return Ok(None);
        };
        self.take_completed_locked(py, st, is_return)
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
        self.take_error_status_for_batch(py, is_payload_too_large(py, err))
            .ok()
            .flatten()
    }

    fn take_error_status_for_batch(
        &self,
        py: Python<'_>,
        payload_too_large: bool,
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let mut error_stream_status: Option<u16> = None;
        let maybe_unary = {
            let mut st = self.lock_state()?;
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
                    Some(FlushedProtocolResponse::static_error(
                        self.request_id,
                        413,
                        ERROR_413_HEADERS_RAW,
                        ERROR_413_BODY,
                    ))
                }
            } else {
                st.submitted = true;
                Some(FlushedProtocolResponse::error_500(self.request_id))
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
        Ok(maybe_unary)
    }

    pub(crate) fn finalize_async_return(&self, py: Python<'_>) -> PyResult<()> {
        if !self.direct_submit {
            return Ok(());
        }
        let st = self.lock_state()?;
        if let Some(flushed) = self.take_completed_locked(py, st, true)? {
            flushed.submit_raw(py)?;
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
        if !self.direct_submit {
            return Ok(());
        }
        if let Some(flushed) = self.take_error_status_for_batch(py, payload_too_large)? {
            flushed.submit_raw(py)?;
        }
        Ok(())
    }
}

#[pymethods]
impl AsgiProtocol {
    #[new]
    #[pyo3(signature = (body=None, request_id=0, *, direct_submit=false, loop_obj=None))]
    pub fn py_new<'py>(
        py: Python<'py>,
        body: Option<&Bound<'_, PyAny>>,
        request_id: u64,
        direct_submit: bool,
        loop_obj: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
        let owned = match body {
            Some(b) if !b.is_none() => crate::response::extract_buffer_bytes(py, b)?,
            _ => Bytes::new(),
        };
        crate::request::new_gc_tracked(
            py,
            Self {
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
            },
        )
    }

    pub fn receive(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let mut st = self.lock_state()?;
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

        let fut_py = create_loop_future(py, st.loop_obj.as_ref())?.unbind();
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
        if self.lock_state()?.started {
            return Err(PyRuntimeError::new_err(
                "Duplicate 'http.response.start' message",
            ));
        }
        let mut headers_raw = Vec::new();
        let mut has_cl = false;
        if let Some(hdrs) = headers {
            encode_py_headers_into(py, hdrs, &mut headers_raw, &mut has_cl)?;
        }
        let (prepared_py_bytes, prepared_buf) = if let Some(body_obj) = body
            && !body_obj.is_none()
        {
            if let Ok(py_b) = body_obj.cast::<PyBytes>() {
                if py_b.as_bytes().is_empty() {
                    (None, None)
                } else {
                    (Some(py_b.clone().unbind()), None)
                }
            } else {
                let owned = crate::response::extract_byte_buffer(py, body_obj)?;
                if owned.is_empty() {
                    (None, None)
                } else {
                    (None, Some(owned))
                }
            }
        } else {
            (None, None)
        };
        let mut immediate_flush: Option<FlushedProtocolResponse> = None;
        {
            let mut st = self.lock_state()?;
            if st.started {
                return Err(PyRuntimeError::new_err(
                    "Duplicate 'http.response.start' message",
                ));
            }
            st.started = true;
            st.complete = true;
            st.status = status;
            if !headers_raw.is_empty() {
                st.headers_raw = headers_raw;
            }
            if has_cl {
                st.has_content_length = true;
            }
            if let Some(py_b) = prepared_py_bytes {
                st.single_body_py = Some(py_b);
            } else if let Some(owned) = prepared_buf {
                if st.body_buf.is_empty() {
                    st.body_buf = Vec::from(owned);
                } else {
                    st.body_buf.extend_from_slice(&owned);
                }
            }
            if self.direct_submit && st.immediate_submit && !st.submitted {
                immediate_flush = Some(Self::extract_prepared_from_guard(self.request_id, &mut st));
            }
        }
        if let Some(flushed) = immediate_flush {
            flushed.submit_raw(py)?;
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
            let mut st = self.lock_state()?;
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
        let mut st = self.lock_state()?;
        if !st.started {
            return Err(PyRuntimeError::new_err(
                "ASGI application did not send 'http.response.start' before completing",
            ));
        }
        let body = if let Some(py_b) = st.single_body_py.take() {
            crate::transport::extract_pybytes_into_bytes(py_b.bind(py))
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
            arrow_shm_handoff: None,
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
        let mut post_stream_shm: Option<(bool, bool, Option<Py<PyAny>>)> = None;

        match msg_type {
            "http.response.start" => {
                if self.lock_state()?.started {
                    return Err(PyRuntimeError::new_err(
                        "Duplicate 'http.response.start' message",
                    ));
                }
                let status_obj = message
                    .get_item(pyo3::intern!(py, "status"))?
                    .ok_or_else(|| PyKeyError::new_err("status"))?;
                let status = status_obj.extract::<u16>()?;
                let expects_trailers = match message.get_item(pyo3::intern!(py, "trailers"))? {
                    Some(tr) => tr.is_truthy()?,
                    None => false,
                };
                let mut headers_raw = Vec::new();
                let mut has_cl = false;
                if let Some(hdrs) = message.get_item(pyo3::intern!(py, "headers"))? {
                    encode_py_headers_into(py, &hdrs, &mut headers_raw, &mut has_cl)?;
                }
                let mut st = self.lock_state()?;
                if st.started {
                    return Err(PyRuntimeError::new_err(
                        "Duplicate 'http.response.start' message",
                    ));
                }
                st.started = true;
                st.status = status;
                st.expects_trailers = expects_trailers;
                if !headers_raw.is_empty() {
                    st.headers_raw = headers_raw;
                }
                if has_cl {
                    st.has_content_length = true;
                }
            }
            "http.response.body" | "http.response.zerocopysend" => {
                {
                    let st = self.lock_state()?;
                    Self::ensure_body_writable(&st, msg_type)?;
                }
                let is_zerocopy = msg_type == "http.response.zerocopysend";
                let payload_key = if is_zerocopy {
                    pyo3::intern!(py, "buffer")
                } else {
                    pyo3::intern!(py, "body")
                };
                let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                    Some(v) => v.is_truthy()?,
                    None => false,
                };
                let payload_item = message.get_item(payload_key)?;
                let (prepared_body, body_empty) = match payload_item {
                    Some(ref obj) if !obj.is_none() => {
                        if let Ok(py_b) = obj.cast::<PyBytes>() {
                            if py_b.as_bytes().is_empty() {
                                (PreparedRawBody::Empty, true)
                            } else {
                                (PreparedRawBody::PyBytes(py_b.clone().unbind()), false)
                            }
                        } else {
                            let owned = crate::response::extract_byte_buffer(py, obj)?;
                            if owned.is_empty() {
                                (PreparedRawBody::Empty, true)
                            } else {
                                (PreparedRawBody::Shared(owned), false)
                            }
                        }
                    }
                    _ => (PreparedRawBody::Empty, true),
                };
                let mut st = self.lock_state()?;
                Self::ensure_body_writable(&st, msg_type)?;
                if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                    stream_flushes[0] = Self::prepare_stream_chunk_locked(
                        &mut st,
                        prepared_body,
                        body_empty,
                        more_body,
                    )?;
                } else {
                    match prepared_body {
                        PreparedRawBody::Empty => {}
                        PreparedRawBody::PyBytes(py_b)
                            if !more_body
                                && st.body_buf.is_empty()
                                && st.single_body_py.is_none() =>
                        {
                            st.single_body_py = Some(py_b);
                        }
                        PreparedRawBody::PyBytes(py_b) => {
                            Self::materialize_single_into_buf(py, &mut st);
                            st.body_buf.extend_from_slice(py_b.bind(py).as_bytes());
                        }
                        PreparedRawBody::Shared(owned) => {
                            Self::materialize_single_into_buf(py, &mut st);
                            if st.body_buf.is_empty() {
                                st.body_buf = Vec::from(owned);
                            } else {
                                st.body_buf.extend_from_slice(&owned);
                            }
                        }
                        other => {
                            Self::materialize_single_into_buf(py, &mut st);
                            st.body_buf.extend_from_slice(other.as_slice(py));
                        }
                    }
                    if !more_body {
                        immediate_flush = self.finish_unary_body_locked(&mut st);
                    }
                }
                if self.direct_submit
                    && stream_flushes.iter().any(Option::is_some)
                    && shm_transport_initialized()
                {
                    post_stream_shm = Some((
                        st.complete || st.stream_closed,
                        !st.registered_disconnect,
                        st.loop_obj.as_ref().map(|l| l.clone_ref(py)),
                    ));
                }
            }
            "http.response.pathsend" => {
                {
                    let st = self.lock_state()?;
                    Self::ensure_body_writable(&st, msg_type)?;
                }
                let path_obj = message
                    .get_item(pyo3::intern!(py, "path"))?
                    .ok_or_else(|| PyKeyError::new_err("path"))?;
                let path_buf: std::path::PathBuf = path_obj.extract()?;
                let path_str = path_buf.to_string_lossy().into_owned();
                let file_bytes = py
                    .detach(|| read_file_range_sync(&path_str, None, None))
                    .map_err(|e| {
                        PyIOError::new_err(format!("failed to read file {path_str}: {e}"))
                    })?;

                let mut st_after = self.lock_state()?;
                if st_after.complete {
                    return Err(PyRuntimeError::new_err(
                        "Received 'http.response.pathsend' after response was already complete",
                    ));
                }
                if self.direct_submit && (st_after.streaming || st_after.expects_trailers) {
                    let is_empty = file_bytes.is_empty();
                    stream_flushes[0] = Self::prepare_stream_chunk_locked(
                        &mut st_after,
                        PreparedRawBody::Shared(file_bytes),
                        is_empty,
                        false,
                    )?;
                    drop(st_after);
                    if let Some(flush) = stream_flushes[0].take() {
                        self.flush_stream_chunk(py, flush)?;
                    }
                    return Ok(get_empty_awaitable(py)?.into_any());
                }
                Self::materialize_single_into_buf(py, &mut st_after);
                if !st_after.has_content_length {
                    let cl_val = file_bytes.len().to_string();
                    if push_compact_pair(
                        &mut st_after.headers_raw,
                        b"content-length",
                        cl_val.as_bytes(),
                    ) {
                        st_after.has_content_length = true;
                    }
                }
                if st_after.body_buf.is_empty() {
                    st_after.body_buf = Vec::from(file_bytes);
                } else {
                    st_after.body_buf.extend_from_slice(&file_bytes);
                }
                immediate_flush = self.finish_unary_body_locked(&mut st_after);
                drop(st_after);
                if let Some(flushed) = immediate_flush {
                    flushed.submit_raw(py)?;
                }
                return Ok(get_empty_awaitable(py)?.into_any());
            }
            "http.response.trailers" => {
                {
                    let st = self.lock_state()?;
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
                }
                let mut trailers_chunk = Vec::new();
                if let Some(hdrs) = message.get_item(pyo3::intern!(py, "headers"))? {
                    let mut has_cl = false;
                    encode_py_headers_into(py, &hdrs, &mut trailers_chunk, &mut has_cl)?;
                }
                let more_trailers = match message.get_item(pyo3::intern!(py, "more_trailers"))? {
                    Some(v) => v.is_truthy()?,
                    None => false,
                };
                let mut st = self.lock_state()?;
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
                if !trailers_chunk.is_empty() {
                    if st.trailers_raw.is_empty() {
                        st.trailers_raw = trailers_chunk;
                    } else {
                        st.trailers_raw.extend_from_slice(&trailers_chunk);
                    }
                }
                if !more_trailers {
                    st.trailers_done = true;
                    st.complete = true;
                    if self.direct_submit {
                        if st.stream_closed {
                            return Err(PyConnectionResetError::new_err("stream closed by peer"));
                        }
                        let mut slot = 0usize;
                        if !st.streaming {
                            st.streaming = true;
                            st.submitted = true;
                            stream_flushes[slot] = Some(PendingStreamFlush {
                                status: st.status,
                                flags: FLAG_STREAMING | FLAG_HEADERS_SENT,
                                headers_raw: std::mem::take(&mut st.headers_raw),
                                body: PreparedRawBody::Empty,
                            });
                            slot += 1;
                        }
                        st.submitted = true;
                        st.stream_closed = true;
                        stream_flushes[slot] = Some(PendingStreamFlush {
                            status: st.status,
                            flags: FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL,
                            headers_raw: std::mem::take(&mut st.trailers_raw),
                            body: PreparedRawBody::Empty,
                        });
                    }
                }
                if self.direct_submit
                    && stream_flushes.iter().any(Option::is_some)
                    && shm_transport_initialized()
                {
                    post_stream_shm = Some((
                        st.complete || st.stream_closed,
                        !st.registered_disconnect,
                        st.loop_obj.as_ref().map(|l| l.clone_ref(py)),
                    ));
                }
            }
            "http.response.sse" => {
                {
                    let st = self.lock_state()?;
                    Self::ensure_body_writable(&st, msg_type)?;
                }
                let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                    Some(v) => v.is_truthy()?,
                    None => false,
                };
                let mut sse_buf = Vec::new();
                encode_sse_message_into(message, &mut sse_buf)?;
                let mut st = self.lock_state()?;
                Self::ensure_body_writable(&st, msg_type)?;
                if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                    let is_empty = sse_buf.is_empty();
                    stream_flushes[0] = Self::prepare_stream_chunk_locked(
                        &mut st,
                        PreparedRawBody::Owned(sse_buf),
                        is_empty,
                        more_body,
                    )?;
                } else {
                    Self::materialize_single_into_buf(py, &mut st);
                    if st.body_buf.is_empty() {
                        st.body_buf = sse_buf;
                    } else {
                        st.body_buf.extend_from_slice(&sse_buf);
                    }
                    if !more_body {
                        immediate_flush = self.finish_unary_body_locked(&mut st);
                    }
                }
                if self.direct_submit
                    && stream_flushes.iter().any(Option::is_some)
                    && shm_transport_initialized()
                {
                    post_stream_shm = Some((
                        st.complete || st.stream_closed,
                        !st.registered_disconnect,
                        st.loop_obj.as_ref().map(|l| l.clone_ref(py)),
                    ));
                }
            }
            other => {
                return Err(PyRuntimeError::new_err(format!(
                    "Unexpected ASGI send message type: {other:?}"
                )));
            }
        }

        for flush in stream_flushes.into_iter().flatten() {
            self.flush_stream_chunk(py, flush)?;
        }

        if let Some(flushed) = immediate_flush {
            flushed.submit_raw(py)?;
        }

        if let Some((is_done, need_register, cached_loop)) = post_stream_shm {
            if is_done {
                closed_streams::forget_stream_with_py(py, self.request_id);
            } else {
                let mut new_loop: Option<Py<PyAny>> = None;
                let loop_bound = if let Some(lp) = cached_loop {
                    lp.into_bound(py)
                } else {
                    let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
                    let lp = asyncio.call_method0(pyo3::intern!(py, "get_running_loop"))?;
                    new_loop = Some(lp.clone().unbind());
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
                                if st.loop_obj.is_none()
                                    && let Some(lp) = new_loop.take()
                                {
                                    st.loop_obj = Some(lp);
                                }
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
                } else if let Some(lp) = new_loop.take()
                    && let Ok(mut st) = self.state.lock()
                    && st.loop_obj.is_none()
                {
                    st.loop_obj = Some(lp);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asgi::AsgiScope;
    use crate::request::Request;
    use crate::wsgi::WsgiEnviron;

    #[test]
    fn finalize_async_propagates_poisoned_state_lock() {
        Python::attach(|py| {
            let proto = Arc::new(AsgiProtocol {
                body_source: AsgiBodySource::Owned(Bytes::new()),
                request_id: 77,
                direct_submit: true,
                state: Mutex::new(AsgiProtocolState::default()),
                disconnected: AtomicBool::new(false),
            });
            let poisoned = Arc::clone(&proto);
            let _ = std::thread::spawn(move || {
                let _guard = poisoned.state.lock().unwrap();
                panic!("poison state");
            })
            .join();
            let ret_err = proto.finalize_async_return(py).unwrap_err();
            assert!(ret_err.is_instance_of::<PyRuntimeError>(py));
            let err_err = proto.finalize_async_error_status(py, false).unwrap_err();
            assert!(err_err.is_instance_of::<PyRuntimeError>(py));
            assert!(proto.take_completed_for_batch(py, true).unwrap().is_none());
        });
    }

    #[test]
    fn freelist_recycled_scope_environ_and_protocol_stay_gc_tracked() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("AsgiScope", py.get_type::<AsgiScope>())
                .unwrap();
            locals
                .set_item("AsgiProtocol", py.get_type::<AsgiProtocol>())
                .unwrap();
            locals
                .set_item("WsgiEnviron", py.get_type::<WsgiEnviron>())
                .unwrap();
            locals
                .set_item("Request", py.get_type::<Request>())
                .unwrap();
            py.run(
                c"
import asyncio, gc, weakref

class Node:
    pass

async def main():
    req = Request.from_parts('GET', '/warm')
    warm_s = [AsgiScope.from_parts(path=f'/w/{i}') for i in range(140)]
    warm_e = [WsgiEnviron.from_parts(path=f'/w/{i}') for i in range(140)]
    warm_p = [AsgiProtocol(b'', request_id=i) for i in range(140)]
    del warm_s, warm_e, warm_p

    for round_idx in range(2):
        refs = []
        for i in range(140):
            s = AsgiScope.from_parts(path=f'/s/{i}') if i % 3 == 0 else (AsgiScope() if i % 3 == 1 else req.asgi_scope())
            assert gc.is_tracked(s)
            ns = Node()
            s['state']['node'] = ns
            ns.owner = s
            refs.append(weakref.ref(ns))
            del s, ns

            e = WsgiEnviron.from_parts(path=f'/e/{i}') if i % 2 == 0 else req.wsgi_environ()
            assert gc.is_tracked(e)
            ne = Node()
            e['node'] = ne
            ne.owner = e
            refs.append(weakref.ref(ne))
            del e, ne

            if i % 2 == 0:
                p = AsgiProtocol(b'', request_id=1000 + i)
                assert gc.is_tracked(p)
                await p.receive()
                fut = p.receive()
                np = Node()
                fut.add_done_callback(lambda _f, p=p, n=np: (p, n))
                np.owner = p
                refs.append(weakref.ref(np))
                del fut, p, np
            else:
                np = Node()
                p = AsgiProtocol(b'', request_id=2000 + i, loop_obj=np)
                assert gc.is_tracked(p)
                np.owner = p
                refs.append(weakref.ref(np))
                del p, np

        gc.collect()
        assert all(r() is None for r in refs), f'leaked cycle in round {round_idx}'

asyncio.run(main())
",
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }
}
