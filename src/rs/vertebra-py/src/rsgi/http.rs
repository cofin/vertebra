//! RSGI v1.6 HTTP protocol implementation (`RsgiHttpProtocol`, `RsgiTransport`, `drive_rsgi_batch`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyIOError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::PyBytes;

use vertebra_core::ipc::{FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::transport::{BatchSnapshot, decode_headers_raw, push_compact_pair};

use crate::asgi::awaitables::{ValueAwaitable, get_empty_awaitable};
use crate::asgi::batch::{
    ContextEnterGuard, CoroStep, QueuedBatchRelease, complete_batch_future, copy_current_context,
    run_callback_on_stopped_loop, step_coro_once,
};
use crate::asgi::finalize::log_snapshot_exception;
use crate::asgi::protocol::{AsgiBodySource, create_loop_future};
use crate::asgi::{
    BatchTargets, ERROR_500_BODY, ERROR_500_HEADERS_RAW, FlushedProtocolResponse,
    LoopExecutionMode, PreparedRawBody, ProtocolFinalizer, RequestTaskScope, classify_loop_mode,
    collect_batch_targets, decrement_active_request_tasks, encode_py_headers_into,
    increment_active_request_tasks,
};
use crate::response::Response;
use crate::response::read_file_range_sync;
use crate::rsgi::scope::{RsgiScope, RsgiServerMeta};
use crate::transport::{
    ResponseSubmitter, closed_streams, shm_transport_initialized, with_buffer_slice,
};

struct RsgiStreamInner {
    headers_raw: Vec<u8>,
    stream_started: bool,
    stream_closed: bool,
    disconnect_future: Option<Py<PyAny>>,
}

/// Lazily allocated shared state for streaming RSGI responses (`response_stream`).
pub(crate) struct RsgiStreamState {
    request_id: u64,
    direct_submit: bool,
    status: u16,
    inner: Mutex<RsgiStreamInner>,
    stream_chunks: Option<Arc<Mutex<Vec<u8>>>>,
    disconnected: AtomicBool,
    loop_obj: Mutex<Option<Py<PyAny>>>,
}

impl RsgiStreamState {
    fn notify_disconnect(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnected.store(true, Ordering::Release);
        let fut = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            guard.disconnect_future.take()
        };
        if let Some(fut) = fut {
            let _ = fut
                .bind(py)
                .call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
        }
        Ok(())
    }
}

/// Progressive streaming transport returned by `RsgiHttpProtocol.response_stream(status, headers)`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RsgiTransport", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RsgiTransport", frozen, immutable_type)
)]
#[derive(Clone)]
pub struct RsgiTransport {
    stream: Arc<RsgiStreamState>,
}

#[inline]
fn resolve_running_loop_opt<'py>(
    py: Python<'py>,
    cached: Option<Py<PyAny>>,
) -> Option<Bound<'py, PyAny>> {
    if let Some(lp) = cached {
        Some(lp.into_bound(py))
    } else {
        crate::asgi::batch::asyncio_get_running_loop(py).ok()
    }
}

impl RsgiTransport {
    pub fn new(chunks: Arc<Mutex<Vec<u8>>>) -> Self {
        Self {
            stream: Arc::new(RsgiStreamState {
                request_id: 0,
                direct_submit: false,
                status: 200,
                inner: Mutex::new(RsgiStreamInner {
                    headers_raw: Vec::new(),
                    stream_started: false,
                    stream_closed: false,
                    disconnect_future: None,
                }),
                stream_chunks: Some(chunks),
                disconnected: AtomicBool::new(false),
                loop_obj: Mutex::new(None),
            }),
        }
    }

    pub(crate) fn from_stream(stream: Arc<RsgiStreamState>) -> Self {
        Self { stream }
    }

    fn send_chunk(&self, py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
        if !self.stream.direct_submit {
            if let Some(ref chunks) = self.stream.stream_chunks {
                let mut guard = chunks
                    .lock()
                    .map_err(|_| PyRuntimeError::new_err("stream chunks lock poisoned"))?;
                guard.extend_from_slice(data);
            }
            return Ok(get_empty_awaitable(py)?.into_any());
        }

        if self.stream.disconnected.load(Ordering::Acquire) {
            if let Ok(mut st) = self.stream.inner.lock() {
                st.stream_closed = true;
            }
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }

        let (flags, headers_raw) = {
            let mut st = self
                .stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            if st.stream_closed {
                return Err(PyConnectionResetError::new_err("stream closed by peer"));
            }
            if !st.stream_started {
                st.stream_started = true;
                (
                    FLAG_STREAMING | FLAG_HEADERS_SENT,
                    std::mem::take(&mut st.headers_raw),
                )
            } else {
                if data.is_empty() {
                    return Ok(get_empty_awaitable(py)?.into_any());
                }
                (FLAG_STREAMING, Vec::new())
            }
        };

        match ResponseSubmitter::submit_stream_frame_inner(
            py,
            self.stream.request_id,
            self.stream.status,
            flags,
            &headers_raw,
            data,
        ) {
            Ok(()) => {
                if shm_transport_initialized() {
                    let cached_loop = self
                        .stream
                        .loop_obj
                        .lock()
                        .ok()
                        .and_then(|g| g.as_ref().map(|l| l.clone_ref(py)));
                    if let Some(lp) = resolve_running_loop_opt(py, cached_loop)
                        && let Some(fut) =
                            closed_streams::wait_credit_future(py, self.stream.request_id, &lp)?
                    {
                        return Ok(fut);
                    }
                }
                Ok(get_empty_awaitable(py)?.into_any())
            }
            Err(err) => {
                if err.is_instance_of::<PyConnectionResetError>(py) {
                    if let Ok(mut st) = self.stream.inner.lock() {
                        st.stream_closed = true;
                    }
                    let _ = self.stream.notify_disconnect(py);
                }
                Err(err)
            }
        }
    }
}

#[pymethods]
impl RsgiTransport {
    pub fn send_bytes(&self, py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
        self.send_chunk(py, data)
    }

    pub fn send_str(&self, py: Python<'_>, data: &str) -> PyResult<Py<PyAny>> {
        self.send_chunk(py, data.as_bytes())
    }
}

#[derive(Default)]
struct HttpProtocolState {
    started: bool,
    submitted: bool,
    immediate_submit: bool,
    has_content_length: bool,
    status: u16,
    headers_raw: Vec<u8>,
    single_body_py: Option<Py<PyBytes>>,
    body: Vec<u8>,
    file_path: Option<String>,
    file_range: Option<(u64, u64)>,
    loop_obj: Option<Py<PyAny>>,
    disconnect_future: Option<Py<PyAny>>,
    stream: Option<Arc<RsgiStreamState>>,
}

/// RSGI v1.6 HTTP protocol handler supporting single-call unary, file, file-range, and streaming responses.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RsgiHttpProtocol", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RsgiHttpProtocol", frozen, immutable_type)
)]
pub struct RsgiHttpProtocol {
    body_source: AsgiBodySource,
    request_id: u64,
    direct_submit: bool,
    disconnected: AtomicBool,
    state: Mutex<HttpProtocolState>,
}

impl RsgiHttpProtocol {
    #[inline]
    fn lock_state(&self) -> PyResult<MutexGuard<'_, HttpProtocolState>> {
        self.state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))
    }

    #[inline]
    fn prepare_unary_head_locked(
        py: Python<'_>,
        st: &mut HttpProtocolState,
        status: u16,
        headers: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        st.started = true;
        st.status = status;
        st.headers_raw.clear();
        st.has_content_length = false;
        st.single_body_py = None;
        st.body.clear();
        let mut has_cl = false;
        encode_py_headers_into(py, headers, &mut st.headers_raw, &mut has_cl)?;
        st.has_content_length = has_cl;
        Ok(())
    }

    fn response_file_common(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
        range: Option<(u64, u64)>,
    ) -> PyResult<()> {
        let (start, end, err_prefix) = match range {
            Some((s, e)) => (Some(s), Some(e), "failed to read range from"),
            None => (None, None, "failed to read file"),
        };
        let path_owned = file.clone();
        let body_bytes = py
            .detach(|| read_file_range_sync(&path_owned, start, end))
            .map_err(|e| PyIOError::new_err(format!("{err_prefix} {file}: {e}")))?;

        let immediate_headers = {
            let mut st = self.lock_state()?;
            Self::prepare_unary_head_locked(py, &mut st, status, headers)?;
            if !st.has_content_length {
                let cl_str = body_bytes.len().to_string();
                push_compact_pair(&mut st.headers_raw, b"content-length", cl_str.as_bytes());
                st.has_content_length = true;
            }
            st.file_path = Some(file);
            st.file_range = range;
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some(std::mem::take(&mut st.headers_raw))
            } else {
                st.body = body_bytes.to_vec();
                None
            }
        };
        if let Some(hdrs) = immediate_headers {
            ResponseSubmitter::submit_raw_inner(py, self.request_id, status, &hdrs, &body_bytes)?;
        }
        Ok(())
    }

    /// Borrow method, path, and request id for error logging without allocating.
    pub(crate) fn error_context(&self) -> (Option<&str>, Option<&str>, u64) {
        self.body_source.error_context(self.request_id)
    }

    pub fn new(request_body: Bytes, request_id: u64) -> Self {
        Self {
            body_source: AsgiBodySource::Owned(request_body),
            request_id,
            direct_submit: false,
            disconnected: AtomicBool::new(false),
            state: Mutex::new(HttpProtocolState {
                status: 200,
                ..HttpProtocolState::default()
            }),
        }
    }

    #[inline]
    pub(crate) fn from_batch(
        batch: Arc<BatchSnapshot>,
        index: usize,
        direct_submit: bool,
        immediate_submit: bool,
        loop_obj: Option<Py<PyAny>>,
    ) -> Self {
        let request_id = batch.node(index).correlation_id;
        Self {
            body_source: AsgiBodySource::Snapshot { batch, index },
            request_id,
            direct_submit,
            disconnected: AtomicBool::new(false),
            state: Mutex::new(HttpProtocolState {
                status: 200,
                immediate_submit,
                loop_obj,
                ..HttpProtocolState::default()
            }),
        }
    }

    #[inline]
    fn extract_prepared(request_id: u64, st: &mut HttpProtocolState) -> FlushedProtocolResponse {
        st.submitted = true;
        if let Some(ref stream) = st.stream {
            let buf = stream
                .stream_chunks
                .as_ref()
                .and_then(|chunks| chunks.lock().ok().map(|mut g| std::mem::take(&mut *g)))
                .unwrap_or_default();
            let headers_raw = stream
                .inner
                .lock()
                .map(|mut g| std::mem::take(&mut g.headers_raw))
                .unwrap_or_default();
            let body = if buf.is_empty() {
                PreparedRawBody::Empty
            } else {
                PreparedRawBody::Owned(buf)
            };
            return FlushedProtocolResponse {
                request_id,
                status: stream.status,
                headers_raw: headers_raw.into(),
                body,
            };
        }

        let body = if let Some(py_b) = st.single_body_py.take() {
            PreparedRawBody::PyBytes(py_b)
        } else if !st.body.is_empty() {
            PreparedRawBody::Owned(std::mem::take(&mut st.body))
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

    fn finish_direct_stream(&self, py: Python<'_>, stream: &RsgiStreamState) -> PyResult<()> {
        let finalize_stream = {
            let Ok(mut inner) = stream.inner.lock() else {
                return Ok(());
            };
            if inner.stream_closed {
                None
            } else {
                inner.stream_closed = true;
                if !inner.stream_started {
                    inner.stream_started = true;
                    Some((
                        stream.status,
                        FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL,
                        std::mem::take(&mut inner.headers_raw),
                    ))
                } else {
                    Some((stream.status, FLAG_STREAMING | FLAG_FINAL, Vec::new()))
                }
            }
        };
        if let Some((status, flags, headers_raw)) = finalize_stream {
            closed_streams::forget_stream_with_py(py, self.request_id);
            match ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                flags,
                &headers_raw,
                b"",
            ) {
                Ok(()) => {}
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                    let _ = self.notify_disconnect(py);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    fn finish_direct_stream_error(
        &self,
        py: Python<'_>,
        stream: &RsgiStreamState,
    ) -> PyResult<bool> {
        let mut error_stream_status: Option<u16> = None;
        let mut send_500 = false;
        {
            let mut inner = stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            if inner.stream_started {
                if !inner.stream_closed {
                    inner.stream_closed = true;
                    error_stream_status = Some(stream.status);
                }
            } else if !inner.stream_closed && !stream.disconnected.load(Ordering::Acquire) {
                inner.stream_closed = true;
                send_500 = true;
            }
        }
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
            return Ok(false);
        }
        Ok(send_500)
    }

    pub(crate) fn take_completed_for_batch(
        &self,
        py: Python<'_>,
        is_return: bool,
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let mut direct_stream: Option<Arc<RsgiStreamState>> = None;
        let maybe_unary = {
            let Ok(mut st) = self.state.lock() else {
                return Ok(None);
            };
            if self.direct_submit
                && let Some(ref stream) = st.stream
            {
                if is_return {
                    direct_stream = Some(Arc::clone(stream));
                    st.submitted = true;
                }
                None
            } else if st.submitted {
                None
            } else {
                let is_streaming = st.stream.is_some();
                let ready = if is_return {
                    true
                } else {
                    st.started && !is_streaming
                };
                if !ready {
                    st.immediate_submit = true;
                    None
                } else if !st.started {
                    st.submitted = true;
                    Some(FlushedProtocolResponse::error_500(self.request_id))
                } else {
                    Some(Self::extract_prepared(self.request_id, &mut st))
                }
            }
        };
        if let Some(stream) = direct_stream {
            self.finish_direct_stream(py, &stream)?;
        }
        Ok(maybe_unary)
    }

    pub(crate) fn response_stream_with_ref(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        slf: Option<&Bound<'_, Self>>,
    ) -> PyResult<RsgiTransport> {
        let (stream, loop_for_reg) = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
            st.started = true;
            st.status = status;
            st.headers_raw.clear();
            st.single_body_py = None;
            let mut has_cl = false;
            encode_py_headers_into(py, headers, &mut st.headers_raw, &mut has_cl)?;
            st.has_content_length = has_cl;
            if self.direct_submit {
                st.submitted = true;
            }
            let existing_fut = st.disconnect_future.take();
            let cached_loop = st.loop_obj.as_ref().map(|l| l.clone_ref(py));
            let stream = Arc::new(RsgiStreamState {
                request_id: self.request_id,
                direct_submit: self.direct_submit,
                status,
                inner: Mutex::new(RsgiStreamInner {
                    headers_raw: std::mem::take(&mut st.headers_raw),
                    stream_started: false,
                    stream_closed: false,
                    disconnect_future: existing_fut,
                }),
                stream_chunks: (!self.direct_submit).then(|| Arc::new(Mutex::new(Vec::new()))),
                disconnected: AtomicBool::new(self.disconnected.load(Ordering::Acquire)),
                loop_obj: Mutex::new(cached_loop.as_ref().map(|l| l.clone_ref(py))),
            });
            st.stream = Some(Arc::clone(&stream));
            (stream, cached_loop)
        };
        if self.direct_submit
            && shm_transport_initialized()
            && let Some(slf) = slf
            && let Some(lp) = resolve_running_loop_opt(py, loop_for_reg)
        {
            if let Ok(mut guard) = stream.loop_obj.lock()
                && guard.is_none()
            {
                *guard = Some(lp.clone().unbind());
            }
            if let Ok(cb) = slf.getattr(pyo3::intern!(py, "notify_disconnect"))
                && let Err(err) = closed_streams::register_disconnect_callback(
                    py,
                    self.request_id,
                    &lp,
                    cb.unbind(),
                )
                && err.is_instance_of::<PyConnectionResetError>(py)
            {
                stream.disconnected.store(true, Ordering::Release);
            }
        }
        Ok(RsgiTransport::from_stream(stream))
    }

    pub(crate) fn take_error_for_batch(&self, py: Python<'_>) -> Option<FlushedProtocolResponse> {
        let mut direct_stream: Option<Arc<RsgiStreamState>> = None;
        let maybe_unary = {
            let mut st = self.state.lock().ok()?;
            if self.direct_submit
                && let Some(ref stream) = st.stream
            {
                direct_stream = Some(Arc::clone(stream));
                None
            } else if st.submitted {
                None
            } else {
                st.submitted = true;
                Some(FlushedProtocolResponse::error_500(self.request_id))
            }
        };
        if let Some(stream) = direct_stream {
            return self
                .finish_direct_stream_error(py, &stream)
                .ok()
                .filter(|&send_500| send_500)
                .map(|_| FlushedProtocolResponse::error_500(self.request_id));
        }
        maybe_unary
    }

    #[inline]
    pub(crate) fn is_streaming_open(&self) -> bool {
        self.state.lock().is_ok_and(|st| {
            st.stream.as_ref().is_some_and(|stream| {
                stream
                    .inner
                    .lock()
                    .is_ok_and(|g| g.stream_started && !g.stream_closed)
            })
        })
    }

    pub(crate) fn finalize_async_return(&self, py: Python<'_>) -> PyResult<()> {
        if !self.direct_submit {
            return Ok(());
        }
        if let Some(flushed) = self.take_completed_for_batch(py, true)? {
            flushed.submit_raw(py)?;
        }
        Ok(())
    }

    pub(crate) fn finalize_async_error(&self, py: Python<'_>) -> PyResult<()> {
        let mut direct_stream: Option<Arc<RsgiStreamState>> = None;
        let should_send_500 = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
            if !self.direct_submit {
                false
            } else if let Some(ref stream) = st.stream {
                direct_stream = Some(Arc::clone(stream));
                false
            } else if st.submitted {
                false
            } else {
                st.submitted = true;
                true
            }
        };
        if let Some(stream) = direct_stream {
            if self.finish_direct_stream_error(py, &stream)? {
                ResponseSubmitter::submit_raw_inner(
                    py,
                    self.request_id,
                    500,
                    ERROR_500_HEADERS_RAW,
                    ERROR_500_BODY,
                )?;
            }
            return Ok(());
        }
        if should_send_500 {
            ResponseSubmitter::submit_raw_inner(
                py,
                self.request_id,
                500,
                ERROR_500_HEADERS_RAW,
                ERROR_500_BODY,
            )?;
        }
        Ok(())
    }
}

#[pymethods]
impl RsgiHttpProtocol {
    #[new]
    #[pyo3(signature = (body=None, request_id=0, *, direct_submit=false))]
    pub fn py_new<'py>(
        py: Python<'py>,
        body: Option<&Bound<'_, PyAny>>,
        request_id: u64,
        direct_submit: bool,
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
                disconnected: AtomicBool::new(false),
                state: Mutex::new(HttpProtocolState {
                    status: 200,
                    immediate_submit: direct_submit,
                    ..HttpProtocolState::default()
                }),
            },
        )
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(mut st) = self.state.try_lock() {
            visit.call(&st.single_body_py)?;
            visit.call(&st.loop_obj)?;
            visit.call(&st.disconnect_future)?;
            // Only claim GC ownership of stream-held Python objects when no `RsgiTransport`
            // (or other caller) shares the `Arc`; `Arc::get_mut` also provides Acquire ordering.
            if let Some(stream) = st.stream.as_mut().and_then(Arc::get_mut) {
                if let Ok(inner) = stream.inner.get_mut() {
                    visit.call(&inner.disconnect_future)?;
                }
                if let Ok(stream_loop) = stream.loop_obj.get_mut() {
                    visit.call(&*stream_loop)?;
                }
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let (single_body, loop_obj, disconnect_future, stream) = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                st.single_body_py.take(),
                st.loop_obj.take(),
                st.disconnect_future.take(),
                st.stream.take(),
            )
        };
        if let Some(owned) = stream.and_then(Arc::into_inner) {
            let stream_disconnect = owned
                .inner
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .disconnect_future;
            let stream_loop = owned
                .loop_obj
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            drop((stream_disconnect, stream_loop));
        }
        drop((single_body, loop_obj, disconnect_future));
    }

    /// Await the complete request body (`raw = await protocol()`).
    pub fn __call__(&self, py: Python<'_>) -> PyResult<Py<ValueAwaitable>> {
        let py_bytes = PyBytes::new(py, self.body_source.as_slice())
            .into_any()
            .unbind();
        ValueAwaitable::with_value(py, py_bytes)
    }

    /// Await client disconnect notification.
    pub fn client_disconnect(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.disconnected.load(Ordering::Acquire) {
            let awaitable = get_empty_awaitable(py)?;
            return Ok(awaitable.into_any());
        }

        let (stream, maybe_loop) = {
            let st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
            if st.stream.is_none()
                && let Some(ref fut) = st.disconnect_future
            {
                return Ok(fut.clone_ref(py));
            }
            (
                st.stream.clone(),
                st.loop_obj.as_ref().map(|l| l.clone_ref(py)),
            )
        };

        if let Some(ref stream) = stream {
            if stream.disconnected.load(Ordering::Acquire) {
                let awaitable = get_empty_awaitable(py)?;
                return Ok(awaitable.into_any());
            }
            let inner = stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            if let Some(ref fut) = inner.disconnect_future {
                return Ok(fut.clone_ref(py));
            }
        }

        let fut_py = create_loop_future(py, maybe_loop.as_ref())?.unbind();

        let attach_to_stream =
            |stream: Arc<RsgiStreamState>, fut_py: Py<PyAny>| -> PyResult<Py<PyAny>> {
                let mut inner = stream
                    .inner
                    .lock()
                    .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
                if let Some(ref existing) = inner.disconnect_future {
                    return Ok(existing.clone_ref(py));
                }
                if stream.disconnected.load(Ordering::Acquire) {
                    let _ = fut_py
                        .bind(py)
                        .call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
                    return Ok(fut_py);
                }
                inner.disconnect_future = Some(fut_py.clone_ref(py));
                Ok(fut_py)
            };

        if let Some(stream) = stream {
            return attach_to_stream(stream, fut_py);
        }

        let late_stream = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
            if let Some(ref stream) = st.stream {
                Some(Arc::clone(stream))
            } else if let Some(ref existing) = st.disconnect_future {
                return Ok(existing.clone_ref(py));
            } else if self.disconnected.load(Ordering::Acquire) {
                let _ = fut_py
                    .bind(py)
                    .call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
                return Ok(fut_py);
            } else {
                st.disconnect_future = Some(fut_py.clone_ref(py));
                return Ok(fut_py);
            }
        };
        if let Some(stream) = late_stream {
            return attach_to_stream(stream, fut_py);
        }
        Ok(fut_py)
    }

    /// Signal client disconnect to resolve `client_disconnect()` awaitables.
    pub fn notify_disconnect(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnected.store(true, Ordering::Release);
        let (fut, stream) = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
            (st.disconnect_future.take(), st.stream.clone())
        };
        if let Some(fut) = fut {
            let _ = fut
                .bind(py)
                .call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
        }
        if let Some(stream) = stream {
            stream.notify_disconnect(py)?;
        }
        Ok(())
    }

    /// Emit an empty-body HTTP response in a single FFI call.
    pub fn response_empty(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let immediate_headers = {
            let mut st = self.lock_state()?;
            Self::prepare_unary_head_locked(py, &mut st, status, headers)?;
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some(std::mem::take(&mut st.headers_raw))
            } else {
                None
            }
        };
        if let Some(hdrs) = immediate_headers {
            ResponseSubmitter::submit_raw_inner(py, self.request_id, status, &hdrs, b"")?;
        }
        Ok(())
    }

    /// Emit a UTF-8 string HTTP response in a single FFI call.
    pub fn response_str(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        body: &str,
    ) -> PyResult<()> {
        let immediate_headers = {
            let mut st = self.lock_state()?;
            Self::prepare_unary_head_locked(py, &mut st, status, headers)?;
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some(std::mem::take(&mut st.headers_raw))
            } else {
                st.body.extend_from_slice(body.as_bytes());
                None
            }
        };
        if let Some(hdrs) = immediate_headers {
            ResponseSubmitter::submit_raw_inner(
                py,
                self.request_id,
                status,
                &hdrs,
                body.as_bytes(),
            )?;
        }
        Ok(())
    }

    /// Emit a binary HTTP response in a single FFI call.
    pub fn response_bytes(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        body: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let immediate_headers = {
            let mut st = self.lock_state()?;
            Self::prepare_unary_head_locked(py, &mut st, status, headers)?;
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some(std::mem::take(&mut st.headers_raw))
            } else {
                if let Ok(py_b) = body.cast::<PyBytes>() {
                    if !py_b.as_bytes().is_empty() {
                        st.single_body_py = Some(py_b.clone().unbind());
                    }
                } else {
                    with_buffer_slice(py, body, |slice| {
                        if !slice.is_empty() {
                            st.body.extend_from_slice(slice);
                        }
                        Ok(())
                    })?;
                }
                None
            }
        };
        if let Some(hdrs) = immediate_headers {
            with_buffer_slice(py, body, |slice| {
                ResponseSubmitter::submit_raw_inner(py, self.request_id, status, &hdrs, slice)
            })?;
        }
        Ok(())
    }

    /// Emit a file response with explicit file reading inside `py.detach`.
    pub fn response_file(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
    ) -> PyResult<()> {
        self.response_file_common(py, status, headers, file, None)
    }

    /// RSGI v1.6 partial-file response for `[start, end)` byte ranges.
    pub fn response_file_range(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
        start: u64,
        end: u64,
    ) -> PyResult<()> {
        if start >= end {
            return Err(PyValueError::new_err(
                "Invalid file range: start must be less than end",
            ));
        }
        self.response_file_common(py, status, headers, file, Some((start, end)))
    }

    /// Start a streaming response and return an `RsgiTransport`.
    pub fn response_stream(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
    ) -> PyResult<RsgiTransport> {
        slf.get()
            .response_stream_with_ref(py, status, headers, Some(slf))
    }

    #[getter]
    pub fn file_path(&self) -> Option<String> {
        self.state.lock().ok().and_then(|st| st.file_path.clone())
    }

    #[getter]
    pub fn file_range(&self) -> Option<(u64, u64)> {
        self.state.lock().ok().and_then(|st| st.file_range)
    }

    /// Materialize the final `Response` object after `__rsgi__` completes.
    pub fn take_response(&self, py: Python<'_>) -> PyResult<Response> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
        if let Some(ref stream) = st.stream {
            let body_bytes = match stream.stream_chunks {
                Some(ref chunks) => {
                    let mut guard = chunks
                        .lock()
                        .map_err(|_| PyRuntimeError::new_err("stream chunks lock poisoned"))?;
                    Bytes::from(std::mem::take(&mut *guard))
                }
                None => Bytes::new(),
            };
            let mut inner = stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            let headers = decode_headers_raw(&inner.headers_raw);
            inner.headers_raw.clear();
            return Ok(Response {
                status: stream.status,
                body: body_bytes,
                headers,
                request_id: self.request_id,
            });
        }

        let body_bytes = if let Some(py_b) = st.single_body_py.take() {
            Bytes::copy_from_slice(py_b.bind(py).as_bytes())
        } else {
            Bytes::from(std::mem::take(&mut st.body))
        };
        let headers = decode_headers_raw(&st.headers_raw);
        st.headers_raw.clear();
        Ok(Response {
            status: st.status,
            body: body_bytes,
            headers,
            request_id: self.request_id,
        })
    }
}

struct RsgiBatchLoopState {
    app: Py<PyAny>,
    loop_obj: Py<PyAny>,
    done: Option<Py<PyAny>>,
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "_RsgiBatchLoopCallback", frozen, freelist = 64, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "_RsgiBatchLoopCallback", frozen, immutable_type)
)]
struct RsgiBatchLoopCallback {
    targets: BatchTargets,
    meta: Arc<RsgiServerMeta>,
    state: Mutex<Option<RsgiBatchLoopState>>,
    pending_count: AtomicBool,
}

impl Drop for RsgiBatchLoopCallback {
    fn drop(&mut self) {
        if self.pending_count.swap(false, Ordering::AcqRel) {
            decrement_active_request_tasks();
        }
    }
}

#[pymethods]
impl RsgiBatchLoopCallback {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let _release = QueuedBatchRelease(&self.pending_count);
        let Some(st) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return Ok(());
        };
        let collect_spawned = st.done.is_some();
        let res = drive_rsgi_targets_inline(
            py,
            st.app.bind(py),
            &self.targets,
            Some(st.loop_obj.bind(py)),
            collect_spawned,
            Arc::clone(&self.meta),
        );
        if let Some(ref done) = st.done {
            return complete_batch_future(py, done.bind(py), res);
        }
        let _ = res?;
        Ok(())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(guard) = self.state.try_lock()
            && let Some(ref st) = *guard
        {
            visit.call(&st.app)?;
            visit.call(&st.loop_obj)?;
            visit.call(&st.done)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(st);
    }
}

fn drive_rsgi_targets_inline<'py>(
    py: Python<'py>,
    app: &Bound<'py, PyAny>,
    targets: &BatchTargets,
    active_loop: Option<&Bound<'py, PyAny>>,
    collect_spawned: bool,
    shared_meta: Arc<RsgiServerMeta>,
) -> PyResult<(usize, Vec<Bound<'py, PyAny>>)> {
    if targets.is_empty() {
        return Ok((0, Vec::new()));
    }

    let target_callable = match app.getattr(pyo3::intern!(py, "__rsgi__")) {
        Ok(rsgi_fn) => rsgi_fn,
        Err(_) => app.clone(),
    };
    let loop_py_opt = active_loop.map(|l| l.clone().unbind());
    let mut ready_responses: Vec<FlushedProtocolResponse> = Vec::with_capacity(targets.len());
    let mut spawned_tasks: Vec<Bound<'py, PyAny>> = Vec::new();
    let mut completed_inline = 0usize;
    let mut tasks = RequestTaskScope::new(active_loop, "RSGI");

    targets.for_each(|snap, idx| {
        let scope = RsgiScope::from_batch_with_meta(snap, idx, Arc::clone(&shared_meta));
        let scope_py = Py::new(py, scope)?;
        let proto = RsgiHttpProtocol::from_batch(
            Arc::clone(snap),
            idx,
            true,
            false,
            loop_py_opt.as_ref().map(|l| l.clone_ref(py)),
        );
        let proto_py = crate::request::new_gc_tracked(py, proto)?.unbind();
        let proto_bound = proto_py.bind(py);

        let ctx = copy_current_context(py)?;
        let ctx_guard = ContextEnterGuard::enter(py, &ctx)?;
        tasks.begin(py, &ctx)?;

        let coro = match target_callable.call1((scope_py.bind(py), proto_bound)) {
            Ok(c) => {
                tasks.set_coro(py, &c);
                c
            }
            Err(err) => {
                tasks.finish_error(py, &err)?;
                log_snapshot_exception(py, "RSGI", &err, snap, idx);
                if let Some(err_resp) = proto_bound.get().take_error_for_batch(py) {
                    ready_responses.push(err_resp);
                }
                completed_inline += 1;
                return Ok(());
            }
        };

        if coro.is_none() {
            tasks.finish(py)?;
            if let Some(resp) = proto_bound.get().take_completed_for_batch(py, true)? {
                ready_responses.push(resp);
            }
            completed_inline += 1;
            return Ok(());
        }

        let step = step_coro_once(py, &coro);
        match &step {
            CoroStep::Yielded(_) => {}
            CoroStep::Error(err) => tasks.finish_error(py, err)?,
            CoroStep::Return(_) => tasks.finish(py)?,
        }
        match step {
            CoroStep::Return(_) => {
                if let Some(resp) = proto_bound.get().take_completed_for_batch(py, true)? {
                    ready_responses.push(resp);
                }
                completed_inline += 1;
            }
            CoroStep::Error(err) => {
                log_snapshot_exception(py, "RSGI", &err, snap, idx);
                if let Some(err_resp) = proto_bound.get().take_error_for_batch(py) {
                    ready_responses.push(err_resp);
                }
                completed_inline += 1;
            }
            CoroStep::Yielded(first_yielded) => {
                if let Some(resp) = proto_bound.get().take_completed_for_batch(py, false)? {
                    ready_responses.push(resp);
                }
                drop(ctx_guard);
                let task = tasks.suspend(
                    py,
                    coro.unbind(),
                    first_yielded,
                    ProtocolFinalizer::Rsgi(proto_py),
                    ctx,
                )?;
                if collect_spawned {
                    spawned_tasks.push(task);
                }
            }
        }
        Ok(())
    })?;

    if !ready_responses.is_empty() {
        ResponseSubmitter::submit_batch_flushed(py, ready_responses)?;
    }

    Ok((completed_inline, spawned_tasks))
}

/// Drive a batch of RSGI v1.6 HTTP requests using C-API `PyIter_Send` single-step execution.
#[pyfunction]
#[pyo3(
    name = "drive_rsgi_batch",
    signature = (
        app,
        batch,
        *,
        loop_obj=None,
        root_path="",
        scheme="http",
        server="127.0.0.1:8000",
        client="127.0.0.1:0",
        indices=None
    )
)]
#[allow(
    clippy::too_many_arguments,
    reason = "PyO3 signature exposes flat keyword-only hot-path arguments without wrapper allocation"
)]
pub fn drive_rsgi_batch(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    batch: &Bound<'_, PyAny>,
    loop_obj: Option<&Bound<'_, PyAny>>,
    root_path: &str,
    scheme: &str,
    server: &str,
    client: &str,
    indices: Option<Vec<usize>>,
) -> PyResult<usize> {
    let targets = collect_batch_targets(batch, indices)?;
    if targets.is_empty() {
        return Ok(0);
    }

    let shared_meta = Arc::new(RsgiServerMeta::new(
        "http",
        scheme,
        server,
        client,
        root_path.trim_end_matches('/'),
    ));
    match classify_loop_mode(py, loop_obj)? {
        LoopExecutionMode::Inline {
            active_loop: Some(lp),
            drive_until_complete: true,
        } => {
            let done = lp.call_method0(pyo3::intern!(py, "create_future"))?;
            let cb = crate::request::new_gc_tracked(
                py,
                RsgiBatchLoopCallback {
                    targets,
                    meta: shared_meta,
                    state: Mutex::new(Some(RsgiBatchLoopState {
                        app: app.clone().unbind(),
                        loop_obj: lp.clone().unbind(),
                        done: Some(done.clone().unbind()),
                    })),
                    pending_count: AtomicBool::new(false),
                },
            )?;
            run_callback_on_stopped_loop(py, &lp, &done, cb.as_any())
        }
        LoopExecutionMode::Inline { active_loop, .. } => {
            let (completed, _) = drive_rsgi_targets_inline(
                py,
                app,
                &targets,
                active_loop.as_ref(),
                false,
                shared_meta,
            )?;
            Ok(completed)
        }
        LoopExecutionMode::CrossThread(lp) => {
            increment_active_request_tasks();
            let cb = crate::request::new_gc_tracked(
                py,
                RsgiBatchLoopCallback {
                    targets,
                    meta: shared_meta,
                    state: Mutex::new(Some(RsgiBatchLoopState {
                        app: app.clone().unbind(),
                        loop_obj: lp.clone().unbind(),
                        done: None,
                    })),
                    pending_count: AtomicBool::new(true),
                },
            )?
            .unbind();
            lp.call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cb,))?;
            Ok(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::PyList;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn disconnect_before_first_send_suppresses_spurious_500_on_error_finalization() {
        let guard = crate::transport::lock_test_bridge();
        let bridge = guard.bridge;
        let unary_count = Arc::new(AtomicUsize::new(0));
        let unary_count_sink = Arc::clone(&unary_count);
        bridge.set_response_sink(Arc::new(move |_| {
            unary_count_sink.fetch_add(1, Ordering::SeqCst);
        }));

        Python::attach(|py| {
            let proto = RsgiHttpProtocol {
                body_source: AsgiBodySource::Owned(Bytes::new()),
                request_id: 980,
                direct_submit: true,
                disconnected: AtomicBool::new(false),
                state: Mutex::new(HttpProtocolState {
                    status: 200,
                    ..HttpProtocolState::default()
                }),
            };
            proto.notify_disconnect(py).expect("notify disconnect");
            let empty_hdrs = PyList::empty(py);
            let transport = proto
                .response_stream_with_ref(py, 200, empty_hdrs.as_any(), None)
                .expect("create response_stream");
            let _ = transport.send_str(py, "after-disconnect");

            assert!(proto.take_error_for_batch(py).is_none());
            proto
                .finalize_async_error(py)
                .expect("finalize_async_error must succeed without submitting 500");
        });

        bridge.clear_response_sink();
        assert_eq!(unary_count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn unary_protocol_defers_stream_allocation_and_buffered_stream_collects_chunks() {
        Python::attach(|py| {
            let unary = RsgiHttpProtocol::new(Bytes::from_static(b"req"), 42);
            assert!(
                unary.state.lock().unwrap().stream.is_none(),
                "unary protocol must not allocate stream state eagerly"
            );
            let empty_hdrs = PyList::empty(py);
            unary
                .response_str(py, 200, empty_hdrs.as_any(), "hello")
                .expect("unary response_str");
            assert!(unary.state.lock().unwrap().stream.is_none());
            let resp = unary.take_response(py).expect("take unary response");
            assert_eq!(resp.status, 200);
            assert_eq!(resp.body.as_ref(), b"hello");

            let streaming = RsgiHttpProtocol::new(Bytes::new(), 43);
            let transport = streaming
                .response_stream_with_ref(py, 202, empty_hdrs.as_any(), None)
                .expect("response_stream");
            assert!(streaming.state.lock().unwrap().stream.is_some());
            transport.send_str(py, "part1-").expect("chunk 1");
            transport.send_bytes(py, b"part2").expect("chunk 2");
            let stream_resp = streaming.take_response(py).expect("take streamed response");
            assert_eq!(stream_resp.status, 202);
            assert_eq!(stream_resp.body.as_ref(), b"part1-part2");
        });
    }

    #[test]
    fn shared_rsgi_meta_preserves_custom_fields_and_tls_scheme() {
        Python::attach(|py| {
            let meta = Arc::new(RsgiServerMeta::new(
                "http",
                "http",
                "api.internal:9000",
                "10.0.0.5:41234",
                "/v2/",
            ));
            let plain_snap = crate::request::SyntheticRequest::build(
                "GET",
                "/v2/items",
                Some("q=1"),
                b"",
                b"",
                1,
                0,
                "1.1",
            );
            let scope = RsgiScope::from_batch_with_meta(&plain_snap, 0, Arc::clone(&meta));
            assert_eq!(scope.server(py).to_str().unwrap(), "api.internal:9000");
            assert_eq!(
                scope.client(py).unwrap().to_str().unwrap(),
                "10.0.0.5:41234"
            );
            assert_eq!(scope.root_path(py).unwrap().to_str().unwrap(), "/v2");
            assert_eq!(scope.path(py).unwrap().to_str().unwrap(), "/items");
            assert_eq!(scope.scheme(py).to_str().unwrap(), "http");

            let mut writer = vertebra_core::transport::ShmBatchWriter {
                nodes: vec![vertebra_core::transport::TransportNode {
                    method_tag: 0,
                    http_version_tag: 1,
                    request_flags: vertebra_core::transport::NODE_FLAG_TLS,
                    peer_addr_len: 0,
                    path_params_len: 0,
                    handler_id: 0,
                    correlation_id: 2,
                    path_offset: 0,
                    path_len: "/v2/secure".len() as u32,
                    query_offset: 0,
                    query_len: 0,
                    headers_offset: 0,
                    headers_len: 0,
                    body_offset: 0,
                    body_len: 0,
                    custom_method_len: 0,
                    _reserved: [0; 7],
                }],
                components: vec![b"/v2/secure", b"", b""],
                flags: 0,
            };
            let mut raw = vec![0u8; writer.serialized_size()];
            writer.serialize_into(&mut raw);
            let tls_snap = BatchSnapshot::deserialize_from(&raw).expect("tls snap");
            let tls_scope = RsgiScope::from_batch_with_meta(&tls_snap, 0, meta);
            assert_eq!(tls_scope.scheme(py).to_str().unwrap(), "https");
            assert_eq!(tls_scope.path(py).unwrap().to_str().unwrap(), "/secure");
        });
    }

    #[test]
    fn rsgi_batch_loop_callback_freelist_tracks_and_collects_cycles() {
        Python::attach(|py| {
            let gc = py.import("gc").unwrap();
            let weakref = py.import("weakref").unwrap();
            let snap =
                crate::request::SyntheticRequest::build("GET", "/", None, b"", b"", 1, 1, "1.1");
            let meta = Arc::new(RsgiServerMeta::new(
                "http",
                "http",
                "127.0.0.1:8000",
                "127.0.0.1:0",
                "",
            ));

            for _ in 0..72 {
                let d = pyo3::types::PyDict::new(py).into_any().unbind();
                let cb = crate::request::new_gc_tracked(
                    py,
                    RsgiBatchLoopCallback {
                        targets: BatchTargets::Contiguous(Arc::clone(&snap)),
                        meta: Arc::clone(&meta),
                        state: Mutex::new(Some(RsgiBatchLoopState {
                            app: d.clone_ref(py),
                            loop_obj: d,
                            done: None,
                        })),
                        pending_count: AtomicBool::new(false),
                    },
                )
                .unwrap();
                drop(cb);
            }

            let mut refs = Vec::new();
            let holder_cls = py.eval(c"type('Holder', (), {})", None, None).unwrap();
            for _ in 0..72 {
                let holder = holder_cls.call0().unwrap();
                let cb = crate::request::new_gc_tracked(
                    py,
                    RsgiBatchLoopCallback {
                        targets: BatchTargets::Contiguous(Arc::clone(&snap)),
                        meta: Arc::clone(&meta),
                        state: Mutex::new(Some(RsgiBatchLoopState {
                            app: holder.clone().unbind(),
                            loop_obj: holder.clone().unbind(),
                            done: None,
                        })),
                        pending_count: AtomicBool::new(false),
                    },
                )
                .unwrap();
                assert!(
                    gc.call_method1("is_tracked", (&cb,))
                        .unwrap()
                        .is_truthy()
                        .unwrap()
                );
                holder.setattr("cb", &cb).unwrap();
                refs.push(weakref.call_method1("ref", (&holder,)).unwrap().unbind());
                drop(cb);
                drop(holder);
            }

            gc.call_method0("collect").unwrap();
            for wr in refs {
                assert!(
                    wr.bind(py).call0().unwrap().is_none(),
                    "RSGI callback cycle leaked"
                );
            }
        });
    }

    #[test]
    fn rsgi_stream_gc_preserves_live_transport_and_reclaims_after_drop() {
        use pyo3::types::PyDict;

        Python::attach(|py| {
            let proto = RsgiHttpProtocol::py_new(py, None, 99, false).unwrap();
            let empty_hdrs = PyList::empty(py);
            let transport = proto
                .get()
                .response_stream_with_ref(py, 200, empty_hdrs.as_any(), Some(&proto))
                .unwrap();
            let sentinel_fut = PyDict::new(py).into_any().unbind();
            let sentinel_loop = PyDict::new(py).into_any().unbind();
            transport.stream.inner.lock().unwrap().disconnect_future =
                Some(sentinel_fut.clone_ref(py));
            *transport.stream.loop_obj.lock().unwrap() = Some(sentinel_loop.clone_ref(py));

            proto.get().__clear__();
            assert!(
                transport
                    .stream
                    .inner
                    .lock()
                    .unwrap()
                    .disconnect_future
                    .is_some()
            );
            assert!(transport.stream.loop_obj.lock().unwrap().is_some());
            drop((transport, proto, sentinel_fut, sentinel_loop));

            let locals = PyDict::new(py);
            locals
                .set_item("RsgiHttpProtocol", py.get_type::<RsgiHttpProtocol>())
                .unwrap();
            locals
                .set_item("Request", py.get_type::<crate::request::Request>())
                .unwrap();
            py.run(
                c"
import asyncio, gc, weakref

class Node:
    pass

async def main():
    proto = RsgiHttpProtocol(body=b'', request_id=101)
    transport = proto.response_stream(200, [])
    fut = proto.client_disconnect()
    node = Node()
    fut.add_done_callback(lambda _f, p=proto, n=node: (p, n))
    node.owner = proto
    ref = weakref.ref(node)
    del fut, proto, node

    gc.collect()
    assert ref() is not None, 'live RsgiTransport must keep shared stream future alive'

    del transport
    gc.collect()
    assert ref() is None, 'stream cycle must be reclaimed once RsgiTransport drops'

    req = Request.from_parts('GET', '/warm')
    warm = [RsgiHttpProtocol(body=b'', request_id=i) for i in range(140)]
    del warm
    for round_idx in range(2):
        refs = []
        for i in range(140):
            p = RsgiHttpProtocol(body=b'', request_id=500 + i) if i % 2 == 0 else req.rsgi_protocol()
            assert gc.is_tracked(p)
            f = p.client_disconnect()
            n = Node()
            f.add_done_callback(lambda _f, p=p, n=n: (p, n))
            n.owner = p
            refs.append(weakref.ref(n))
            del f, p, n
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
