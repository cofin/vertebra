//! RSGI 2.0 HTTP protocol implementation (`RsgiHttpProtocol`, `RsgiHttpReader`, `RsgiHttpWriter`, `drive_rsgi_batch`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use pyo3::exceptions::{
    PyConnectionResetError, PyIOError, PyRuntimeError, PyTypeError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::PyBytes;

use vertebra_core::ipc::{FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::transport::{BatchSnapshot, decode_headers_raw};

use crate::asgi::awaitables::{ValueAwaitable, get_empty_awaitable};
use crate::asgi::batch::{
    ContextEnterGuard, CoroStep, QueuedBatchRelease, complete_batch_future, copy_current_context,
    run_callback_on_stopped_loop, step_coro_once,
};
use crate::asgi::finalize::log_snapshot_exception;
use crate::asgi::protocol::{AsgiBodySource, create_loop_future};
use crate::asgi::{
    BatchTargets, FlushedProtocolResponse, LoopExecutionMode, PreparedRawBody, ProtocolFinalizer,
    RequestTaskScope, classify_loop_mode, collect_batch_targets, decrement_active_request_tasks,
    encode_py_headers_into, increment_active_request_tasks,
};
use crate::response::{Response, read_file_range_sync};
use crate::rsgi::scope::{RsgiScope, RsgiServerMeta};
use crate::rsgi::{RSGIProtocolClosed, RSGIProtocolError, RSGIReadError};
use crate::transport::{
    ResponseSubmitter, closed_streams, shm_transport_initialized, with_buffer_slice,
};

#[pyclass(name = "_RsgiCancelHandle", frozen, immutable_type)]
pub(crate) struct RsgiCancelHandle {
    cancelled: Option<Arc<AtomicBool>>,
}

impl RsgiCancelHandle {
    pub(crate) fn noop(py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(Py::new(py, Self { cancelled: None })?.into_any())
    }

    pub(crate) fn with_flag(py: Python<'_>, flag: Arc<AtomicBool>) -> PyResult<Py<PyAny>> {
        Ok(Py::new(
            py,
            Self {
                cancelled: Some(flag),
            },
        )?
        .into_any())
    }
}

#[pymethods]
impl RsgiCancelHandle {
    fn __call__(&self) {
        if let Some(ref flag) = self.cancelled {
            flag.store(true, Ordering::Release);
        }
    }
}

struct WriteDoneCallbacks {
    on_done: Option<Py<PyAny>>,
    on_error: Option<Py<PyAny>>,
}

#[pyclass(name = "_RsgiWriteDoneCallback", frozen, immutable_type)]
pub(crate) struct RsgiWriteDoneCallback {
    cancelled: Arc<AtomicBool>,
    callbacks: Mutex<WriteDoneCallbacks>,
}

impl RsgiWriteDoneCallback {
    pub(crate) fn attach(
        py: Python<'_>,
        fut: &Bound<'_, PyAny>,
        on_done: &Bound<'_, PyAny>,
        on_error: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let cancelled = Arc::new(AtomicBool::new(false));
        let cb = Py::new(
            py,
            Self {
                cancelled: Arc::clone(&cancelled),
                callbacks: Mutex::new(WriteDoneCallbacks {
                    on_done: Some(on_done.clone().unbind()),
                    on_error: Some(on_error.clone().unbind()),
                }),
            },
        )?;
        fut.call_method1(pyo3::intern!(py, "add_done_callback"), (cb,))?;
        RsgiCancelHandle::with_flag(py, cancelled)
    }
}

#[pymethods]
impl RsgiWriteDoneCallback {
    fn __call__(&self, py: Python<'_>, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        let (on_done, on_error) = {
            let mut guard = self
                .callbacks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (guard.on_done.take(), guard.on_error.take())
        };
        let is_error = if fut
            .call_method0(pyo3::intern!(py, "cancelled"))?
            .is_truthy()?
        {
            true
        } else {
            match fut.call_method0(pyo3::intern!(py, "exception")) {
                Ok(exc) => !exc.is_none(),
                Err(_) => true,
            }
        };
        if !self.cancelled.swap(true, Ordering::AcqRel) {
            if is_error {
                if let Some(err_cb) = on_error {
                    err_cb.bind(py).call0()?;
                }
            } else if let Some(done_cb) = on_done {
                done_cb.bind(py).call0()?;
            }
        }
        Ok(())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(guard) = self.callbacks.try_lock() {
            visit.call(&guard.on_done)?;
            visit.call(&guard.on_error)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let cleared = {
            let mut guard = self
                .callbacks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (guard.on_done.take(), guard.on_error.take())
        };
        drop(cleared);
    }
}

#[inline]
pub(crate) fn encode_rsgi_headers(py: Python<'_>, headers: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    let mut headers_raw = Vec::new();
    let mut has_cl = false;
    encode_py_headers_into(py, headers, &mut headers_raw, &mut has_cl)?;
    Ok(headers_raw)
}

pub(crate) enum ExtractedRsgiBody {
    Py(Py<PyBytes>),
    Shared(Bytes),
}

impl ExtractedRsgiBody {
    #[inline]
    pub(crate) fn extract(py: Python<'_>, body: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(py_b) = body.cast_exact::<PyBytes>() {
            Ok(Self::Py(py_b.clone().unbind()))
        } else {
            Ok(Self::Shared(crate::response::extract_byte_buffer(
                py, body,
            )?))
        }
    }

    #[inline]
    pub(crate) fn as_slice<'a>(&'a self, py: Python<'a>) -> &'a [u8] {
        match self {
            Self::Py(py_b) => py_b.bind(py).as_bytes(),
            Self::Shared(bytes) => bytes.as_ref(),
        }
    }
}

struct RsgiStreamInner {
    headers_raw: Vec<u8>,
    stream_started: bool,
    stream_closed: bool,
    disconnect_future: Option<Py<PyAny>>,
    disconnect_callbacks: Vec<(Arc<AtomicBool>, Py<PyAny>)>,
}

/// Lazily allocated shared state for streaming RSGI responses (`writer`).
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
        let (fut, callbacks) = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            (
                guard.disconnect_future.take(),
                std::mem::take(&mut guard.disconnect_callbacks),
            )
        };
        if let Some(fut) = fut {
            let _ = fut
                .bind(py)
                .call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
        }
        for (cancelled, cb) in callbacks {
            if !cancelled.swap(true, Ordering::AcqRel) {
                let _ = cb.bind(py).call0();
            }
        }
        Ok(())
    }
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

/// RSGI 2.0 request body chunk reader returned by `RsgiHttpProtocol.reader()`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "RsgiHttpReader",
        module = "vertebra._vertebra",
        frozen,
        freelist = 128,
        immutable_type
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "RsgiHttpReader",
        module = "vertebra._vertebra",
        frozen,
        immutable_type
    )
)]
pub struct RsgiHttpReader {
    body_source: AsgiBodySource,
    eof: AtomicBool,
    iter_yielded_eof: AtomicBool,
}

#[pymethods]
impl RsgiHttpReader {
    /// Read the next `(chunk, eof)` pair (binding mode) or invoke callbacks (protocol mode).
    #[pyo3(signature = (on_data=None, on_error=None))]
    pub fn read(
        &self,
        py: Python<'_>,
        on_data: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match (on_data, on_error) {
            (Some(ok_cb), Some(err_cb)) => {
                if self.eof.swap(true, Ordering::AcqRel) {
                    err_cb.call0()?;
                } else {
                    let chunk = PyBytes::new(py, self.body_source.as_slice());
                    ok_cb.call1((chunk, true))?;
                }
                RsgiCancelHandle::noop(py)
            }
            (None, None) => {
                if self.eof.swap(true, Ordering::AcqRel) {
                    return Err(RSGIReadError::new_err("request body stream ended"));
                }
                let pair = (PyBytes::new(py, self.body_source.as_slice()), true)
                    .into_pyobject(py)?
                    .into_any()
                    .unbind();
                Ok(ValueAwaitable::with_value(py, pair)?.into_any())
            }
            _ => Err(PyTypeError::new_err(
                "read() accepts either no arguments or both on_data and on_error callbacks",
            )),
        }
    }

    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Option<Py<ValueAwaitable>>> {
        if !self.eof.swap(true, Ordering::AcqRel) {
            self.iter_yielded_eof.store(true, Ordering::Release);
            let chunk = PyBytes::new(py, self.body_source.as_slice())
                .into_any()
                .unbind();
            return ValueAwaitable::with_value(py, chunk).map(Some);
        }
        if self.iter_yielded_eof.load(Ordering::Acquire) {
            return Ok(None);
        }
        Err(RSGIReadError::new_err("request body stream ended"))
    }
}

enum SendChunkOutcome {
    Ready,
    Pending(Py<PyAny>),
}

/// Progressive streaming writer returned by `RsgiHttpProtocol.writer(status, headers)`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "RsgiHttpWriter",
        module = "vertebra._vertebra",
        frozen,
        freelist = 128,
        immutable_type
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "RsgiHttpWriter",
        module = "vertebra._vertebra",
        frozen,
        immutable_type
    )
)]
#[derive(Clone)]
pub struct RsgiHttpWriter {
    stream: Arc<RsgiStreamState>,
}

impl RsgiHttpWriter {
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
                    disconnect_callbacks: Vec::new(),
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

    fn send_chunk_raw(&self, py: Python<'_>, data: &[u8]) -> PyResult<SendChunkOutcome> {
        if !self.stream.direct_submit {
            let st = self
                .stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            if st.stream_closed {
                return Err(RSGIProtocolClosed::new_err(
                    "RSGI response stream is closed",
                ));
            }
            drop(st);
            if let Some(ref chunks) = self.stream.stream_chunks {
                let mut guard = chunks
                    .lock()
                    .map_err(|_| PyRuntimeError::new_err("stream chunks lock poisoned"))?;
                guard.extend_from_slice(data);
            }
            return Ok(SendChunkOutcome::Ready);
        }

        if self.stream.disconnected.load(Ordering::Acquire) {
            if let Ok(mut st) = self.stream.inner.lock() {
                st.stream_closed = true;
            }
            return Err(RSGIProtocolClosed::new_err(
                "RSGI response stream is closed",
            ));
        }

        let (flags, headers_raw) = {
            let mut st = self
                .stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            if st.stream_closed {
                return Err(RSGIProtocolClosed::new_err(
                    "RSGI response stream is closed",
                ));
            }
            if !st.stream_started {
                st.stream_started = true;
                (
                    FLAG_STREAMING | FLAG_HEADERS_SENT,
                    std::mem::take(&mut st.headers_raw),
                )
            } else {
                if data.is_empty() {
                    return Ok(SendChunkOutcome::Ready);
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
                        return Ok(SendChunkOutcome::Pending(fut));
                    }
                }
                Ok(SendChunkOutcome::Ready)
            }
            Err(err) => {
                if err.is_instance_of::<PyConnectionResetError>(py) {
                    if let Ok(mut st) = self.stream.inner.lock() {
                        st.stream_closed = true;
                    }
                    let _ = self.stream.notify_disconnect(py);
                    return Err(RSGIProtocolClosed::new_err(
                        "RSGI response stream is closed",
                    ));
                }
                Err(err)
            }
        }
    }

    fn dispatch_write(
        &self,
        py: Python<'_>,
        data: &[u8],
        on_done: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match (on_done, on_error) {
            (Some(done_cb), Some(err_cb)) => match self.send_chunk_raw(py, data) {
                Ok(SendChunkOutcome::Ready) => {
                    done_cb.call0()?;
                    RsgiCancelHandle::noop(py)
                }
                Ok(SendChunkOutcome::Pending(fut)) => {
                    RsgiWriteDoneCallback::attach(py, fut.bind(py), done_cb, err_cb)
                }
                Err(err) if err.is_instance_of::<RSGIProtocolClosed>(py) => {
                    err_cb.call0()?;
                    RsgiCancelHandle::noop(py)
                }
                Err(err) => Err(err),
            },
            (None, None) => match self.send_chunk_raw(py, data)? {
                SendChunkOutcome::Ready => Ok(get_empty_awaitable(py)?.into_any()),
                SendChunkOutcome::Pending(fut) => Ok(fut),
            },
            _ => Err(PyTypeError::new_err(
                "write_*() accepts either no callbacks or both on_done and on_error",
            )),
        }
    }
}

#[pymethods]
impl RsgiHttpWriter {
    #[pyo3(signature = (data, on_done=None, on_error=None))]
    pub fn write_bytes(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        on_done: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        with_buffer_slice(py, data, |slice| {
            self.dispatch_write(py, slice, on_done, on_error)
        })
    }

    #[pyo3(signature = (data, on_done=None, on_error=None))]
    pub fn write_str(
        &self,
        py: Python<'_>,
        data: &str,
        on_done: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.dispatch_write(py, data.as_bytes(), on_done, on_error)
    }

    /// Abort the streaming response so the client observes an incomplete stream.
    pub fn abort(&self, py: Python<'_>) -> PyResult<bool> {
        let should_emit = {
            let mut st = self
                .stream
                .inner
                .lock()
                .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
            if st.stream_closed {
                return Ok(false);
            }
            st.stream_closed = true;
            st.stream_started = true;
            self.stream.direct_submit
        };
        if should_emit {
            closed_streams::forget_stream_with_py(py, self.stream.request_id);
            match ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.stream.request_id,
                self.stream.status,
                FLAG_STREAMING | FLAG_ERROR,
                b"",
                b"",
            ) {
                Ok(()) => {}
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                    let _ = self.stream.notify_disconnect(py);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(true)
    }
}

#[derive(Default)]
struct HttpProtocolState {
    started: bool,
    submitted: bool,
    immediate_submit: bool,
    status: u16,
    headers_raw: Vec<u8>,
    single_body_py: Option<Py<PyBytes>>,
    body_bytes: Option<Bytes>,
    body: Vec<u8>,
    file_path: Option<String>,
    file_range: Option<(u64, u64)>,
    loop_obj: Option<Py<PyAny>>,
    disconnect_future: Option<Py<PyAny>>,
    disconnect_callbacks: Vec<(Arc<AtomicBool>, Py<PyAny>)>,
    stream: Option<Arc<RsgiStreamState>>,
}

/// RSGI 2.0 HTTP protocol handler supporting unary, file, file-range, and streaming responses.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "RsgiHttpProtocol",
        module = "vertebra._vertebra",
        frozen,
        freelist = 128,
        immutable_type
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "RsgiHttpProtocol",
        module = "vertebra._vertebra",
        frozen,
        immutable_type
    )
)]
pub struct RsgiHttpProtocol {
    body_source: AsgiBodySource,
    request_id: u64,
    direct_submit: bool,
    body_consumed: AtomicBool,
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

    fn write_file_common(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
        range: Option<(u64, u64)>,
    ) -> PyResult<()> {
        if self.lock_state()?.started {
            return Ok(());
        }
        let headers_raw = encode_rsgi_headers(py, headers)?;
        let (start, end, err_prefix) = match range {
            Some((s, e)) => (Some(s), Some(e), "failed to read range from"),
            None => (None, None, "failed to read file"),
        };
        let path_owned = file.clone();
        let body_bytes = py
            .detach(|| read_file_range_sync(&path_owned, start, end))
            .map_err(|e| PyIOError::new_err(format!("{err_prefix} {file}: {e}")))?;

        let immediate = {
            let mut st = self.lock_state()?;
            if st.started {
                return Ok(());
            }
            st.started = true;
            st.status = status;
            st.headers_raw.clear();
            st.single_body_py = None;
            st.body_bytes = None;
            st.body.clear();
            st.file_path = Some(file);
            st.file_range = range;
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some((headers_raw, body_bytes))
            } else {
                st.headers_raw = headers_raw;
                st.body_bytes = Some(body_bytes);
                None
            }
        };
        if let Some((hdrs, payload)) = immediate {
            ResponseSubmitter::submit_raw_inner(py, self.request_id, status, &hdrs, &payload)?;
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
            body_consumed: AtomicBool::new(false),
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
            body_consumed: AtomicBool::new(false),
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
        } else if let Some(shared) = st.body_bytes.take() {
            if shared.is_empty() {
                PreparedRawBody::Empty
            } else {
                PreparedRawBody::Shared(shared)
            }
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
                    Some(FlushedProtocolResponse::empty_500(self.request_id))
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

    pub(crate) fn writer_with_ref(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        slf: Option<&Bound<'_, Self>>,
    ) -> PyResult<RsgiHttpWriter> {
        if self.lock_state()?.started {
            return Err(RSGIProtocolError::new_err("RSGI response already started"));
        }
        let headers_raw = encode_rsgi_headers(py, headers)?;
        let (stream, loop_for_reg) = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))?;
            if st.started {
                return Err(RSGIProtocolError::new_err("RSGI response already started"));
            }
            st.started = true;
            st.status = status;
            st.headers_raw.clear();
            st.single_body_py = None;
            st.body_bytes = None;
            if self.direct_submit {
                st.submitted = true;
            }
            let existing_fut = st.disconnect_future.take();
            let existing_cbs = std::mem::take(&mut st.disconnect_callbacks);
            let cached_loop = st.loop_obj.as_ref().map(|l| l.clone_ref(py));
            let stream = Arc::new(RsgiStreamState {
                request_id: self.request_id,
                direct_submit: self.direct_submit,
                status,
                inner: Mutex::new(RsgiStreamInner {
                    headers_raw,
                    stream_started: false,
                    stream_closed: false,
                    disconnect_future: existing_fut,
                    disconnect_callbacks: existing_cbs,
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
        Ok(RsgiHttpWriter::from_stream(stream))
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
                Some(FlushedProtocolResponse::empty_500(self.request_id))
            }
        };
        if let Some(stream) = direct_stream {
            return self
                .finish_direct_stream_error(py, &stream)
                .ok()
                .filter(|&send_500| send_500)
                .map(|_| FlushedProtocolResponse::empty_500(self.request_id));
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
                ResponseSubmitter::submit_raw_inner(py, self.request_id, 500, b"", b"")?;
            }
            return Ok(());
        }
        if should_send_500 {
            ResponseSubmitter::submit_raw_inner(py, self.request_id, 500, b"", b"")?;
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
                body_consumed: AtomicBool::new(false),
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
            for (_, cb) in &st.disconnect_callbacks {
                visit.call(cb)?;
            }
            // Only claim GC ownership of stream-held Python objects when no `RsgiHttpWriter`
            // (or other caller) shares the `Arc`; `Arc::get_mut` also provides Acquire ordering.
            if let Some(stream) = st.stream.as_mut().and_then(Arc::get_mut) {
                if let Ok(inner) = stream.inner.get_mut() {
                    visit.call(&inner.disconnect_future)?;
                    for (_, cb) in &inner.disconnect_callbacks {
                        visit.call(cb)?;
                    }
                }
                if let Ok(stream_loop) = stream.loop_obj.get_mut() {
                    visit.call(&*stream_loop)?;
                }
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let (single_body, loop_obj, disconnect_future, disconnect_callbacks, stream) = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                st.single_body_py.take(),
                st.loop_obj.take(),
                st.disconnect_future.take(),
                std::mem::take(&mut st.disconnect_callbacks),
                st.stream.take(),
            )
        };
        if let Some(owned) = stream.and_then(Arc::into_inner) {
            let inner = owned
                .inner
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let stream_loop = owned
                .loop_obj
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            drop((
                inner.disconnect_future,
                inner.disconnect_callbacks,
                stream_loop,
            ));
        }
        drop((
            single_body,
            loop_obj,
            disconnect_future,
            disconnect_callbacks,
        ));
    }

    /// Receive the complete request body once (`await protocol.read()` or callback protocol mode).
    #[pyo3(signature = (on_data=None, on_error=None))]
    pub fn read(
        &self,
        py: Python<'_>,
        on_data: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match (on_data, on_error) {
            (Some(ok_cb), Some(_err_cb)) => {
                if self.body_consumed.swap(true, Ordering::AcqRel) {
                    return Ok(py.None());
                }
                let py_bytes = PyBytes::new(py, self.body_source.as_slice());
                ok_cb.call1((py_bytes,))?;
                RsgiCancelHandle::noop(py)
            }
            (None, None) => {
                if self.body_consumed.swap(true, Ordering::AcqRel) {
                    return Err(RSGIProtocolError::new_err("request body already consumed"));
                }
                let py_bytes = PyBytes::new(py, self.body_source.as_slice())
                    .into_any()
                    .unbind();
                Ok(ValueAwaitable::with_value(py, py_bytes)?.into_any())
            }
            _ => Err(PyTypeError::new_err(
                "read() accepts either no arguments or both on_data and on_error callbacks",
            )),
        }
    }

    /// Return a chunked `RsgiHttpReader` for the request body (single consumption).
    pub fn reader(&self) -> PyResult<RsgiHttpReader> {
        if self.body_consumed.swap(true, Ordering::AcqRel) {
            return Err(RSGIProtocolError::new_err("request body already consumed"));
        }
        Ok(RsgiHttpReader {
            body_source: self.body_source.clone(),
            eof: AtomicBool::new(false),
            iter_yielded_eof: AtomicBool::new(false),
        })
    }

    /// Watch for client disconnect (`await protocol.watch()` or `protocol.watch(on_disconnect)`).
    #[pyo3(signature = (on_disconnect=None))]
    pub fn watch(
        &self,
        py: Python<'_>,
        on_disconnect: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Some(cb) = on_disconnect {
            if self.disconnected.load(Ordering::Acquire) {
                return Ok(py.None());
            }
            let cancelled = Arc::new(AtomicBool::new(false));
            let cb_py = cb.clone().unbind();
            let stream = {
                let mut st = self.lock_state()?;
                if let Some(ref stream) = st.stream {
                    Some(Arc::clone(stream))
                } else if self.disconnected.load(Ordering::Acquire) {
                    return Ok(py.None());
                } else {
                    st.disconnect_callbacks
                        .push((Arc::clone(&cancelled), cb_py));
                    return RsgiCancelHandle::with_flag(py, cancelled);
                }
            };
            if let Some(stream) = stream {
                if stream.disconnected.load(Ordering::Acquire) {
                    return Ok(py.None());
                }
                let mut inner = stream
                    .inner
                    .lock()
                    .map_err(|_| PyRuntimeError::new_err("stream state lock poisoned"))?;
                if stream.disconnected.load(Ordering::Acquire) {
                    return Ok(py.None());
                }
                inner
                    .disconnect_callbacks
                    .push((Arc::clone(&cancelled), cb_py));
            }
            return RsgiCancelHandle::with_flag(py, cancelled);
        }

        if self.disconnected.load(Ordering::Acquire) {
            let awaitable = get_empty_awaitable(py)?;
            return Ok(awaitable.into_any());
        }

        let (stream, maybe_loop) = {
            let st = self.lock_state()?;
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
            let mut st = self.lock_state()?;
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

    /// Signal client disconnect to resolve `watch()` awaitables and callbacks.
    pub fn notify_disconnect(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnected.store(true, Ordering::Release);
        let (fut, callbacks, stream) = {
            let mut st = self.lock_state()?;
            (
                st.disconnect_future.take(),
                std::mem::take(&mut st.disconnect_callbacks),
                st.stream.clone(),
            )
        };
        if let Some(fut) = fut {
            let _ = fut
                .bind(py)
                .call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
        }
        for (cancelled, cb) in callbacks {
            if !cancelled.swap(true, Ordering::AcqRel) {
                let _ = cb.bind(py).call0();
            }
        }
        if let Some(stream) = stream {
            stream.notify_disconnect(py)?;
        }
        Ok(())
    }

    /// Emit an empty-body HTTP response (first response wins).
    pub fn write(&self, py: Python<'_>, status: u16, headers: &Bound<'_, PyAny>) -> PyResult<()> {
        if self.lock_state()?.started {
            return Ok(());
        }
        let headers_raw = encode_rsgi_headers(py, headers)?;
        let immediate_headers = {
            let mut st = self.lock_state()?;
            if st.started {
                return Ok(());
            }
            st.started = true;
            st.status = status;
            st.headers_raw.clear();
            st.single_body_py = None;
            st.body_bytes = None;
            st.body.clear();
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some(headers_raw)
            } else {
                st.headers_raw = headers_raw;
                None
            }
        };
        if let Some(hdrs) = immediate_headers {
            ResponseSubmitter::submit_raw_inner(py, self.request_id, status, &hdrs, b"")?;
        }
        Ok(())
    }

    /// Emit a UTF-8 string HTTP response (first response wins).
    pub fn write_str(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        body: &str,
    ) -> PyResult<()> {
        if self.lock_state()?.started {
            return Ok(());
        }
        let headers_raw = encode_rsgi_headers(py, headers)?;
        let immediate_headers = {
            let mut st = self.lock_state()?;
            if st.started {
                return Ok(());
            }
            st.started = true;
            st.status = status;
            st.headers_raw.clear();
            st.single_body_py = None;
            st.body_bytes = None;
            st.body.clear();
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some(headers_raw)
            } else {
                st.headers_raw = headers_raw;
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

    /// Emit a binary HTTP response (first response wins).
    pub fn write_bytes(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        body: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if self.lock_state()?.started {
            return Ok(());
        }
        let headers_raw = encode_rsgi_headers(py, headers)?;
        let extracted = ExtractedRsgiBody::extract(py, body)?;
        let immediate = {
            let mut st = self.lock_state()?;
            if st.started {
                return Ok(());
            }
            st.started = true;
            st.status = status;
            st.headers_raw.clear();
            st.single_body_py = None;
            st.body_bytes = None;
            st.body.clear();
            if self.direct_submit && st.immediate_submit && !st.submitted {
                st.submitted = true;
                Some((headers_raw, extracted))
            } else {
                st.headers_raw = headers_raw;
                match extracted {
                    ExtractedRsgiBody::Py(py_b) => {
                        if !py_b.bind(py).as_bytes().is_empty() {
                            st.single_body_py = Some(py_b);
                        }
                    }
                    ExtractedRsgiBody::Shared(bytes) => {
                        if !bytes.is_empty() {
                            st.body_bytes = Some(bytes);
                        }
                    }
                }
                None
            }
        };
        if let Some((hdrs, payload)) = immediate {
            ResponseSubmitter::submit_raw_inner(
                py,
                self.request_id,
                status,
                &hdrs,
                payload.as_slice(py),
            )?;
        }
        Ok(())
    }

    /// Emit a file response without injecting `Content-Length` (first response wins).
    pub fn write_file(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
    ) -> PyResult<()> {
        self.write_file_common(py, status, headers, file, None)
    }

    /// Emit a partial-file response for `[start, end)` without injecting `Content-Length`.
    pub fn write_file_range(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
        start: u64,
        end: u64,
    ) -> PyResult<()> {
        if self.lock_state()?.started {
            return Ok(());
        }
        if start >= end {
            return Err(PyValueError::new_err(
                "Invalid file range: start must be less than end",
            ));
        }
        self.write_file_common(py, status, headers, file, Some((start, end)))
    }

    /// Start a streaming response and return an `RsgiHttpWriter`; raises `RSGIProtocolError` if already responded.
    pub fn writer(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
    ) -> PyResult<RsgiHttpWriter> {
        slf.get().writer_with_ref(py, status, headers, Some(slf))
    }

    /// Finalize the protocol; emits an empty 500 response if no response was sent.
    pub fn close(&self, py: Python<'_>) -> PyResult<()> {
        if self.direct_submit {
            return self.finalize_async_return(py);
        }
        let mut st = self.lock_state()?;
        if let Some(ref stream) = st.stream {
            if let Ok(mut inner) = stream.inner.lock() {
                inner.stream_closed = true;
            }
        } else if !st.started {
            st.started = true;
            st.status = 500;
            st.headers_raw.clear();
            st.single_body_py = None;
            st.body_bytes = None;
            st.body.clear();
        }
        Ok(())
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
        let mut st = self.lock_state()?;
        if !st.started {
            st.started = true;
            return Ok(Response {
                status: 500,
                body: Bytes::new(),
                headers: Vec::new(),
                request_id: self.request_id,
            });
        }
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
        } else if let Some(shared) = st.body_bytes.take() {
            shared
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

    drop(tasks);
    if !ready_responses.is_empty() {
        ResponseSubmitter::submit_batch_flushed(py, ready_responses)?;
    }

    Ok((completed_inline, spawned_tasks))
}

/// Drive a batch of RSGI 2.0 HTTP requests using C-API `PyIter_Send` single-step execution.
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
        indices=None,
        is_current_loop=false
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
    is_current_loop: bool,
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
    if is_current_loop
        && let Some(lp) = loop_obj
        && !lp.is_none()
    {
        let (completed, _) =
            drive_rsgi_targets_inline(py, app, &targets, Some(lp), false, shared_meta)?;
        return Ok(completed);
    }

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
                body_consumed: AtomicBool::new(false),
                disconnected: AtomicBool::new(false),
                state: Mutex::new(HttpProtocolState {
                    status: 200,
                    ..HttpProtocolState::default()
                }),
            };
            proto.notify_disconnect(py).expect("notify disconnect");
            let empty_hdrs = PyList::empty(py);
            let writer = proto
                .writer_with_ref(py, 200, empty_hdrs.as_any(), None)
                .expect("create writer");
            let err = writer
                .write_str(py, "after-disconnect", None, None)
                .expect_err("closed stream must raise RSGIProtocolClosed");
            assert!(err.is_instance_of::<RSGIProtocolClosed>(py));

            assert!(proto.take_error_for_batch(py).is_none());
            proto
                .finalize_async_error(py)
                .expect("finalize_async_error must succeed without submitting 500");
        });

        bridge.clear_response_sink();
        assert_eq!(unary_count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn first_response_wins_body_single_consumption_abort_and_empty_500() {
        Python::attach(|py| {
            let unary = RsgiHttpProtocol::new(Bytes::from_static(b"req"), 42);
            assert!(
                unary.state.lock().unwrap().stream.is_none(),
                "unary protocol must not allocate stream state eagerly"
            );
            let empty_hdrs = PyList::empty(py);
            unary
                .write_str(py, 200, empty_hdrs.as_any(), "hello")
                .expect("unary write_str");
            unary
                .write_str(py, 201, empty_hdrs.as_any(), "ignored")
                .expect("second write ignored");
            let second_writer_err = unary
                .writer_with_ref(py, 200, empty_hdrs.as_any(), None)
                .err()
                .expect("writer after response must raise RSGIProtocolError");
            assert!(second_writer_err.is_instance_of::<RSGIProtocolError>(py));
            assert!(unary.state.lock().unwrap().stream.is_none());
            let resp = unary.take_response(py).expect("take unary response");
            assert_eq!(resp.status, 200);
            assert_eq!(resp.body.as_ref(), b"hello");

            let _ = unary.read(py, None, None).expect("first read");
            let second_read_err = unary
                .read(py, None, None)
                .expect_err("second read must raise RSGIProtocolError");
            assert!(second_read_err.is_instance_of::<RSGIProtocolError>(py));
            let reader_after_read = unary
                .reader()
                .err()
                .expect("reader after read must raise RSGIProtocolError");
            assert!(reader_after_read.is_instance_of::<RSGIProtocolError>(py));

            let empty_proto = RsgiHttpProtocol::new(Bytes::new(), 44);
            empty_proto.close(py).expect("close without response");
            let fallback = empty_proto.take_response(py).expect("take empty 500");
            assert_eq!(fallback.status, 500);
            assert!(fallback.body.is_empty());
            assert!(fallback.headers.is_empty());

            let streaming = RsgiHttpProtocol::new(Bytes::new(), 43);
            let writer = streaming
                .writer_with_ref(py, 202, empty_hdrs.as_any(), None)
                .expect("writer");
            assert!(streaming.state.lock().unwrap().stream.is_some());
            writer.write_str(py, "part1-", None, None).expect("chunk 1");
            let b_part2 = PyBytes::new(py, b"part2");
            writer
                .write_bytes(py, b_part2.as_any(), None, None)
                .expect("chunk 2");
            assert!(writer.abort(py).expect("first abort"));
            assert!(!writer.abort(py).expect("second abort"));
            let after_abort = writer
                .write_str(py, "late", None, None)
                .expect_err("write after abort must raise RSGIProtocolClosed");
            assert!(after_abort.is_instance_of::<RSGIProtocolClosed>(py));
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
            assert_eq!(scope.rsgi_version(py).to_str().unwrap(), "2.0");
            assert_eq!(scope.server(py).to_str().unwrap(), "api.internal:9000");
            assert_eq!(
                scope.client(py).unwrap().to_str().unwrap(),
                "10.0.0.5:41234"
            );
            assert_eq!(scope.path(py).unwrap().to_str().unwrap(), "/items");
            assert_eq!(scope.scheme(py).to_str().unwrap(), "http");
            assert!(scope.authority().is_none());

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
    fn rsgi_stream_gc_preserves_live_writer_and_reclaims_after_drop() {
        use pyo3::types::PyDict;

        Python::attach(|py| {
            let proto = RsgiHttpProtocol::py_new(py, None, 99, false).unwrap();
            let empty_hdrs = PyList::empty(py);
            let writer = proto
                .get()
                .writer_with_ref(py, 200, empty_hdrs.as_any(), Some(&proto))
                .unwrap();
            let sentinel_fut = PyDict::new(py).into_any().unbind();
            let sentinel_loop = PyDict::new(py).into_any().unbind();
            writer.stream.inner.lock().unwrap().disconnect_future =
                Some(sentinel_fut.clone_ref(py));
            *writer.stream.loop_obj.lock().unwrap() = Some(sentinel_loop.clone_ref(py));

            proto.get().__clear__();
            assert!(
                writer
                    .stream
                    .inner
                    .lock()
                    .unwrap()
                    .disconnect_future
                    .is_some()
            );
            assert!(writer.stream.loop_obj.lock().unwrap().is_some());
            drop((writer, proto, sentinel_fut, sentinel_loop));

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
    writer = proto.writer(200, [])
    fut = proto.watch()
    node = Node()
    fut.add_done_callback(lambda _f, p=proto, n=node: (p, n))
    node.owner = proto
    ref = weakref.ref(node)
    del fut, proto, node

    gc.collect()
    assert ref() is not None, 'live RsgiHttpWriter must keep shared stream future alive'

    del writer
    gc.collect()
    assert ref() is None, 'stream cycle must be reclaimed once RsgiHttpWriter drops'

    req = Request.from_parts('GET', '/warm')
    warm = [RsgiHttpProtocol(body=b'', request_id=i) for i in range(140)]
    del warm
    for round_idx in range(2):
        refs = []
        for i in range(140):
            p = RsgiHttpProtocol(body=b'', request_id=500 + i) if i % 2 == 0 else req.rsgi_protocol()
            assert gc.is_tracked(p)
            f = p.watch()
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
