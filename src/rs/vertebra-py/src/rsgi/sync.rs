//! RSGI 2.0 synchronous HTTP binding (`RsgiSyncHttpProtocol`, `RsgiSyncHttpReader`, `RsgiSyncHttpWriter`, `drive_rsgi_sync_batch`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyIOError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use vertebra_core::ipc::{FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::transport::{BatchSnapshot, decode_headers_raw};

use crate::asgi::finalize::log_snapshot_exception;
use crate::asgi::protocol::AsgiBodySource;
use crate::asgi::{FlushedProtocolResponse, PreparedRawBody, collect_batch_targets};
use crate::response::{Response, read_file_range_sync};
use crate::rsgi::http::{ExtractedRsgiBody, encode_rsgi_headers};
use crate::rsgi::scope::RsgiServerMeta;
use crate::rsgi::{RSGIProtocolClosed, RSGIProtocolError, RSGIReadError};
use crate::transport::{
    ResponseSubmitter, closed_streams, shm_transport_initialized, with_buffer_slice,
};
use crate::wsgi::pool::global_wsgi_executor;
use crate::wsgi::runner::targets_to_wsgi_items;

struct SyncStreamInner {
    headers_raw: Vec<u8>,
    stream_started: bool,
    stream_closed: bool,
}

struct SyncStreamState {
    request_id: u64,
    direct_submit: bool,
    status: u16,
    inner: Mutex<SyncStreamInner>,
    stream_chunks: Option<Arc<Mutex<Vec<u8>>>>,
    disconnected: Arc<(Mutex<bool>, Condvar)>,
}

/// Synchronous RSGI 2.0 request body chunk reader returned by `RsgiSyncHttpProtocol.reader()`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RsgiSyncHttpReader", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RsgiSyncHttpReader", frozen, immutable_type)
)]
pub struct RsgiSyncHttpReader {
    body_source: AsgiBodySource,
    eof: AtomicBool,
    iter_yielded_eof: AtomicBool,
}

#[pymethods]
impl RsgiSyncHttpReader {
    /// Return `(chunk, eof)`; raises `RSGIReadError` once the body has ended.
    pub fn read<'py>(&self, py: Python<'py>) -> PyResult<(Bound<'py, PyBytes>, bool)> {
        if self.eof.swap(true, Ordering::AcqRel) {
            return Err(RSGIReadError::new_err("request body stream ended"));
        }
        Ok((PyBytes::new(py, self.body_source.as_slice()), true))
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        if !self.eof.swap(true, Ordering::AcqRel) {
            self.iter_yielded_eof.store(true, Ordering::Release);
            return Ok(Some(PyBytes::new(py, self.body_source.as_slice())));
        }
        if self.iter_yielded_eof.load(Ordering::Acquire) {
            return Ok(None);
        }
        Err(RSGIReadError::new_err("request body stream ended"))
    }
}

/// Synchronous RSGI 2.0 streaming writer returned by `RsgiSyncHttpProtocol.writer(status, headers)`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RsgiSyncHttpWriter", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RsgiSyncHttpWriter", frozen, immutable_type)
)]
#[derive(Clone)]
pub struct RsgiSyncHttpWriter {
    stream: Arc<SyncStreamState>,
}

impl RsgiSyncHttpWriter {
    fn write_chunk(&self, py: Python<'_>, data: &[u8]) -> PyResult<()> {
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
            return Ok(());
        }

        if *self
            .stream
            .disconnected
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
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
                    return Ok(());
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
            Ok(()) => Ok(()),
            Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                if let Ok(mut st) = self.stream.inner.lock() {
                    st.stream_closed = true;
                }
                {
                    let mut d = self
                        .stream
                        .disconnected
                        .0
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *d = true;
                }
                self.stream.disconnected.1.notify_all();
                Err(RSGIProtocolClosed::new_err(
                    "RSGI response stream is closed",
                ))
            }
            Err(err) => Err(err),
        }
    }
}

#[pymethods]
impl RsgiSyncHttpWriter {
    pub fn write_bytes(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        with_buffer_slice(py, data, |slice| self.write_chunk(py, slice))
    }

    pub fn write_str(&self, py: Python<'_>, data: &str) -> PyResult<()> {
        self.write_chunk(py, data.as_bytes())
    }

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
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {}
                Err(err) => return Err(err),
            }
        }
        {
            let mut d = self
                .stream
                .disconnected
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *d = true;
        }
        self.stream.disconnected.1.notify_all();
        Ok(true)
    }
}

#[derive(Default)]
struct SyncProtocolState {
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
    stream: Option<Arc<SyncStreamState>>,
}

/// Synchronous RSGI 2.0 HTTP protocol binding (`--interface rsgi-sync`).
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RsgiSyncHttpProtocol", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RsgiSyncHttpProtocol", frozen, immutable_type)
)]
pub struct RsgiSyncHttpProtocol {
    body_source: AsgiBodySource,
    request_id: u64,
    direct_submit: bool,
    body_consumed: AtomicBool,
    disconnect_registered: AtomicBool,
    disconnected: Arc<(Mutex<bool>, Condvar)>,
    state: Mutex<SyncProtocolState>,
}

impl Drop for RsgiSyncHttpProtocol {
    fn drop(&mut self) {
        self.notify_disconnect();
        if self.disconnect_registered.swap(false, Ordering::AcqRel) {
            closed_streams::forget_stream(self.request_id);
        }
    }
}

impl RsgiSyncHttpProtocol {
    #[inline]
    fn lock_state(&self) -> PyResult<MutexGuard<'_, SyncProtocolState>> {
        self.state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("protocol state lock poisoned"))
    }

    #[inline]
    fn ensure_sync_disconnect_registered(&self, py: Python<'_>) {
        if self.direct_submit
            && shm_transport_initialized()
            && !self.disconnect_registered.swap(true, Ordering::AcqRel)
        {
            closed_streams::register_sync_disconnect(
                Some(py),
                self.request_id,
                Arc::clone(&self.disconnected),
            );
        }
    }

    #[inline]
    fn unregister_disconnect_with_py(&self, py: Python<'_>) {
        if self.disconnect_registered.swap(false, Ordering::AcqRel) {
            closed_streams::forget_stream_with_py(py, self.request_id);
        }
    }

    pub fn new(request_body: Bytes, request_id: u64) -> Self {
        Self {
            body_source: AsgiBodySource::Owned(request_body),
            request_id,
            direct_submit: false,
            body_consumed: AtomicBool::new(false),
            disconnect_registered: AtomicBool::new(false),
            disconnected: Arc::new((Mutex::new(false), Condvar::new())),
            state: Mutex::new(SyncProtocolState {
                status: 200,
                ..SyncProtocolState::default()
            }),
        }
    }

    #[inline]
    pub(crate) fn from_batch(
        batch: Arc<BatchSnapshot>,
        index: usize,
        direct_submit: bool,
        immediate_submit: bool,
    ) -> Self {
        let request_id = batch.node(index).correlation_id;
        Self {
            body_source: AsgiBodySource::Snapshot { batch, index },
            request_id,
            direct_submit,
            body_consumed: AtomicBool::new(false),
            disconnect_registered: AtomicBool::new(false),
            disconnected: Arc::new((Mutex::new(false), Condvar::new())),
            state: Mutex::new(SyncProtocolState {
                status: 200,
                immediate_submit,
                ..SyncProtocolState::default()
            }),
        }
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

    fn extract_prepared(request_id: u64, st: &mut SyncProtocolState) -> FlushedProtocolResponse {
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

    fn finish_direct_stream(&self, py: Python<'_>, stream: &SyncStreamState) -> PyResult<()> {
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
                    self.notify_disconnect();
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    fn finish_direct_stream_error(
        &self,
        py: Python<'_>,
        stream: &SyncStreamState,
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
            } else if !inner.stream_closed
                && !*stream
                    .disconnected
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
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
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let mut direct_stream: Option<Arc<SyncStreamState>> = None;
        let maybe_unary = {
            let Ok(mut st) = self.state.lock() else {
                return Ok(None);
            };
            if self.direct_submit
                && let Some(ref stream) = st.stream
            {
                direct_stream = Some(Arc::clone(stream));
                st.submitted = true;
                None
            } else if st.submitted {
                None
            } else if !st.started {
                st.submitted = true;
                Some(FlushedProtocolResponse::empty_500(self.request_id))
            } else {
                Some(Self::extract_prepared(self.request_id, &mut st))
            }
        };
        if let Some(stream) = direct_stream {
            self.finish_direct_stream(py, &stream)?;
        }
        self.notify_disconnect();
        self.unregister_disconnect_with_py(py);
        Ok(maybe_unary)
    }

    pub(crate) fn take_error_for_batch(&self, py: Python<'_>) -> Option<FlushedProtocolResponse> {
        let mut direct_stream: Option<Arc<SyncStreamState>> = None;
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
        let result = if let Some(stream) = direct_stream {
            self.finish_direct_stream_error(py, &stream)
                .ok()
                .filter(|&send_500| send_500)
                .map(|_| FlushedProtocolResponse::empty_500(self.request_id))
        } else {
            maybe_unary
        };
        self.notify_disconnect();
        self.unregister_disconnect_with_py(py);
        result
    }
}

#[pymethods]
impl RsgiSyncHttpProtocol {
    #[new]
    #[pyo3(signature = (body=None, request_id=0, *, direct_submit=false))]
    pub fn py_new(
        py: Python<'_>,
        body: Option<&Bound<'_, PyAny>>,
        request_id: u64,
        direct_submit: bool,
    ) -> PyResult<Self> {
        let owned = match body {
            Some(b) if !b.is_none() => crate::response::extract_buffer_bytes(py, b)?,
            _ => Bytes::new(),
        };
        Ok(Self {
            body_source: AsgiBodySource::Owned(owned),
            request_id,
            direct_submit,
            body_consumed: AtomicBool::new(false),
            disconnect_registered: AtomicBool::new(false),
            disconnected: Arc::new((Mutex::new(false), Condvar::new())),
            state: Mutex::new(SyncProtocolState {
                status: 200,
                immediate_submit: direct_submit,
                ..SyncProtocolState::default()
            }),
        })
    }

    pub fn read<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        if self.body_consumed.swap(true, Ordering::AcqRel) {
            return Err(RSGIProtocolError::new_err("request body already consumed"));
        }
        Ok(PyBytes::new(py, self.body_source.as_slice()))
    }

    pub fn reader(&self) -> PyResult<RsgiSyncHttpReader> {
        if self.body_consumed.swap(true, Ordering::AcqRel) {
            return Err(RSGIProtocolError::new_err("request body already consumed"));
        }
        Ok(RsgiSyncHttpReader {
            body_source: self.body_source.clone(),
            eof: AtomicBool::new(false),
            iter_yielded_eof: AtomicBool::new(false),
        })
    }

    pub fn watch(&self, py: Python<'_>) -> PyResult<()> {
        self.ensure_sync_disconnect_registered(py);
        let disc = Arc::clone(&self.disconnected);
        py.detach(move || {
            let mut guard = disc
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while !*guard {
                guard = disc
                    .1
                    .wait(guard)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        });
        Ok(())
    }

    pub fn notify_disconnect(&self) {
        {
            let mut guard = self
                .disconnected
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = true;
        }
        self.disconnected.1.notify_all();
    }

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

    pub fn write_file(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
        file: String,
    ) -> PyResult<()> {
        self.write_file_common(py, status, headers, file, None)
    }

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

    pub fn writer(
        &self,
        py: Python<'_>,
        status: u16,
        headers: &Bound<'_, PyAny>,
    ) -> PyResult<RsgiSyncHttpWriter> {
        if self.lock_state()?.started {
            return Err(RSGIProtocolError::new_err("RSGI response already started"));
        }
        let headers_raw = encode_rsgi_headers(py, headers)?;
        let stream = {
            let mut st = self.lock_state()?;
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
            let stream = Arc::new(SyncStreamState {
                request_id: self.request_id,
                direct_submit: self.direct_submit,
                status,
                inner: Mutex::new(SyncStreamInner {
                    headers_raw,
                    stream_started: false,
                    stream_closed: false,
                }),
                stream_chunks: (!self.direct_submit).then(|| Arc::new(Mutex::new(Vec::new()))),
                disconnected: Arc::clone(&self.disconnected),
            });
            st.stream = Some(Arc::clone(&stream));
            stream
        };
        self.ensure_sync_disconnect_registered(py);
        Ok(RsgiSyncHttpWriter { stream })
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<()> {
        if self.direct_submit {
            let res = if let Some(flushed) = self.take_completed_for_batch(py)? {
                flushed.submit_raw(py)
            } else {
                Ok(())
            };
            self.notify_disconnect();
            self.unregister_disconnect_with_py(py);
            return res;
        }
        {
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
        }
        self.notify_disconnect();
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

pub(crate) fn execute_single_rsgi_sync_item(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    snapshot: Arc<BatchSnapshot>,
    index: usize,
    meta: Arc<RsgiServerMeta>,
    request_id: u64,
) -> Option<FlushedProtocolResponse> {
    let error_snapshot = Arc::clone(&snapshot);
    let scope = crate::rsgi::scope::RsgiScope::from_batch_with_meta(&snapshot, index, meta);
    let proto = RsgiSyncHttpProtocol::from_batch(snapshot, index, true, false);
    let scope_py = match Py::new(py, scope) {
        Ok(s) => s,
        Err(err) => {
            log_snapshot_exception(py, "RSGI", &err, &error_snapshot, index);
            return Some(FlushedProtocolResponse::empty_500(request_id));
        }
    };
    let proto_py = match Py::new(py, proto) {
        Ok(p) => p,
        Err(err) => {
            log_snapshot_exception(py, "RSGI", &err, &error_snapshot, index);
            return Some(FlushedProtocolResponse::empty_500(request_id));
        }
    };
    let proto_bound = proto_py.bind(py);
    match app.call1((scope_py.bind(py), proto_bound)) {
        Ok(_) => match proto_bound.get().take_completed_for_batch(py) {
            Ok(resp) => resp,
            Err(err) => {
                log_snapshot_exception(py, "RSGI", &err, &error_snapshot, index);
                proto_bound.get().take_error_for_batch(py)
            }
        },
        Err(err) => {
            log_snapshot_exception(py, "RSGI", &err, &error_snapshot, index);
            proto_bound.get().take_error_for_batch(py)
        }
    }
}

/// Drive a batch of synchronous RSGI 2.0 HTTP requests via the adaptive native thread pool.
#[pyfunction]
#[pyo3(
    name = "drive_rsgi_sync_batch",
    signature = (
        app,
        batch,
        *,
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
pub fn drive_rsgi_sync_batch(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    batch: &Bound<'_, PyAny>,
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

    let target_callable = match app.getattr(pyo3::intern!(py, "__rsgi__")) {
        Ok(rsgi_fn) => rsgi_fn,
        Err(_) => app.clone(),
    };
    let items = targets_to_wsgi_items(targets);
    let shared_meta = Arc::new(RsgiServerMeta::new(
        "http",
        scheme,
        server,
        client,
        root_path.trim_end_matches('/'),
    ));
    global_wsgi_executor(py).dispatch_rsgi_sync_batch(py, &target_callable, items, shared_meta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::time::Duration;

    use pyo3::types::{PyDict, PyList};
    use vertebra_core::bridge::{BatchBridge, BridgeResponse, ResponseStreamFrame, StreamDelivery};

    use crate::request::SyntheticRequest;
    use crate::transport::lock_test_bridge;

    const FIRST_CHUNK: u16 = FLAG_STREAMING | FLAG_HEADERS_SENT;

    type Captured<T> = Arc<Mutex<Vec<T>>>;

    fn capture_responses(bridge: &BatchBridge) -> Captured<BridgeResponse> {
        let captured: Captured<BridgeResponse> = Arc::default();
        let sink = Arc::clone(&captured);
        bridge.set_response_sink(Arc::new(move |resp| sink.lock().unwrap().push(resp)));
        captured
    }

    fn capture_frames(bridge: &BatchBridge) -> Captured<ResponseStreamFrame> {
        let captured: Captured<ResponseStreamFrame> = Arc::default();
        let sink = Arc::clone(&captured);
        bridge.set_stream_sink(Arc::new(move |frame| {
            sink.lock().unwrap().push(frame);
            StreamDelivery::Accepted
        }));
        captured
    }

    fn direct(py: Python<'_>, request_id: u64) -> RsgiSyncHttpProtocol {
        RsgiSyncHttpProtocol::py_new(py, None, request_id, true).expect("direct protocol")
    }

    fn text_headers(py: Python<'_>) -> Bound<'_, PyAny> {
        PyList::new(py, [("content-type", "text/plain")])
            .expect("header list")
            .into_any()
    }

    fn frame_parts(frames: &Captured<ResponseStreamFrame>) -> Vec<(u16, Vec<u8>)> {
        frames
            .lock()
            .unwrap()
            .iter()
            .map(|frame| (frame.flags, frame.body.to_vec()))
            .collect()
    }

    fn define_app<'py>(py: Python<'py>, source: &str) -> Bound<'py, PyAny> {
        let namespace = PyDict::new(py);
        let code = CString::new(source).unwrap();
        py.run(code.as_c_str(), Some(&namespace), None)
            .expect("define rsgi app");
        namespace
            .get_item("app")
            .unwrap()
            .expect("app is defined by the test source")
    }

    #[test]
    fn request_body_is_consumed_once_across_read_reader_and_iteration() {
        Python::attach(|py| {
            let payload = PyBytes::new(py, b"payload");
            let build = || {
                RsgiSyncHttpProtocol::py_new(py, Some(payload.as_any()), 1, false)
                    .expect("protocol with body")
            };

            let read_first = build();
            assert_eq!(read_first.read(py).unwrap().as_bytes(), b"payload");
            let err = read_first.read(py).expect_err("second read");
            assert!(err.is_instance_of::<RSGIProtocolError>(py));
            let err = read_first.reader().err().expect("reader after read");
            assert!(err.is_instance_of::<RSGIProtocolError>(py));

            let reader = build().reader().expect("reader");
            let (chunk, eof) = reader.read(py).expect("only chunk");
            assert_eq!((chunk.as_bytes(), eof), (b"payload".as_slice(), true));
            let err = reader.read(py).expect_err("read past the end");
            assert!(err.is_instance_of::<RSGIReadError>(py));
            let err = reader.__next__(py).expect_err("iterate after read");
            assert!(err.is_instance_of::<RSGIReadError>(py));

            let iterated = Bound::new(py, build().reader().expect("reader")).unwrap();
            let chunks: Vec<Vec<u8>> = iterated
                .try_iter()
                .expect("reader is iterable")
                .map(|chunk| chunk.unwrap().extract().unwrap())
                .collect();
            assert_eq!(chunks, [b"payload".to_vec()]);

            let none_body = RsgiSyncHttpProtocol::py_new(py, Some(py.None().bind(py)), 2, false)
                .expect("None body");
            assert!(none_body.read(py).unwrap().as_bytes().is_empty());
        });
    }

    #[test]
    fn buffered_writes_keep_the_first_response() {
        Python::attach(|py| {
            let headers = text_headers(py);

            let empty = RsgiSyncHttpProtocol::new(Bytes::new(), 10);
            empty.write(py, 204, &headers).expect("write");
            empty.write(py, 500, &headers).expect("ignored write");
            empty.write_str(py, 500, &headers, "late").expect("ignored");
            let late = PyBytes::new(py, b"late");
            empty
                .write_bytes(py, 500, &headers, late.as_any())
                .expect("ignored write_bytes");
            empty
                .write_file(py, 500, &headers, "/does/not/exist".to_string())
                .expect("ignored write_file never opens the path");
            empty
                .write_file_range(py, 500, &headers, "/does/not/exist".to_string(), 9, 1)
                .expect("ignored write_file_range never checks the range");
            let err = empty.writer(py, 200, &headers).err().expect("late writer");
            assert!(err.is_instance_of::<RSGIProtocolError>(py));
            let resp = empty.take_response(py).unwrap();
            assert_eq!((resp.status, resp.request_id), (204, 10));
            assert!(resp.body.is_empty());
            assert_eq!(resp.headers.len(), 1);

            let text = RsgiSyncHttpProtocol::new(Bytes::new(), 11);
            text.write_str(py, 201, &headers, "text")
                .expect("write_str");
            let resp = text.take_response(py).unwrap();
            assert_eq!((resp.status, resp.body.as_ref()), (201, b"text".as_slice()));

            let exact = PyBytes::new(py, b"exact").into_any();
            let buffer = pyo3::types::PyByteArray::new(py, b"buffer").into_any();
            for (body, expected) in [(exact, b"exact".as_slice()), (buffer, b"buffer")] {
                let proto = RsgiSyncHttpProtocol::new(Bytes::new(), 12);
                proto
                    .write_bytes(py, 200, &headers, &body)
                    .expect("write_bytes");
                assert_eq!(proto.take_response(py).unwrap().body.as_ref(), expected);
            }

            let unanswered = RsgiSyncHttpProtocol::new(Bytes::new(), 13);
            assert_eq!(unanswered.take_response(py).unwrap().status, 500);

            let closed = RsgiSyncHttpProtocol::new(Bytes::new(), 14);
            closed.close(py).expect("close without a response");
            closed
                .write_str(py, 200, &headers, "late")
                .expect("ignored");
            let resp = closed.take_response(py).unwrap();
            assert_eq!((resp.status, resp.body.len()), (500, 0));
        });
    }

    #[test]
    fn file_writes_read_the_requested_range_and_report_errors() {
        let path = std::env::temp_dir().join(format!("vtb-rsgi-sync-{}", std::process::id()));
        std::fs::write(&path, b"0123456789").expect("write fixture");
        let file = path.to_str().expect("utf-8 temp path").to_string();
        Python::attach(|py| {
            let headers = text_headers(py);

            let whole = RsgiSyncHttpProtocol::new(Bytes::new(), 20);
            whole
                .write_file(py, 200, &headers, file.clone())
                .expect("write_file");
            assert_eq!(whole.file_path().as_deref(), Some(file.as_str()));
            assert_eq!(whole.file_range(), None);
            let resp = whole.take_response(py).unwrap();
            assert_eq!(resp.body.as_ref(), b"0123456789");

            let partial = RsgiSyncHttpProtocol::new(Bytes::new(), 21);
            let err = partial
                .write_file_range(py, 206, &headers, file.clone(), 5, 5)
                .expect_err("empty range");
            assert!(err.is_instance_of::<PyValueError>(py));
            let err = partial
                .write_file(py, 200, &headers, format!("{file}.missing"))
                .expect_err("missing file");
            assert!(err.is_instance_of::<PyIOError>(py));
            partial
                .write_file_range(py, 206, &headers, file.clone(), 2, 5)
                .expect("a rejected write leaves the response open");
            assert_eq!(partial.file_range(), Some((2, 5)));
            let resp = partial.take_response(py).unwrap();
            assert_eq!((resp.status, resp.body.as_ref()), (206, b"234".as_slice()));
        });
        std::fs::remove_file(&path).expect("remove fixture");
    }

    #[test]
    fn buffered_stream_collects_chunks_until_aborted_or_closed() {
        Python::attach(|py| {
            let headers = text_headers(py);

            let proto = RsgiSyncHttpProtocol::new(Bytes::new(), 30);
            let writer = proto.writer(py, 202, &headers).expect("writer");
            writer.write_str(py, "one-").expect("text chunk");
            writer
                .write_bytes(py, PyBytes::new(py, b"two").as_any())
                .expect("bytes chunk");
            assert!(writer.abort(py).expect("first abort"));
            assert!(!writer.abort(py).expect("second abort"));
            let err = writer.write_str(py, "late").expect_err("write after abort");
            assert!(err.is_instance_of::<RSGIProtocolClosed>(py));
            let resp = proto.take_response(py).unwrap();
            assert_eq!(
                (resp.status, resp.body.as_ref()),
                (202, b"one-two".as_slice())
            );
            assert_eq!(resp.headers.len(), 1);

            let proto = RsgiSyncHttpProtocol::new(Bytes::new(), 31);
            let writer = proto.writer(py, 200, &headers).expect("writer");
            proto.close(py).expect("close");
            let err = writer.write_str(py, "late").expect_err("write after close");
            assert!(err.is_instance_of::<RSGIProtocolClosed>(py));

            let proto = RsgiSyncHttpProtocol::new(Bytes::new(), 32);
            let writer = proto.writer(py, 203, &headers).expect("writer");
            writer.write_str(py, "batched").expect("chunk");
            let flushed = proto
                .take_completed_for_batch(py)
                .unwrap()
                .expect("buffered stream flushes as one response");
            assert_eq!(flushed.status, 203);
            assert!(matches!(flushed.body, PreparedRawBody::Owned(ref b) if b == b"batched"));
            assert!(!flushed.headers_raw.is_empty());
            assert!(proto.take_completed_for_batch(py).unwrap().is_none());
            assert!(proto.take_error_for_batch(py).is_none());
        });
    }

    #[test]
    fn direct_unary_writes_submit_once() {
        let guard = lock_test_bridge();
        let responses = capture_responses(guard.bridge);
        let path = std::env::temp_dir().join(format!("vtb-rsgi-direct-{}", std::process::id()));
        std::fs::write(&path, b"file-body").expect("write fixture");
        Python::attach(|py| {
            let headers = text_headers(py);
            let bytes_body = PyBytes::new(py, b"bytes-body");

            let write = direct(py, 40);
            write.write(py, 204, &headers).expect("write");
            write.close(py).expect("close after write");
            let write_str = direct(py, 41);
            write_str
                .write_str(py, 200, &headers, "str-body")
                .expect("write_str");
            write_str.close(py).expect("close after write_str");
            direct(py, 42)
                .write_bytes(py, 200, &headers, bytes_body.as_any())
                .expect("write_bytes");
            direct(py, 43)
                .write_file(py, 200, &headers, path.to_str().unwrap().to_string())
                .expect("write_file");
            direct(py, 44).close(py).expect("close without a response");
        });
        std::fs::remove_file(&path).expect("remove fixture");

        let seen: Vec<(u64, u16, Vec<u8>)> = responses
            .lock()
            .unwrap()
            .iter()
            .map(|resp| (resp.request_id, resp.status, resp.body.to_vec()))
            .collect();
        assert_eq!(seen.len(), 5, "each request is answered once: {seen:?}");
        assert_eq!(seen[0], (40, 204, Vec::new()));
        assert_eq!(seen[1], (41, 200, b"str-body".to_vec()));
        assert_eq!(seen[2], (42, 200, b"bytes-body".to_vec()));
        assert_eq!(seen[3], (43, 200, b"file-body".to_vec()));
        assert_eq!((seen[4].0, seen[4].1), (44, 500));
    }

    #[test]
    fn direct_stream_sends_headers_once_and_one_terminal_frame() {
        let guard = lock_test_bridge();
        let frames = capture_frames(guard.bridge);
        Python::attach(|py| {
            let headers = text_headers(py);

            let proto = direct(py, 50);
            let writer = proto.writer(py, 200, &headers).expect("writer");
            writer.write_str(py, "a").expect("first chunk");
            writer.write_str(py, "").expect("empty chunk is skipped");
            writer.write_str(py, "b").expect("second chunk");
            proto.close(py).expect("close");
            proto.close(py).expect("second close");
            assert_eq!(
                frame_parts(&frames),
                [
                    (FIRST_CHUNK, b"a".to_vec()),
                    (FLAG_STREAMING, b"b".to_vec()),
                    (FLAG_STREAMING | FLAG_FINAL, Vec::new()),
                ]
            );
            {
                let seen = frames.lock().unwrap();
                assert!(!seen[0].headers_raw.is_empty());
                assert!(seen[1..].iter().all(|frame| frame.headers_raw.is_empty()));
            }

            frames.lock().unwrap().clear();
            let unwritten = direct(py, 51);
            unwritten.writer(py, 200, &headers).expect("writer");
            unwritten.close(py).expect("close");
            assert_eq!(
                frame_parts(&frames),
                [(FIRST_CHUNK | FLAG_FINAL, Vec::new())]
            );

            frames.lock().unwrap().clear();
            let aborted = direct(py, 52);
            let writer = aborted.writer(py, 200, &headers).expect("writer");
            writer.write_str(py, "partial").expect("chunk");
            assert!(writer.abort(py).expect("abort"));
            assert!(!writer.abort(py).expect("second abort"));
            aborted.close(py).expect("close after abort");
            assert_eq!(
                frame_parts(&frames),
                [
                    (FIRST_CHUNK, b"partial".to_vec()),
                    (FLAG_STREAMING | FLAG_ERROR, Vec::new()),
                ]
            );
        });
    }

    #[test]
    fn closed_peer_raises_and_wakes_watch() {
        let guard = lock_test_bridge();
        guard
            .bridge
            .set_stream_sink(Arc::new(|_| StreamDelivery::Closed));
        Python::attach(|py| {
            let headers = text_headers(py);

            let proto = direct(py, 60);
            let writer = proto.writer(py, 200, &headers).expect("writer");
            for _ in 0..2 {
                let err = writer.write_str(py, "x").expect_err("peer is gone");
                assert!(err.is_instance_of::<RSGIProtocolClosed>(py));
            }
            proto.watch(py).expect("watch returns after a disconnect");
            assert!(!writer.abort(py).expect("already closed"));
            assert!(proto.take_error_for_batch(py).is_none());

            let closing = direct(py, 61);
            closing.writer(py, 200, &headers).expect("writer");
            closing.close(py).expect("a closed peer is not an error");
            closing.watch(py).expect("watch returns after close");

            let aborting = direct(py, 62);
            let writer = aborting.writer(py, 200, &headers).expect("writer");
            assert!(writer.abort(py).expect("a closed peer is not an error"));
        });
    }

    #[test]
    fn watch_blocks_until_disconnect_is_notified() {
        let proto = Arc::new(RsgiSyncHttpProtocol::new(Bytes::new(), 70));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let watched = Arc::clone(&proto);
        let watcher = std::thread::spawn(move || {
            Python::attach(|py| watched.watch(py).expect("watch"));
            done_tx.send(()).expect("report wakeup");
        });
        assert!(
            done_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "watch must block while the peer is connected"
        );
        proto.notify_disconnect();
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("watch wakes after notify_disconnect");
        watcher.join().expect("watcher thread");
    }

    #[test]
    fn batch_errors_replace_unsent_responses_and_terminate_started_streams() {
        let guard = lock_test_bridge();
        let frames = capture_frames(guard.bridge);
        Python::attach(|py| {
            let headers = text_headers(py);
            let from_batch = |request_id| {
                let snapshot =
                    SyntheticRequest::build("GET", "/", None, b"", b"", request_id, 0, "1.1");
                RsgiSyncHttpProtocol::from_batch(snapshot, 0, true, false)
            };

            let unanswered = from_batch(80);
            let flushed = unanswered.take_completed_for_batch(py).unwrap().unwrap();
            assert_eq!((flushed.request_id, flushed.status), (80, 500));
            assert!(unanswered.take_error_for_batch(py).is_none());

            let buffered = from_batch(81);
            buffered.write_str(py, 200, &headers, "ok").expect("write");
            let flushed = buffered.take_error_for_batch(py).expect("replaced by 500");
            assert_eq!((flushed.request_id, flushed.status), (81, 500));

            let unstarted = from_batch(82);
            unstarted.writer(py, 200, &headers).expect("writer");
            let flushed = unstarted
                .take_error_for_batch(py)
                .expect("500 before headers");
            assert_eq!((flushed.request_id, flushed.status), (82, 500));
            assert!(frames.lock().unwrap().is_empty());

            let started = from_batch(83);
            let writer = started.writer(py, 200, &headers).expect("writer");
            writer.write_str(py, "partial").expect("chunk");
            assert!(started.take_error_for_batch(py).is_none());
            assert_eq!(
                frame_parts(&frames),
                [
                    (FIRST_CHUNK, b"partial".to_vec()),
                    (FLAG_STREAMING | FLAG_ERROR, Vec::new()),
                ]
            );
        });
    }

    #[test]
    fn drive_batch_answers_every_request_through_the_rsgi_entry_point() {
        let guard = lock_test_bridge();
        let responses = capture_responses(guard.bridge);
        let frames = capture_frames(guard.bridge);
        Python::attach(|py| {
            let app = define_app(
                py,
                r#"
class App:
    def __rsgi__(self, scope, proto):
        if scope.path == "/boom":
            raise RuntimeError("boom")
        if scope.path == "/stream":
            writer = proto.writer(200, [])
            writer.write_str("chunk")
            return
        if scope.path != "/silent":
            proto.write_bytes(200, [("x-path", scope.path)], proto.read())

app = App()
"#,
            );
            let requests = ["/echo", "/boom", "/silent", "/stream"]
                .into_iter()
                .zip(90_u64..)
                .map(|(path, request_id)| {
                    let body = PyBytes::new(py, path.as_bytes());
                    crate::request::Request::from_parts(
                        py,
                        "POST",
                        path,
                        Some(body.as_any()),
                        Some(request_id),
                        0,
                        None,
                        false,
                        None,
                        None,
                        None,
                        "1.1",
                    )
                    .expect("request")
                });
            let batch = PyList::new(py, requests.collect::<Vec<_>>()).unwrap();
            let drive = |indices| {
                drive_rsgi_sync_batch(
                    py,
                    &app,
                    batch.as_any(),
                    "/root/",
                    "http",
                    "127.0.0.1:8000",
                    "127.0.0.1:0",
                    indices,
                )
            };

            assert_eq!(drive(Some(Vec::new())).expect("no targets"), 0);
            assert!(drive(Some(vec![9])).is_err(), "index out of range");
            assert_eq!(drive(None).expect("whole batch"), 4);
            crate::wsgi::pool::shutdown_wsgi_executor(py).expect("drain worker threads");
        });

        let mut seen: Vec<(u64, u16, Vec<u8>)> = responses
            .lock()
            .unwrap()
            .iter()
            .map(|resp| (resp.request_id, resp.status, resp.body.to_vec()))
            .collect();
        seen.sort();
        assert_eq!(
            seen.len(),
            3,
            "the stream sends no unary response: {seen:?}"
        );
        assert_eq!(seen[0], (90, 200, b"/echo".to_vec()));
        assert_eq!((seen[1].0, seen[1].1), (91, 500));
        assert_eq!((seen[2].0, seen[2].1), (92, 500));
        assert_eq!(
            frame_parts(&frames),
            [
                (FIRST_CHUNK, b"chunk".to_vec()),
                (FLAG_STREAMING | FLAG_FINAL, Vec::new()),
            ]
        );
    }
}
