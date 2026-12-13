//! Native Rust WSGI callable and batch runners (`run_wsgi_callable`, `drive_wsgi_batch`).

pub(crate) mod mount;

use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyTypeError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyString, PyTraceback, PyTuple};

use vertebra_core::bridge::BatchBridge;
use vertebra_core::ipc::{FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::transport::{BatchSnapshot, decode_headers_raw, push_compact_pair};

use crate::asgi::{
    AppExceptionContext, BatchTargets, ERROR_500_BODY, ERROR_500_HEADERS_RAW,
    FlushedProtocolResponse, PreparedRawBody, collect_batch_targets, log_app_exception,
};
use crate::response::{Response, extract_buffer_bytes};
use crate::transport::{ResponseSubmitter, shm_transport_initialized, with_buffer_slice};
use crate::wsgi::environ::{WsgiEnviron, WsgiServerConfig};
use crate::wsgi::input::WsgiFileWrapper;
use crate::wsgi::pool::{WsgiBatchItems, global_wsgi_executor};

#[derive(Default)]
struct StartResponseState {
    called: bool,
    headers_sent: bool,
    has_content_length: bool,
    content_length: Option<usize>,
    status: u16,
    headers_raw: Vec<u8>,
    write_buf: Vec<u8>,
}

#[inline]
fn extract_wsgi_header_component_bytes<R>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        return f(b.as_bytes());
    }
    if let Ok(s) = obj.cast::<PyString>() {
        if let Ok(text) = s.to_str()
            && text.is_ascii()
        {
            return f(text.as_bytes());
        }
        // SAFETY: `py` witnesses the attached GIL and `s.as_ptr()` is a valid `PyUnicodeObject*`.
        // `PyUnicode_AsLatin1String` returns a fresh owned `PyBytes*` or NULL with
        // `UnicodeEncodeError` set when any code point exceeds `U+00FF`.
        let encoded = unsafe {
            let ptr = ffi::PyUnicode_AsLatin1String(s.as_ptr());
            Bound::from_owned_ptr_or_err(py, ptr)?
        };
        let py_bytes = encoded.cast::<PyBytes>()?;
        return f(py_bytes.as_bytes());
    }
    with_buffer_slice(py, obj, f)
}

#[inline]
fn encode_wsgi_header_pair(
    py: Python<'_>,
    pair: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
    content_length: &mut Option<usize>,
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
    extract_wsgi_header_component_bytes(py, &k, |kb| {
        let is_cl = kb.eq_ignore_ascii_case(b"content-length");
        extract_wsgi_header_component_bytes(py, &v, |vb| {
            if is_cl {
                *has_content_length = true;
                *content_length = std::str::from_utf8(vb)
                    .ok()
                    .and_then(|s| s.trim().parse::<usize>().ok());
            }
            push_compact_pair(out, kb, vb);
            Ok(())
        })
    })
}

fn encode_wsgi_headers_into(
    py: Python<'_>,
    headers_obj: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
    content_length: &mut Option<usize>,
) -> PyResult<()> {
    if headers_obj.is_none() {
        return Ok(());
    }
    if let Ok(list) = headers_obj.cast::<PyList>() {
        if out.capacity() == 0 && !list.is_empty() {
            out.reserve(list.len() * 32);
        }
        for item in list.iter() {
            encode_wsgi_header_pair(py, &item, out, has_content_length, content_length)?;
        }
        return Ok(());
    }
    if let Ok(tup) = headers_obj.cast::<PyTuple>() {
        if out.capacity() == 0 && !tup.is_empty() {
            out.reserve(tup.len() * 32);
        }
        for item in tup.iter() {
            encode_wsgi_header_pair(py, &item, out, has_content_length, content_length)?;
        }
        return Ok(());
    }
    for item in headers_obj.try_iter()? {
        let item = item?;
        encode_wsgi_header_pair(py, &item, out, has_content_length, content_length)?;
    }
    Ok(())
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "_WsgiStartResponse", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "_WsgiStartResponse", immutable_type))]
#[derive(Default)]
pub struct WsgiStartResponse {
    state: Mutex<StartResponseState>,
}

impl WsgiStartResponse {
    fn start(
        &self,
        py: Python<'_>,
        arg1: &Bound<'_, PyAny>,
        headers_obj: &Bound<'_, PyAny>,
        exc_info: Option<Bound<'_, PyAny>>,
        max_status: u16,
    ) -> PyResult<()> {
        let has_exc = exc_info.as_ref().is_some_and(|e| !e.is_none());
        if has_exc {
            let headers_already_sent = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?
                .headers_sent;
            if headers_already_sent {
                let exc = exc_info.unwrap();
                let err_val = exc.get_item(1)?;
                if !err_val.is_none() {
                    let err = PyErr::from_value(err_val);
                    if let Ok(tb) = exc.get_item(2)
                        && !tb.is_none()
                        && let Ok(tb_bound) = tb.cast::<PyTraceback>()
                    {
                        err.set_traceback(py, Some(tb_bound.clone()));
                    }
                    return Err(err);
                }
            }
        } else {
            let already_called = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?
                .called;
            if already_called {
                return Err(PyRuntimeError::new_err(
                    "start_response called a second time without exc_info",
                ));
            }
        }

        let status: &str = arg1.extract()?;
        let code_str = status.split(' ').next().unwrap_or("");
        let status_code = code_str.parse::<u16>().map_err(|e| {
            PyRuntimeError::new_err(format!("invalid WSGI status line {status:?}: {e}"))
        })?;
        if !(100..=max_status).contains(&status_code) {
            return Err(PyRuntimeError::new_err(format!(
                "WSGI status code out of range: {status_code}"
            )));
        }

        let mut headers_raw = Vec::new();
        let mut has_content_length = false;
        let mut content_length = None;
        encode_wsgi_headers_into(
            py,
            headers_obj,
            &mut headers_raw,
            &mut has_content_length,
            &mut content_length,
        )?;

        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
        st.called = true;
        st.status = status_code;
        st.headers_raw = headers_raw;
        st.has_content_length = has_content_length;
        st.content_length = content_length;

        Ok(())
    }
}

#[pymethods]
impl WsgiStartResponse {
    #[pyo3(signature = (arg1, response_headers=None, exc_info=None))]
    pub fn __call__(
        slf: Bound<'_, Self>,
        py: Python<'_>,
        arg1: &Bound<'_, PyAny>,
        response_headers: Option<&Bound<'_, PyAny>>,
        exc_info: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let Some(headers_obj) = response_headers else {
            slf.borrow().write(py, arg1)?;
            return Ok(py.None());
        };

        slf.borrow().start(py, arg1, headers_obj, exc_info, 999)?;
        Ok(slf.into_any().unbind())
    }

    pub fn write(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        if let Ok(b) = data.cast::<PyBytes>() {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
            if !st.called {
                return Err(PyRuntimeError::new_err(
                    "WSGI write() called before start_response",
                ));
            }
            let slice = b.as_bytes();
            if !slice.is_empty() {
                st.headers_sent = true;
                st.write_buf.extend_from_slice(slice);
            }
            return Ok(());
        }
        let extracted = extract_buffer_bytes(py, data)?;
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
        if !st.called {
            return Err(PyRuntimeError::new_err(
                "WSGI write() called before start_response",
            ));
        }
        if !extracted.is_empty() {
            st.headers_sent = true;
            st.write_buf.extend_from_slice(&extracted);
        }
        Ok(())
    }

    #[pyo3(signature = (status, headers=None, body=None))]
    pub fn send_raw_response<'py>(
        &self,
        py: Python<'py>,
        status: u16,
        headers: Option<&Bound<'py, PyAny>>,
        body: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyList>> {
        if !(100..=999).contains(&status) {
            return Err(PyRuntimeError::new_err(format!(
                "WSGI status code out of range: {status}"
            )));
        }
        let mut headers_raw = Vec::new();
        let mut has_content_length = false;
        let mut content_length = None;
        if let Some(hdrs) = headers {
            encode_wsgi_headers_into(
                py,
                hdrs,
                &mut headers_raw,
                &mut has_content_length,
                &mut content_length,
            )?;
        }
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
        if st.called {
            return Err(PyRuntimeError::new_err(
                "start_response called a second time without exc_info",
            ));
        }
        st.called = true;
        st.status = status;
        st.headers_raw = headers_raw;
        st.has_content_length = has_content_length;
        st.content_length = content_length;
        drop(st);

        let body_bytes: Bound<'py, PyBytes> = match body {
            Some(b) if !b.is_none() => {
                if let Ok(py_b) = b.cast::<PyBytes>() {
                    py_b.clone()
                } else {
                    let extracted = extract_buffer_bytes(py, b)?;
                    PyBytes::new(py, &extracted)
                }
            }
            _ => PyBytes::new(py, b""),
        };
        PyList::new(py, [body_bytes])
    }
}

#[inline]
fn append_chunk_bytes(
    py: Python<'_>,
    chunk: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
) -> PyResult<bool> {
    if let Ok(b) = chunk.cast::<PyBytes>() {
        let slice = b.as_bytes();
        if !slice.is_empty() {
            out.extend_from_slice(slice);
            return Ok(true);
        }
        return Ok(false);
    }
    let extracted = extract_buffer_bytes(py, chunk)?;
    if !extracted.is_empty() {
        out.extend_from_slice(&extracted);
        return Ok(true);
    }
    Ok(false)
}

#[inline]
fn can_stream_wsgi() -> bool {
    shm_transport_initialized() || BatchBridge::get().is_some_and(BatchBridge::has_stream_sink)
}

#[inline]
fn close_wsgi_iterable(py: Python<'_>, result_iter: &Bound<'_, PyAny>) {
    if let Ok(true) = result_iter.hasattr(pyo3::intern!(py, "close")) {
        let _ = result_iter.call_method0(pyo3::intern!(py, "close"));
    }
}

enum CapturedChunk {
    PyBytes(Py<PyBytes>),
    Owned(Vec<u8>),
}

impl CapturedChunk {
    #[inline]
    fn from_py(py: Python<'_>, chunk: &Bound<'_, PyAny>) -> PyResult<Option<Self>> {
        if let Ok(py_b) = chunk.cast_exact::<PyBytes>() {
            if py_b.as_bytes().is_empty() {
                return Ok(None);
            }
            return Ok(Some(Self::PyBytes(py_b.clone().unbind())));
        }
        let extracted = extract_buffer_bytes(py, chunk)?;
        if extracted.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self::Owned(extracted.to_vec())))
    }

    #[inline]
    fn as_slice<'a>(&'a self, py: Python<'a>) -> &'a [u8] {
        match self {
            Self::PyBytes(b) => b.bind(py).as_bytes(),
            Self::Owned(v) => v.as_slice(),
        }
    }

    #[inline]
    fn into_prepared(self) -> PreparedRawBody {
        match self {
            Self::PyBytes(b) => PreparedRawBody::PyBytes(b),
            Self::Owned(v) => PreparedRawBody::Owned(v),
        }
    }
}

enum WsgiRunOutcome {
    Unary(FlushedProtocolResponse),
    Streamed,
    StreamFailed(PyErr),
}

fn lock_started_response<'a>(
    start_ref: &'a PyRef<'_, WsgiStartResponse>,
) -> PyResult<MutexGuard<'a, StartResponseState>> {
    let mut st = start_ref
        .state
        .lock()
        .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
    if !st.called {
        return Err(PyRuntimeError::new_err(
            "WSGI application yielded body bytes before calling start_response",
        ));
    }
    st.headers_sent = true;
    Ok(st)
}

fn mark_headers_sent_on_non_empty(
    py: Python<'_>,
    start_resp: &Py<WsgiStartResponse>,
) -> PyResult<()> {
    let start_ref = start_resp.borrow(py);
    let _st = lock_started_response(&start_ref)?;
    Ok(())
}

fn take_stream_start_frame(
    py: Python<'_>,
    start_resp: &Py<WsgiStartResponse>,
    first_slice: &[u8],
) -> PyResult<(u16, Vec<u8>, Vec<u8>)> {
    let start_ref = start_resp.borrow(py);
    let mut st = lock_started_response(&start_ref)?;
    let status = st.status;
    let headers_raw = std::mem::take(&mut st.headers_raw);
    let body = if st.write_buf.is_empty() {
        first_slice.to_vec()
    } else {
        let mut combined = std::mem::take(&mut st.write_buf);
        combined.extend_from_slice(first_slice);
        combined
    };
    Ok((status, headers_raw, body))
}

fn flush_wsgi_stream_chunk(
    py: Python<'_>,
    request_id: u64,
    status: u16,
    flags: u16,
    headers_raw: &[u8],
    body: &[u8],
) -> PyResult<bool> {
    match ResponseSubmitter::submit_stream_frame_inner(
        py,
        request_id,
        status,
        flags,
        headers_raw,
        body,
    ) {
        Ok(()) => Ok(true),
        Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => Ok(false),
        Err(err) => Err(err),
    }
}

fn collect_exact_single_bytes(
    py: Python<'_>,
    start_resp: &Py<WsgiStartResponse>,
    request_id: u64,
    py_b: &Bound<'_, PyBytes>,
) -> PyResult<FlushedProtocolResponse> {
    let start_ref = start_resp.borrow(py);
    let mut st = start_ref
        .state
        .lock()
        .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
    if !st.called {
        return Err(PyRuntimeError::new_err(
            "WSGI application returned without calling start_response",
        ));
    }
    let slice = py_b.as_bytes();
    if !slice.is_empty() {
        st.headers_sent = true;
    }
    if st.write_buf.is_empty() {
        return Ok(FlushedProtocolResponse {
            request_id,
            status: st.status,
            headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
            body: if slice.is_empty() {
                PreparedRawBody::Empty
            } else {
                PreparedRawBody::PyBytes(py_b.clone().unbind())
            },
        });
    }
    let mut body_buf = std::mem::take(&mut st.write_buf);
    if !slice.is_empty() {
        body_buf.extend_from_slice(slice);
    }
    Ok(FlushedProtocolResponse {
        request_id,
        status: st.status,
        headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
        body: PreparedRawBody::Owned(body_buf),
    })
}

fn finalize_exact_sequence(
    py: Python<'_>,
    start_resp: &Py<WsgiStartResponse>,
    request_id: u64,
    mut body_buf: Vec<u8>,
    saw_non_empty: bool,
) -> PyResult<FlushedProtocolResponse> {
    let start_ref = start_resp.borrow(py);
    let mut st = start_ref
        .state
        .lock()
        .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
    if saw_non_empty {
        st.headers_sent = true;
    }
    if !st.write_buf.is_empty() {
        let mut combined = std::mem::take(&mut st.write_buf);
        combined.extend_from_slice(&body_buf);
        body_buf = combined;
    }
    Ok(FlushedProtocolResponse {
        request_id,
        status: st.status,
        headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
        body: if body_buf.is_empty() {
            PreparedRawBody::Empty
        } else {
            PreparedRawBody::Owned(body_buf)
        },
    })
}

fn execute_wsgi_into_raw(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    environ: Py<WsgiEnviron>,
    start_resp: &Py<WsgiStartResponse>,
    request_id: u64,
    allow_stream: bool,
) -> PyResult<WsgiRunOutcome> {
    let result_iter = app.call1((environ, start_resp.clone_ref(py)))?;

    if let Ok(list) = result_iter.cast_exact::<PyList>() {
        if list.len() == 1 {
            let first = list.get_item(0)?;
            if let Ok(py_b) = first.cast_exact::<PyBytes>() {
                return Ok(WsgiRunOutcome::Unary(collect_exact_single_bytes(
                    py, start_resp, request_id, py_b,
                )?));
            }
        }
        let mut body_buf = {
            let start_ref = start_resp.borrow(py);
            let mut st = start_ref
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
            if !st.called {
                return Err(PyRuntimeError::new_err(
                    "WSGI application returned without calling start_response",
                ));
            }
            std::mem::take(&mut st.write_buf)
        };
        let mut saw_non_empty = false;
        for item in list.iter() {
            if append_chunk_bytes(py, &item, &mut body_buf)? {
                saw_non_empty = true;
            }
        }
        return Ok(WsgiRunOutcome::Unary(finalize_exact_sequence(
            py,
            start_resp,
            request_id,
            body_buf,
            saw_non_empty,
        )?));
    }

    if let Ok(tup) = result_iter.cast_exact::<PyTuple>() {
        if tup.len() == 1 {
            let first = tup.get_item(0)?;
            if let Ok(py_b) = first.cast_exact::<PyBytes>() {
                return Ok(WsgiRunOutcome::Unary(collect_exact_single_bytes(
                    py, start_resp, request_id, py_b,
                )?));
            }
        }
        let mut body_buf = {
            let start_ref = start_resp.borrow(py);
            let mut st = start_ref
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
            if !st.called {
                return Err(PyRuntimeError::new_err(
                    "WSGI application returned without calling start_response",
                ));
            }
            std::mem::take(&mut st.write_buf)
        };
        let mut saw_non_empty = false;
        for item in tup.iter() {
            if append_chunk_bytes(py, &item, &mut body_buf)? {
                saw_non_empty = true;
            }
        }
        return Ok(WsgiRunOutcome::Unary(finalize_exact_sequence(
            py,
            start_resp,
            request_id,
            body_buf,
            saw_non_empty,
        )?));
    }

    if let Ok(wrapper) = result_iter.cast::<WsgiFileWrapper>() {
        let wrapper_ref = wrapper.borrow();
        let is_file_path = wrapper_ref.path().is_some();
        let content_length = {
            let start_ref = start_resp.borrow(py);
            let st = start_ref
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
            if !st.called {
                drop(st);
                drop(start_ref);
                let _ = wrapper_ref.close(py);
                return Err(PyRuntimeError::new_err(
                    "WSGI application returned without calling start_response",
                ));
            }
            st.content_length
        };
        let read_res = wrapper_ref.read_remaining_bytes(py, content_length);
        let _ = wrapper_ref.close(py);
        let mut body_buf = read_res?;
        let start_ref = start_resp.borrow(py);
        let mut st = start_ref
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
        if !body_buf.is_empty() {
            st.headers_sent = true;
        }
        if !st.write_buf.is_empty() {
            let mut combined = std::mem::take(&mut st.write_buf);
            combined.extend_from_slice(&body_buf);
            body_buf = combined;
        }
        if is_file_path && !st.has_content_length {
            let len_str = body_buf.len().to_string();
            push_compact_pair(&mut st.headers_raw, b"content-length", len_str.as_bytes());
            st.has_content_length = true;
        }
        return Ok(WsgiRunOutcome::Unary(FlushedProtocolResponse {
            request_id,
            status: st.status,
            headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
            body: if body_buf.is_empty() {
                PreparedRawBody::Empty
            } else {
                PreparedRawBody::Owned(body_buf)
            },
        }));
    }

    let stream_enabled = allow_stream && can_stream_wsgi();
    let mut stream_started = false;
    let mut stream_status = 200u16;
    let mut peer_closed = false;
    let mut single_chunk: Option<CapturedChunk> = None;
    let mut body_buf: Vec<u8> = Vec::new();

    let iter_res: PyResult<()> = (|| {
        let mut py_iter = result_iter.try_iter()?;
        // SAFETY: `py` witnesses the attached GIL and `py_iter.as_ptr()` is a live `PyObject*`.
        let is_generator = unsafe { ffi::PyGen_Check(py_iter.as_ptr()) != 0 };

        if stream_enabled && is_generator {
            for item in py_iter {
                let chunk_obj = item?;
                let Some(captured) = CapturedChunk::from_py(py, &chunk_obj)? else {
                    continue;
                };
                if !stream_started {
                    let (status, headers_raw, first_body) =
                        take_stream_start_frame(py, start_resp, captured.as_slice(py))?;
                    stream_status = status;
                    stream_started = true;
                    if !flush_wsgi_stream_chunk(
                        py,
                        request_id,
                        status,
                        FLAG_STREAMING | FLAG_HEADERS_SENT,
                        &headers_raw,
                        &first_body,
                    )? {
                        peer_closed = true;
                        break;
                    }
                } else {
                    let extra_write = {
                        let start_ref = start_resp.borrow(py);
                        let mut st = start_ref
                            .state
                            .lock()
                            .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
                        if st.write_buf.is_empty() {
                            None
                        } else {
                            let mut combined = std::mem::take(&mut st.write_buf);
                            combined.extend_from_slice(captured.as_slice(py));
                            Some(combined)
                        }
                    };
                    let slice = extra_write
                        .as_deref()
                        .unwrap_or_else(|| captured.as_slice(py));
                    if !flush_wsgi_stream_chunk(
                        py,
                        request_id,
                        stream_status,
                        FLAG_STREAMING,
                        b"",
                        slice,
                    )? {
                        peer_closed = true;
                        break;
                    }
                }
            }
            return Ok(());
        }

        let first = loop {
            match py_iter.next() {
                Some(item) => {
                    let chunk_obj = item?;
                    if let Some(captured) = CapturedChunk::from_py(py, &chunk_obj)? {
                        mark_headers_sent_on_non_empty(py, start_resp)?;
                        break captured;
                    }
                }
                None => return Ok(()),
            }
        };

        let second = loop {
            match py_iter.next() {
                Some(item) => {
                    let chunk_obj = item?;
                    if let Some(captured) = CapturedChunk::from_py(py, &chunk_obj)? {
                        break Some(captured);
                    }
                }
                None => break None,
            }
        };

        let Some(second_chunk) = second else {
            single_chunk = Some(first);
            return Ok(());
        };

        if stream_enabled {
            let (status, headers_raw, first_body) =
                take_stream_start_frame(py, start_resp, first.as_slice(py))?;
            stream_status = status;
            stream_started = true;
            if !flush_wsgi_stream_chunk(
                py,
                request_id,
                status,
                FLAG_STREAMING | FLAG_HEADERS_SENT,
                &headers_raw,
                &first_body,
            )? {
                peer_closed = true;
                return Ok(());
            }
            if !flush_wsgi_stream_chunk(
                py,
                request_id,
                stream_status,
                FLAG_STREAMING,
                b"",
                second_chunk.as_slice(py),
            )? {
                peer_closed = true;
                return Ok(());
            }
            for item in py_iter {
                let chunk_obj = item?;
                let Some(captured) = CapturedChunk::from_py(py, &chunk_obj)? else {
                    continue;
                };
                if !flush_wsgi_stream_chunk(
                    py,
                    request_id,
                    stream_status,
                    FLAG_STREAMING,
                    b"",
                    captured.as_slice(py),
                )? {
                    peer_closed = true;
                    break;
                }
            }
            return Ok(());
        }

        {
            let start_ref = start_resp.borrow(py);
            let mut st = start_ref
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
            if !st.write_buf.is_empty() {
                body_buf.extend_from_slice(&st.write_buf);
                st.write_buf.clear();
            }
        }
        body_buf.extend_from_slice(first.as_slice(py));
        body_buf.extend_from_slice(second_chunk.as_slice(py));
        for item in py_iter {
            let chunk_obj = item?;
            append_chunk_bytes(py, &chunk_obj, &mut body_buf)?;
        }
        Ok(())
    })();

    close_wsgi_iterable(py, &result_iter);

    if let Err(err) = iter_res {
        if stream_started && !peer_closed {
            let _ = ResponseSubmitter::submit_stream_frame_inner(
                py,
                request_id,
                stream_status,
                FLAG_STREAMING | FLAG_ERROR,
                b"",
                b"",
            );
            return Ok(WsgiRunOutcome::StreamFailed(err));
        }
        return Err(err);
    }

    if stream_started {
        if !peer_closed {
            let _ = flush_wsgi_stream_chunk(
                py,
                request_id,
                stream_status,
                FLAG_STREAMING | FLAG_FINAL,
                b"",
                b"",
            )?;
        }
        return Ok(WsgiRunOutcome::Streamed);
    }

    let start_ref = start_resp.borrow(py);
    let mut st = start_ref
        .state
        .lock()
        .map_err(|_| PyRuntimeError::new_err("start_response lock poisoned"))?;
    if !st.called {
        return Err(PyRuntimeError::new_err(
            "WSGI application returned without calling start_response",
        ));
    }

    if let Some(only) = single_chunk {
        let body = if st.write_buf.is_empty() {
            only.into_prepared()
        } else {
            let mut combined = std::mem::take(&mut st.write_buf);
            combined.extend_from_slice(only.as_slice(py));
            PreparedRawBody::Owned(combined)
        };
        return Ok(WsgiRunOutcome::Unary(FlushedProtocolResponse {
            request_id,
            status: st.status,
            headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
            body,
        }));
    }

    if !st.write_buf.is_empty() {
        let mut combined = std::mem::take(&mut st.write_buf);
        combined.extend_from_slice(&body_buf);
        body_buf = combined;
    }

    Ok(WsgiRunOutcome::Unary(FlushedProtocolResponse {
        request_id,
        status: st.status,
        headers_raw: Bytes::from(std::mem::take(&mut st.headers_raw)),
        body: if body_buf.is_empty() {
            PreparedRawBody::Empty
        } else {
            PreparedRawBody::Owned(body_buf)
        },
    }))
}

/// Invoke a PEP 3333 WSGI application callable in Rust and construct a native `Response`.
#[pyfunction]
#[pyo3(name = "run_wsgi_callable", signature = (app, environ, request_id=0))]
pub fn run_wsgi_callable(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    environ: Py<WsgiEnviron>,
    request_id: u64,
) -> PyResult<Response> {
    let start_resp = Py::new(py, WsgiStartResponse::default())?;
    let flushed = match execute_wsgi_into_raw(py, app, environ, &start_resp, request_id, false)? {
        WsgiRunOutcome::Unary(resp) => resp,
        WsgiRunOutcome::Streamed | WsgiRunOutcome::StreamFailed(_) => {
            unreachable!("run_wsgi_callable disables streaming")
        }
    };
    let body = flushed.body.into_bytes(py);
    let headers = decode_headers_raw(&flushed.headers_raw);
    Ok(Response {
        status: flushed.status,
        body,
        headers,
        request_id: flushed.request_id,
    })
}

pub(super) fn execute_single_wsgi_item(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    snapshot: Arc<BatchSnapshot>,
    index: usize,
    config: Arc<WsgiServerConfig>,
    request_id: u64,
) -> Option<FlushedProtocolResponse> {
    let error_snapshot = Arc::clone(&snapshot);
    let result = (|| -> PyResult<WsgiRunOutcome> {
        let environ = Py::new(py, WsgiEnviron::with_config(snapshot, index, config))?;
        let start_resp = Py::new(py, WsgiStartResponse::default())?;
        execute_wsgi_into_raw(py, app, environ, &start_resp, request_id, true)
    })();
    match result {
        Ok(WsgiRunOutcome::Unary(flushed)) => Some(flushed),
        Ok(WsgiRunOutcome::Streamed) => None,
        Ok(WsgiRunOutcome::StreamFailed(err)) => {
            log_app_exception(
                py,
                "WSGI",
                &err,
                AppExceptionContext {
                    method: Some(error_snapshot.method(index)),
                    path: Some(error_snapshot.path(index)),
                    request_id: Some(request_id),
                },
            );
            None
        }
        Err(err) => {
            log_app_exception(
                py,
                "WSGI",
                &err,
                AppExceptionContext {
                    method: Some(error_snapshot.method(index)),
                    path: Some(error_snapshot.path(index)),
                    request_id: Some(request_id),
                },
            );
            Some(FlushedProtocolResponse {
                request_id,
                status: 500,
                headers_raw: Bytes::from_static(ERROR_500_HEADERS_RAW),
                body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
            })
        }
    }
}

fn targets_to_wsgi_items(targets: BatchTargets) -> WsgiBatchItems {
    match targets {
        BatchTargets::Contiguous(snapshot) => {
            let len = snapshot.len();
            WsgiBatchItems::Contiguous { snapshot, len }
        }
        BatchTargets::Indexed(snapshot, idxs) => {
            let is_contiguous =
                idxs.len() <= snapshot.len() && idxs.iter().enumerate().all(|(i, &idx)| idx == i);
            if is_contiguous {
                WsgiBatchItems::Contiguous {
                    len: idxs.len(),
                    snapshot,
                }
            } else {
                WsgiBatchItems::Indexed(
                    idxs.into_iter()
                        .map(|idx| (Arc::clone(&snapshot), idx))
                        .collect(),
                )
            }
        }
        BatchTargets::Requests(pairs) => {
            if let Some((first_snap, _)) = pairs.first() {
                let is_contiguous = pairs.len() <= first_snap.len()
                    && pairs
                        .iter()
                        .enumerate()
                        .all(|(i, (s, idx))| *idx == i && Arc::ptr_eq(s, first_snap));
                if is_contiguous {
                    return WsgiBatchItems::Contiguous {
                        snapshot: Arc::clone(first_snap),
                        len: pairs.len(),
                    };
                }
            }
            WsgiBatchItems::Indexed(pairs)
        }
    }
}

/// Drive a batch of PEP 3333 WSGI requests via the adaptive native Rust WSGI executor.
#[pyfunction]
#[pyo3(
    name = "drive_wsgi_batch",
    signature = (app, batch, *, root_path="", server_name="localhost", server_port=8000, url_scheme="http", indices=None)
)]
pub fn drive_wsgi_batch(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    batch: &Bound<'_, PyAny>,
    root_path: &str,
    server_name: &str,
    server_port: u16,
    url_scheme: &str,
    indices: Option<Vec<usize>>,
) -> PyResult<usize> {
    let targets = collect_batch_targets(batch, indices)?;
    if targets.is_empty() {
        return Ok(0);
    }

    let items = targets_to_wsgi_items(targets);
    let server_config = Arc::new(WsgiServerConfig::new(
        root_path,
        server_name,
        server_port,
        url_scheme,
    ));
    global_wsgi_executor().dispatch_batch(py, app, items, server_config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::synthetic::SyntheticRequest;
    use crate::transport::lock_test_bridge;
    use crate::wsgi::pool::{WsgiExecutionMode, WsgiExecutor, WsgiPoolConfig};
    use std::ffi::CString;
    use vertebra_core::bridge::BridgeResponse;

    #[test]
    fn targets_to_wsgi_items_detects_contiguous_and_indexed() {
        let snap1 = SyntheticRequest::build("GET", "/a", None, b"", b"", 1, 0, "1.1");
        let snap2 = SyntheticRequest::build("GET", "/b", None, b"", b"", 2, 0, "1.1");

        match targets_to_wsgi_items(BatchTargets::Contiguous(Arc::clone(&snap1))) {
            WsgiBatchItems::Contiguous { len, .. } => assert_eq!(len, 1),
            WsgiBatchItems::Indexed(_) => panic!("expected Contiguous"),
        }

        match targets_to_wsgi_items(BatchTargets::Requests(vec![
            (Arc::clone(&snap1), 0),
            (Arc::clone(&snap2), 0),
        ])) {
            WsgiBatchItems::Indexed(pairs) => {
                assert_eq!(pairs.len(), 2);
                assert_eq!(pairs[0].0.path(pairs[0].1), "/a");
                assert_eq!(pairs[1].0.path(pairs[1].1), "/b");
                assert_eq!(pairs[0].0.node(pairs[0].1).correlation_id, 1);
                assert_eq!(pairs[1].0.node(pairs[1].1).correlation_id, 2);
            }
            WsgiBatchItems::Contiguous { .. } => panic!("expected Indexed for mixed snapshots"),
        }
    }

    #[test]
    fn wsgi_batch_submits_200_and_500_responses_to_bridge_sink() {
        let guard = lock_test_bridge();
        let bridge = guard.bridge;
        Python::attach(|py| {
            let captured: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
            let cap_sink = Arc::clone(&captured);
            bridge.set_response_sink(Arc::new(move |resp| {
                cap_sink.lock().unwrap().push(resp);
            }));

            let code = CString::new(
                "def app(environ, start_response):\n\
                 \x20   path = environ['PATH_INFO']\n\
                 \x20   if path == '/boom':\n\
                 \x20       raise RuntimeError('boom')\n\
                 \x20   if path == '/missing':\n\
                 \x20       return [b'no start']\n\
                 \x20   start_response('200 OK', [('Content-Type', 'text/plain')])\n\
                 \x20   return [b'ok:' + path.encode('ascii')]\n",
            )
            .unwrap();
            let locals = pyo3::types::PyDict::new(py);
            py.run(code.as_c_str(), None, Some(&locals))
                .expect("define wsgi test app");
            let app = locals.get_item("app").unwrap().unwrap();

            for mode in [WsgiExecutionMode::Inline, WsgiExecutionMode::Concurrent] {
                captured.lock().unwrap().clear();
                let exec = Arc::new(WsgiExecutor::new(WsgiPoolConfig {
                    mode,
                    threads: 4,
                    stall_threshold_us: 250,
                    hysteresis_us: 2_000_000,
                }));
                let items = WsgiBatchItems::Indexed(vec![
                    (
                        SyntheticRequest::build("GET", "/ok", None, b"", b"", 101, 0, "1.1"),
                        0,
                    ),
                    (
                        SyntheticRequest::build("GET", "/boom", None, b"", b"", 102, 0, "1.1"),
                        0,
                    ),
                    (
                        SyntheticRequest::build("GET", "/missing", None, b"", b"", 103, 0, "1.1"),
                        0,
                    ),
                ]);
                let cfg = Arc::new(WsgiServerConfig::new("", "localhost", 8000, "http"));
                let count = exec
                    .dispatch_batch(py, &app, items, cfg)
                    .expect("dispatch wsgi batch");
                assert_eq!(count, 3);
                py.detach(|| exec.shutdown());

                let mut resps = captured.lock().unwrap().clone();
                resps.sort_by_key(|r| r.request_id);
                assert_eq!(resps.len(), 3, "mode={mode:?} should submit 3 responses");
                assert_eq!(resps[0].request_id, 101);
                assert_eq!(resps[0].status, 200);
                assert_eq!(resps[0].body.as_ref(), b"ok:/ok");
                assert_eq!(resps[1].request_id, 102);
                assert_eq!(resps[1].status, 500);
                assert_eq!(resps[1].body.as_ref(), ERROR_500_BODY);
                assert_eq!(resps[2].request_id, 103);
                assert_eq!(resps[2].status, 500);
                assert_eq!(resps[2].body.as_ref(), ERROR_500_BODY);
            }

            bridge.clear_response_sink();
        });
    }
}
