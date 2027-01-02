//! Response finalization, native return conversion, and unhandled exception logging.

use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PyModule, PyString,
    PyTuple, PyType, PyWeakrefMethods, PyWeakrefReference,
};

use vertebra_core::transport::{BatchSnapshot, encode_headers_compact, push_compact_pair};

use crate::db::cursor::ArrowShmHandoff;
#[cfg(test)]
use crate::response::{RawJsonResponse, RawMsgPackResponse};
use crate::response::{RawResponse, Response};
use crate::transport::ResponseSubmitter;

use super::protocol::AsgiProtocol;

pub(crate) const ERROR_500_HEADERS_RAW: &[u8] = b"\x0ccontent-type\x0a\x00text/plain";
pub(crate) const ERROR_500_BODY: &[u8] = b"Internal Server Error";
pub(super) const ERROR_413_HEADERS_RAW: &[u8] =
    b"\x0ccontent-type\x19\x00text/plain; charset=utf-8\x0econtent-length\x02\x0017";
pub(super) const ERROR_413_BODY: &[u8] = b"Payload Too Large";

#[inline]
pub(super) fn is_payload_too_large(py: Python<'_>, err: &PyErr) -> bool {
    err.get_type(py)
        .name()
        .is_ok_and(|n| n == "PayloadTooLargeError")
}

pub(crate) enum PreparedRawBody {
    Empty,
    PyBytes(Py<PyBytes>),
    PyString(Py<PyString>),
    Owned(Vec<u8>),
    Shared(Bytes),
    SharedShm(Bytes, ArrowShmHandoff),
}

impl PreparedRawBody {
    #[inline]
    pub(crate) fn as_slice<'a>(&'a self, py: Python<'a>) -> &'a [u8] {
        match self {
            Self::Empty => b"",
            Self::PyBytes(b) => b.bind(py).as_bytes(),
            Self::PyString(s) => s.bind(py).to_str().map_or(b"", str::as_bytes),
            Self::Owned(v) => v.as_slice(),
            Self::Shared(data) | Self::SharedShm(data, _) => data,
        }
    }

    #[inline]
    pub(crate) fn arrow_shm_handoff(&self) -> Option<&ArrowShmHandoff> {
        match self {
            Self::SharedShm(_, handoff) => Some(handoff),
            _ => None,
        }
    }

    pub(crate) fn into_bytes(self, py: Python<'_>) -> Bytes {
        match self {
            Self::Empty => Bytes::new(),
            Self::PyBytes(b) => crate::transport::extract_pybytes_into_bytes(b.bind(py)),
            Self::PyString(s) => s.bind(py).to_str().map_or_else(
                |_| Bytes::new(),
                |text| Bytes::copy_from_slice(text.as_bytes()),
            ),
            Self::Owned(v) => v.into(),
            Self::Shared(data) | Self::SharedShm(data, _) => data,
        }
    }
}

pub(crate) struct FlushedProtocolResponse {
    pub(crate) request_id: u64,
    pub(crate) status: u16,
    pub(crate) headers_raw: Bytes,
    pub(crate) body: PreparedRawBody,
}

impl FlushedProtocolResponse {
    #[inline]
    pub(crate) fn static_error(
        request_id: u64,
        status: u16,
        headers_raw: &'static [u8],
        body: &'static [u8],
    ) -> Self {
        Self {
            request_id,
            status,
            headers_raw: Bytes::from_static(headers_raw),
            body: PreparedRawBody::Shared(Bytes::from_static(body)),
        }
    }

    #[inline]
    pub(crate) fn error_500(request_id: u64) -> Self {
        Self::static_error(request_id, 500, ERROR_500_HEADERS_RAW, ERROR_500_BODY)
    }

    #[inline]
    pub(crate) fn empty_500(request_id: u64) -> Self {
        Self {
            request_id,
            status: 500,
            headers_raw: Bytes::new(),
            body: PreparedRawBody::Empty,
        }
    }

    #[inline]
    pub(crate) fn from_response(resp: &Response, fallback_request_id: u64) -> Self {
        let body = match &resp.arrow_shm_handoff {
            Some(handoff) => PreparedRawBody::SharedShm(resp.body.clone(), handoff.clone()),
            None => PreparedRawBody::Shared(resp.body.clone()),
        };
        Self {
            request_id: if resp.request_id == 0 {
                fallback_request_id
            } else {
                resp.request_id
            },
            status: resp.status,
            headers_raw: Bytes::from(encode_headers_compact(&resp.headers)),
            body,
        }
    }

    #[inline]
    pub(crate) fn submit_raw(self, py: Python<'_>) -> PyResult<()> {
        ResponseSubmitter::submit_flushed(py, self)
    }
}

pub(crate) static JSON_CONTENT_TYPE_COMPACT: &[u8] = b"\x0ccontent-type\x10\x00application/json";
pub(crate) const ERROR_403_BODY: &[u8] = b"forbidden";
pub(crate) const ERROR_500_HANDLER_BODY: &[u8] = b"internal server error";

const NON_SPECIAL_CACHE_SIZE: usize = 64;

struct NonSpecialTypeEntry {
    ptr: usize,
    type_ref: Py<PyWeakrefReference>,
}

thread_local! {
    /// `Py<T>::drop` queues unattached decrefs into PyO3's deferred pool during TLS teardown,
    /// avoiding `PyGILState_Ensure` during interpreter shutdown.
    static TLS_JSON_ENCODE_FN: RefCell<Option<Py<PyAny>>> = const { RefCell::new(None) };
    static NON_SPECIAL_STRUCT_TYPES: RefCell<[Option<NonSpecialTypeEntry>; NON_SPECIAL_CACHE_SIZE]> =
        const { RefCell::new([const { None }; NON_SPECIAL_CACHE_SIZE]) };
}

static DISPATCH_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
static STREAMING_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
static DIRECT_SUBMIT_TYPES: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static DISPATCH_SPECIAL_RETURN_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static IS_DATACLASS_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

#[inline]
fn get_module_attr_fast<'py>(
    module: &Bound<'py, PyModule>,
    name: &Bound<'py, pyo3::types::PyString>,
) -> PyResult<Bound<'py, PyAny>> {
    match module.dict().get_item(name)? {
        Some(value) => Ok(value),
        None => module.getattr(name),
    }
}
static MSGSPEC_STRUCT_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static FORMAT_DEFAULT_NATIVE_ERROR_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

const TEXT_PLAIN_UTF8_COMPACT: &[u8] = b"\x0ccontent-type\x19\x00text/plain; charset=utf-8";
const TEXT_HTML_UTF8_COMPACT: &[u8] = b"\x0ccontent-type\x18\x00text/html; charset=utf-8";
const OCTET_STREAM_COMPACT: &[u8] = b"\x0ccontent-type\x18\x00application/octet-stream";
const MSGPACK_CONTENT_TYPE_COMPACT: &[u8] = b"\x0ccontent-type\x13\x00application/msgpack";

#[inline]
fn static_media_type_header(media_type: &str) -> Option<Bytes> {
    match media_type {
        "application/json" => Some(Bytes::from_static(JSON_CONTENT_TYPE_COMPACT)),
        "application/msgpack" => Some(Bytes::from_static(MSGPACK_CONTENT_TYPE_COMPACT)),
        "text/plain; charset=utf-8" => Some(Bytes::from_static(TEXT_PLAIN_UTF8_COMPACT)),
        "text/html; charset=utf-8" => Some(Bytes::from_static(TEXT_HTML_UTF8_COMPACT)),
        "application/octet-stream" => Some(Bytes::from_static(OCTET_STREAM_COMPACT)),
        _ => None,
    }
}

#[inline]
fn non_special_cache_index(ptr: usize) -> usize {
    (((ptr as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15u64) >> 58) as usize)
        & (NON_SPECIAL_CACHE_SIZE - 1)
}

#[inline]
fn is_cached_non_special_type(py: Python<'_>, ptr: usize) -> bool {
    let idx = non_special_cache_index(ptr);
    let upgraded = NON_SPECIAL_STRUCT_TYPES
        .try_with(|cell| {
            let table = cell.try_borrow().ok()?;
            let entry = table[idx].as_ref()?;
            if entry.ptr != ptr {
                return None;
            }
            entry.type_ref.bind(py).upgrade()
        })
        .ok()
        .flatten();
    upgraded.is_some_and(|live| live.as_ptr() as usize == ptr)
}

#[inline]
fn cache_non_special_type(raw_type: &Bound<'_, PyType>) {
    let ptr = raw_type.as_ptr() as usize;
    let Ok(type_ref) = PyWeakrefReference::new(raw_type.as_any()) else {
        return;
    };
    let entry = NonSpecialTypeEntry {
        ptr,
        type_ref: type_ref.unbind(),
    };
    let idx = non_special_cache_index(ptr);
    let evicted = NON_SPECIAL_STRUCT_TYPES
        .try_with(|cell| {
            let Ok(mut table) = cell.try_borrow_mut() else {
                return Some(entry);
            };
            table[idx].replace(entry)
        })
        .ok()
        .flatten();
    drop(evicted);
}

#[inline]
fn copy_or_static_header_bytes(slice: &[u8]) -> Bytes {
    match slice {
        b"" => Bytes::new(),
        s if s == JSON_CONTENT_TYPE_COMPACT => Bytes::from_static(JSON_CONTENT_TYPE_COMPACT),
        s if s == TEXT_PLAIN_UTF8_COMPACT => Bytes::from_static(TEXT_PLAIN_UTF8_COMPACT),
        s if s == TEXT_HTML_UTF8_COMPACT => Bytes::from_static(TEXT_HTML_UTF8_COMPACT),
        s if s == OCTET_STREAM_COMPACT => Bytes::from_static(OCTET_STREAM_COMPACT),
        s if s == MSGPACK_CONTENT_TYPE_COMPACT => Bytes::from_static(MSGPACK_CONTENT_TYPE_COMPACT),
        _ => Bytes::copy_from_slice(slice),
    }
}

#[inline]
fn raw_header_to_bytes(raw_header: Option<&Bound<'_, PyBytes>>) -> Bytes {
    raw_header.map_or_else(Bytes::new, |h| copy_or_static_header_bytes(h.as_bytes()))
}

#[pyclass(name = "_TrackedSubmit", frozen, immutable_type)]
struct TrackedSubmit {
    inner: Mutex<Option<Py<PyAny>>>,
    submitted: Arc<AtomicBool>,
}

#[pymethods]
impl TrackedSubmit {
    #[pyo3(signature = (*args, **kwargs))]
    fn __call__(
        &self,
        py: Python<'_>,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(|f| f.clone_ref(py))
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("submitter cleared"))?;
        let res = inner.bind(py).call(args, kwargs)?;
        self.submitted.store(true, Ordering::Release);
        Ok(res.unbind())
    }

    fn __traverse__(
        &self,
        visit: pyo3::pyclass::PyVisit<'_>,
    ) -> Result<(), pyo3::pyclass::PyTraverseError> {
        if let Ok(guard) = self.inner.try_lock() {
            visit.call(&*guard)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(inner);
    }
}

pub(super) enum SpecialOutcome<'py> {
    NotSpecial,
    SubmittedInline,
    StreamCoro(Bound<'py, PyAny>),
}

enum SpecialSubmitError {
    BeforeSubmit(PyErr),
    AfterSubmit(PyErr),
}

#[cfg(test)]
fn try_submit_native_special_checked<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
) -> Result<SpecialOutcome<'py>, SpecialSubmitError> {
    let is_common = raw.is_none()
        || raw.is_instance_of::<PyBytes>()
        || raw.is_instance_of::<PyString>()
        || raw.is_instance_of::<PyByteArray>()
        || raw.is_instance_of::<PyMemoryView>()
        || raw.is_instance_of::<Response>()
        || raw.is_instance_of::<PyDict>()
        || raw.is_instance_of::<PyList>()
        || raw.is_instance_of::<PyBool>()
        || raw.is_instance_of::<PyInt>()
        || raw.is_instance_of::<PyFloat>()
        || raw.is_instance_of::<RawJsonResponse>()
        || raw.is_instance_of::<RawMsgPackResponse>();
    if is_common {
        return Ok(SpecialOutcome::NotSpecial);
    }
    try_submit_native_special_non_common(py, request_id, default_status, raw)
}

fn try_submit_native_special_non_common<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
) -> Result<SpecialOutcome<'py>, SpecialSubmitError> {
    if let Ok(stream) = raw.cast::<crate::grpc::GrpcResponseStream>() {
        stream
            .get()
            .finish_unfinished(py)
            .map_err(SpecialSubmitError::AfterSubmit)?;
        return Ok(SpecialOutcome::SubmittedInline);
    }
    if let Ok(sub) = raw.cast::<crate::sse::TopicSubscription>() {
        crate::sse::submit_topic_subscription(py, request_id, sub, default_status, None)
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        return Ok(SpecialOutcome::SubmittedInline);
    }
    // SAFETY: `py` proves the thread is attached and `raw.as_ptr()` is a valid live `PyObject*`.
    let raw_type_ptr = unsafe { ffi::Py_TYPE(raw.as_ptr()) } as usize;
    if is_cached_non_special_type(py, raw_type_ptr) {
        return Ok(SpecialOutcome::NotSpecial);
    }
    let struct_type = MSGSPEC_STRUCT_TYPE
        .get_or_try_init(py, || -> PyResult<Py<PyType>> {
            let msgspec_mod = py.import(pyo3::intern!(py, "msgspec"))?;
            let struct_cls = msgspec_mod
                .getattr(pyo3::intern!(py, "Struct"))?
                .cast_into::<PyType>()?;
            Ok(struct_cls.unbind())
        })
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    let is_struct = raw
        .is_instance(struct_type.bind(py))
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    let mut has_to_fastpath_tuple = false;
    let mut is_raw_aiter = false;
    let candidate = if is_struct {
        let raw_type = raw.get_type();
        has_to_fastpath_tuple = raw_type
            .hasattr(pyo3::intern!(py, "to_fastpath_tuple"))
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        let is_special_struct = has_to_fastpath_tuple
            || raw_type
                .hasattr(pyo3::intern!(py, "iter_tasks"))
                .map_err(SpecialSubmitError::BeforeSubmit)?;
        if !is_special_struct {
            cache_non_special_type(&raw_type);
            return Ok(SpecialOutcome::NotSpecial);
        }
        true
    } else if raw.is_instance_of::<PyTuple>() {
        if let Ok(t) = raw.cast::<PyTuple>()
            && t.len() == 3
        {
            is_raw_aiter = raw
                .hasattr(pyo3::intern!(py, "__aiter__"))
                .map_err(SpecialSubmitError::BeforeSubmit)?;
        }
        true
    } else {
        is_raw_aiter = raw
            .hasattr(pyo3::intern!(py, "__aiter__"))
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        is_raw_aiter
            || raw
                .hasattr(pyo3::intern!(py, "buffer_view"))
                .map_err(SpecialSubmitError::BeforeSubmit)?
            || raw
                .hasattr(pyo3::intern!(py, "status_code"))
                .map_err(SpecialSubmitError::BeforeSubmit)?
            || raw
                .hasattr(pyo3::intern!(py, "status"))
                .map_err(SpecialSubmitError::BeforeSubmit)?
    };
    if !candidate {
        return Ok(SpecialOutcome::NotSpecial);
    }
    let dispatch_mod = DISPATCH_MODULE
        .get_or_try_init(py, || -> PyResult<Py<PyModule>> {
            Ok(py
                .import(pyo3::intern!(py, "vertebra.server.dispatch.batch"))?
                .unbind())
        })
        .map_err(SpecialSubmitError::BeforeSubmit)?
        .bind(py);
    let is_bg = get_module_attr_fast(dispatch_mod, pyo3::intern!(py, "is_background_response"))
        .and_then(|f| f.call1((raw,)))
        .and_then(|v| v.is_truthy())
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    if !is_bg {
        let direct_types = DIRECT_SUBMIT_TYPES
            .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                Ok(dispatch_mod
                    .getattr(pyo3::intern!(py, "DIRECT_SUBMIT_TYPES"))?
                    .unbind())
            })
            .map_err(SpecialSubmitError::BeforeSubmit)?
            .bind(py);
        let is_direct = raw
            .is_instance(direct_types)
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        if !is_direct {
            if is_struct {
                if !has_to_fastpath_tuple {
                    return Ok(SpecialOutcome::NotSpecial);
                }
            } else {
                let is_dataclass = IS_DATACLASS_FN
                    .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                        let dc_mod = py.import(pyo3::intern!(py, "dataclasses"))?;
                        Ok(dc_mod.getattr(pyo3::intern!(py, "is_dataclass"))?.unbind())
                    })
                    .map_err(SpecialSubmitError::BeforeSubmit)?
                    .bind(py)
                    .call1((raw,))
                    .and_then(|v| v.is_truthy())
                    .map_err(SpecialSubmitError::BeforeSubmit)?;
                if is_dataclass {
                    let raw_type = raw.get_type();
                    let has_special_hook = raw_type
                        .hasattr(pyo3::intern!(py, "__aiter__"))
                        .unwrap_or(true)
                        || raw_type
                            .hasattr(pyo3::intern!(py, "buffer_view"))
                            .unwrap_or(true)
                        || raw_type
                            .hasattr(pyo3::intern!(py, "to_fastpath_tuple"))
                            .unwrap_or(true)
                        || raw_type
                            .hasattr(pyo3::intern!(py, "iter_tasks"))
                            .unwrap_or(true);
                    if !has_special_hook {
                        cache_non_special_type(&raw_type);
                    }
                    return Ok(SpecialOutcome::NotSpecial);
                }
            }
        }
    }

    let submitted = Arc::new(AtomicBool::new(false));
    let submit_fn = get_module_attr_fast(dispatch_mod, pyo3::intern!(py, "submit_response"))
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    let tracked_submit = Py::new(
        py,
        TrackedSubmit {
            inner: Mutex::new(Some(submit_fn.unbind())),
            submitted: Arc::clone(&submitted),
        },
    )
    .map_err(SpecialSubmitError::BeforeSubmit)?;

    let is_direct_async_stream = if is_struct {
        raw.hasattr(pyo3::intern!(py, "__aiter__")).unwrap_or(false)
    } else {
        is_raw_aiter
    } || raw.cast::<PyTuple>().ok().is_some_and(|t| {
        t.len() == 3
            && t.get_item(2).ok().is_some_and(|item| {
                item.hasattr(pyo3::intern!(py, "__aiter__"))
                    .unwrap_or(false)
            })
    });

    let kwargs = PyDict::new(py);
    kwargs
        .set_item(pyo3::intern!(py, "status_code"), default_status)
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    if !is_direct_async_stream {
        let streaming_mod = STREAMING_MODULE
            .get_or_try_init(py, || -> PyResult<Py<PyModule>> {
                Ok(py
                    .import(pyo3::intern!(py, "vertebra.server.responses.streaming"))?
                    .unbind())
            })
            .map_err(SpecialSubmitError::BeforeSubmit)?
            .bind(py);
        let stream_fn =
            get_module_attr_fast(streaming_mod, pyo3::intern!(py, "submit_stream_frame"))
                .map_err(SpecialSubmitError::BeforeSubmit)?;
        let tracked_stream = Py::new(
            py,
            TrackedSubmit {
                inner: Mutex::new(Some(stream_fn.unbind())),
                submitted: Arc::clone(&submitted),
            },
        )
        .map_err(SpecialSubmitError::BeforeSubmit)?;
        kwargs
            .set_item(pyo3::intern!(py, "stream_submitter"), tracked_stream)
            .map_err(SpecialSubmitError::BeforeSubmit)?;
    }

    let dispatch_special_fn = DISPATCH_SPECIAL_RETURN_FN
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(dispatch_mod
                .getattr(pyo3::intern!(py, "dispatch_special_return"))?
                .unbind())
        })
        .map_err(SpecialSubmitError::BeforeSubmit)?
        .bind(py);
    let res = match dispatch_special_fn.call((raw, request_id, tracked_submit), Some(&kwargs)) {
        Ok(res) => res,
        Err(err) => {
            if submitted.load(Ordering::Acquire) {
                return Err(SpecialSubmitError::AfterSubmit(err));
            }
            return Err(SpecialSubmitError::BeforeSubmit(err));
        }
    };
    if res.is(PyBool::new(py, false)) {
        return Ok(SpecialOutcome::NotSpecial);
    }
    if res.is(PyBool::new(py, true)) || res.is_none() {
        return Ok(SpecialOutcome::SubmittedInline);
    }
    Ok(SpecialOutcome::StreamCoro(res))
}

#[cfg(test)]
pub(super) fn try_submit_native_special<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
    error_meta: Option<(&str, &str)>,
) -> PyResult<SpecialOutcome<'py>> {
    finish_special_outcome(
        py,
        request_id,
        error_meta,
        try_submit_native_special_checked(py, request_id, default_status, raw),
    )
}

#[inline]
pub(super) fn try_submit_native_special_after_common<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
    error_meta: Option<(&str, &str)>,
) -> PyResult<SpecialOutcome<'py>> {
    finish_special_outcome(
        py,
        request_id,
        error_meta,
        try_submit_native_special_non_common(py, request_id, default_status, raw),
    )
}

#[inline]
fn finish_special_outcome<'py>(
    py: Python<'py>,
    request_id: u64,
    error_meta: Option<(&str, &str)>,
    result: Result<SpecialOutcome<'py>, SpecialSubmitError>,
) -> PyResult<SpecialOutcome<'py>> {
    match result {
        Ok(outcome) => Ok(outcome),
        Err(SpecialSubmitError::BeforeSubmit(err)) => Err(err),
        Err(SpecialSubmitError::AfterSubmit(err)) => {
            let (method, path) =
                error_meta.map_or((None, None), |(method, path)| (Some(method), Some(path)));
            log_app_exception(
                py,
                "Native",
                &err,
                AppExceptionContext {
                    method,
                    path,
                    request_id: Some(request_id),
                },
            );
            Ok(SpecialOutcome::SubmittedInline)
        }
    }
}

fn create_thread_json_encode_fn(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let json_mod = py.import(pyo3::intern!(py, "vertebra.utils.serializers._json"))?;
    let serializer = json_mod
        .getattr(pyo3::intern!(py, "JSONSerializer"))?
        .call_method0(pyo3::intern!(py, "default"))?;
    let kwargs = PyDict::new(py);
    kwargs.set_item(
        pyo3::intern!(py, "enc_hook"),
        serializer.getattr(pyo3::intern!(py, "_bytes_enc_hook"))?,
    )?;
    kwargs.set_item(
        pyo3::intern!(py, "decimal_format"),
        serializer.getattr(pyo3::intern!(py, "_decimal_format"))?,
    )?;
    kwargs.set_item(
        pyo3::intern!(py, "uuid_format"),
        serializer.getattr(pyo3::intern!(py, "_uuid_format"))?,
    )?;
    let encoder = py
        .import(pyo3::intern!(py, "msgspec.json"))?
        .getattr(pyo3::intern!(py, "Encoder"))?
        .call((), Some(&kwargs))?;
    Ok(encoder.getattr(pyo3::intern!(py, "encode"))?.unbind())
}

fn encode_default_json<'py>(
    py: Python<'py>,
    raw: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let cached = TLS_JSON_ENCODE_FN
        .try_with(|cell| {
            cell.try_borrow()
                .ok()
                .and_then(|slot| slot.as_ref().map(|f| f.clone_ref(py)))
        })
        .ok()
        .flatten();
    let encode_fn = match cached {
        Some(f) => f,
        None => {
            let created = create_thread_json_encode_fn(py)?;
            let _ = TLS_JSON_ENCODE_FN.try_with(|cell| {
                if let Ok(mut slot) = cell.try_borrow_mut()
                    && slot.is_none()
                {
                    *slot = Some(created.clone_ref(py));
                }
            });
            created
        }
    };
    encode_fn.bind(py).call1((raw,))
}

/// Encode a value that has already been ruled out as bytes/str/Response/RawResponse/buffer.
#[inline]
pub(super) fn encode_native_flushed_value(
    py: Python<'_>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'_, PyAny>,
    content_type: Option<&Bound<'_, PyAny>>,
) -> PyResult<FlushedProtocolResponse> {
    let (encoded_any, headers_raw) = if let Some(ct) = content_type {
        let encode_attr = ct.getattr(pyo3::intern!(py, "encode"))?;
        let encoded_header_any = ct.getattr(pyo3::intern!(py, "encoded_header"))?;
        let encoded_header =
            copy_or_static_header_bytes(encoded_header_any.cast::<PyBytes>()?.as_bytes());
        let encoded = if encode_attr.is_none() {
            encode_default_json(py, raw)?
        } else {
            encode_attr.call1((raw, py.None()))?
        };
        (encoded, encoded_header)
    } else {
        (
            encode_default_json(py, raw)?,
            Bytes::from_static(JSON_CONTENT_TYPE_COMPACT),
        )
    };
    if let Ok(py_b) = encoded_any.cast::<PyBytes>() {
        return Ok(FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw,
            body: PreparedRawBody::PyBytes(py_b.clone().unbind()),
        });
    }
    let extracted = crate::response::extract_byte_buffer(py, &encoded_any)?;
    Ok(FlushedProtocolResponse {
        request_id,
        status: default_status,
        headers_raw,
        body: PreparedRawBody::Shared(extracted),
    })
}

/// Fast single-pass preparation for common non-special native return values.
#[inline]
pub(super) fn try_prepare_common_native_response(
    py: Python<'_>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'_, PyAny>,
    raw_header: Option<&Bound<'_, PyBytes>>,
    content_type: Option<&Bound<'_, PyAny>>,
) -> Option<PyResult<FlushedProtocolResponse>> {
    if raw.is_instance_of::<PyDict>()
        || raw.is_instance_of::<PyList>()
        || raw.is_none()
        || raw.is_instance_of::<PyBool>()
        || raw.is_instance_of::<PyInt>()
        || raw.is_instance_of::<PyFloat>()
    {
        return Some(encode_native_flushed_value(
            py,
            request_id,
            default_status,
            raw,
            content_type,
        ));
    }
    if let Ok(py_s) = raw.cast::<PyString>() {
        return Some(py_s.to_str().map(|_| FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw: raw_header_to_bytes(raw_header),
            body: PreparedRawBody::PyString(py_s.clone().unbind()),
        }));
    }
    if let Ok(py_b) = raw.cast::<PyBytes>() {
        return Some(Ok(FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw: raw_header_to_bytes(raw_header),
            body: PreparedRawBody::PyBytes(py_b.clone().unbind()),
        }));
    }
    if let Ok(resp) = raw.cast::<Response>() {
        return Some(Ok(FlushedProtocolResponse::from_response(
            &resp.borrow(),
            request_id,
        )));
    }
    if let Some(response) = RawResponse::extract(raw) {
        let headers_raw: Bytes = if response.headers.is_empty()
            && let Some(static_hdr) = static_media_type_header(response.media_type)
        {
            static_hdr
        } else {
            let mut buf = encode_headers_compact(&response.headers);
            if !response
                .headers
                .iter()
                .any(|(key, _)| key.eq_ignore_ascii_case(b"content-type"))
            {
                buf.reserve_exact(3 + b"content-type".len() + response.media_type.len());
                if !push_compact_pair(&mut buf, b"content-type", response.media_type.as_bytes()) {
                    return Some(Err(PyValueError::new_err(
                        "header exceeds compact wire limits",
                    )));
                }
            }
            buf.into()
        };
        return Some(Ok(FlushedProtocolResponse {
            request_id,
            status: if response.status == 200 {
                default_status
            } else {
                response.status
            },
            headers_raw,
            body: PreparedRawBody::Shared(response.payload.clone()),
        }));
    }
    if raw.is_instance_of::<PyByteArray>() {
        return Some(crate::response::extract_byte_buffer(py, raw).map(|owned| {
            FlushedProtocolResponse {
                request_id,
                status: default_status,
                headers_raw: raw_header_to_bytes(raw_header),
                body: PreparedRawBody::Shared(owned),
            }
        }));
    }
    if raw.is_instance_of::<PyMemoryView>() {
        return Some(
            crate::response::extract_byte_buffer_with_handoff(py, raw).map(|(owned, handoff)| {
                let body = match handoff {
                    Some(handoff) if !owned.is_empty() => {
                        PreparedRawBody::SharedShm(owned, handoff)
                    }
                    _ => PreparedRawBody::Shared(owned),
                };
                FlushedProtocolResponse {
                    request_id,
                    status: default_status,
                    headers_raw: raw_header_to_bytes(raw_header),
                    body,
                }
            }),
        );
    }
    None
}

#[cfg(test)]
pub(super) fn prepare_native_flushed_response(
    py: Python<'_>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'_, PyAny>,
    raw_header: Option<&Bound<'_, PyBytes>>,
    content_type: Option<&Bound<'_, PyAny>>,
) -> PyResult<FlushedProtocolResponse> {
    if let Some(res) = try_prepare_common_native_response(
        py,
        request_id,
        default_status,
        raw,
        raw_header,
        content_type,
    ) {
        return res;
    }
    encode_native_flushed_value(py, request_id, default_status, raw, content_type)
}

pub(super) fn prepare_native_error_response(
    py: Python<'_>,
    request_id: u64,
    err: &PyErr,
) -> FlushedProtocolResponse {
    let is_permission_denied = err
        .get_type(py)
        .name()
        .is_ok_and(|n| n == "PermissionDeniedError");
    if is_permission_denied {
        FlushedProtocolResponse::static_error(
            request_id,
            403,
            ERROR_500_HEADERS_RAW,
            ERROR_403_BODY,
        )
    } else {
        FlushedProtocolResponse::static_error(
            request_id,
            500,
            ERROR_500_HEADERS_RAW,
            ERROR_500_HANDLER_BODY,
        )
    }
}

pub(super) fn prepare_native_error_response_logged(
    py: Python<'_>,
    request_id: u64,
    err: &PyErr,
    method: &str,
    path: &str,
) -> FlushedProtocolResponse {
    if err.is_instance_of::<PyException>(py) {
        let formatted = (|| -> PyResult<Option<FlushedProtocolResponse>> {
            let helper_fn =
                FORMAT_DEFAULT_NATIVE_ERROR_FN.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                    let mod_responses =
                        py.import(pyo3::intern!(py, "vertebra.server.responses.coercion"))?;
                    Ok(mod_responses
                        .getattr(pyo3::intern!(py, "format_default_native_error"))?
                        .unbind())
                })?;
            let res = helper_fn
                .bind(py)
                .call1((err.value(py), request_id, method, path))?;
            if let Ok(resp) = res.cast::<Response>() {
                return Ok(Some(FlushedProtocolResponse::from_response(
                    &resp.borrow(),
                    request_id,
                )));
            }
            Ok(None)
        })();
        if let Ok(Some(flushed)) = formatted {
            return flushed;
        }
    }
    log_app_exception(
        py,
        "Native",
        err,
        AppExceptionContext {
            method: Some(method),
            path: Some(path),
            request_id: Some(request_id),
        },
    );
    prepare_native_error_response(py, request_id, err)
}

pub(crate) enum ProtocolFinalizer {
    Asgi(Py<AsgiProtocol>),
    Rsgi(Py<crate::rsgi::http::RsgiHttpProtocol>),
    Native {
        request_id: u64,
        default_status: u16,
        error_meta: Option<(Cow<'static, str>, String)>,
        raw_header: Option<Py<PyBytes>>,
        content_type: Option<Py<PyAny>>,
    },
    StreamDone {
        request_id: Option<u64>,
        method: Option<Cow<'static, str>>,
        path: Option<String>,
    },
}

impl ProtocolFinalizer {
    pub(super) fn into_stream_done(self, py: Python<'_>) -> Self {
        match self {
            Self::Asgi(proto) => {
                let (method, path, request_id) = proto.bind(py).get().error_context();
                Self::StreamDone {
                    request_id: Some(request_id),
                    method: method.map(|m| Cow::Owned(m.to_owned())),
                    path: path.map(str::to_owned),
                }
            }
            Self::Rsgi(proto) => {
                let (method, path, request_id) = proto.bind(py).get().error_context();
                Self::StreamDone {
                    request_id: Some(request_id),
                    method: method.map(|m| Cow::Owned(m.to_owned())),
                    path: path.map(str::to_owned),
                }
            }
            Self::Native {
                request_id,
                error_meta,
                ..
            } => {
                let (method, path) = error_meta.map_or((None, None), |(m, p)| (Some(m), Some(p)));
                Self::StreamDone {
                    request_id: Some(request_id),
                    method,
                    path,
                }
            }
            Self::StreamDone {
                request_id,
                method,
                path,
            } => Self::StreamDone {
                request_id,
                method,
                path,
            },
        }
    }

    pub(super) fn on_return(
        &self,
        py: Python<'_>,
        ret_val: &Bound<'_, PyAny>,
    ) -> PyResult<Option<Py<PyAny>>> {
        match self {
            Self::Asgi(proto) => {
                proto.bind(py).get().finalize_async_return(py)?;
                Ok(None)
            }
            Self::Rsgi(proto) => {
                proto.bind(py).get().finalize_async_return(py)?;
                Ok(None)
            }
            Self::StreamDone { .. } => Ok(None),
            Self::Native {
                request_id,
                default_status,
                error_meta,
                raw_header,
                content_type,
            } => {
                let raw_header_bound = raw_header.as_ref().map(|h| h.bind(py));
                let content_type_bound = content_type.as_ref().map(|c| c.bind(py));
                let flushed_res = if let Some(common) = try_prepare_common_native_response(
                    py,
                    *request_id,
                    *default_status,
                    ret_val,
                    raw_header_bound,
                    content_type_bound,
                ) {
                    common
                } else {
                    let special = match try_submit_native_special_non_common(
                        py,
                        *request_id,
                        *default_status,
                        ret_val,
                    ) {
                        Ok(outcome) => outcome,
                        Err(SpecialSubmitError::AfterSubmit(err)) => {
                            let (method, path) =
                                error_meta.as_ref().map_or((None, None), |(m, p)| {
                                    (Some(m.as_ref()), Some(p.as_str()))
                                });
                            log_app_exception(
                                py,
                                "Native",
                                &err,
                                AppExceptionContext {
                                    method,
                                    path,
                                    request_id: Some(*request_id),
                                },
                            );
                            return Ok(None);
                        }
                        Err(SpecialSubmitError::BeforeSubmit(err)) => {
                            if let Some((method, path)) = error_meta {
                                let flushed = prepare_native_error_response_logged(
                                    py,
                                    *request_id,
                                    &err,
                                    method.as_ref(),
                                    path.as_str(),
                                );
                                flushed.submit_raw(py)?;
                                return Ok(None);
                            }
                            return Err(err);
                        }
                    };
                    match special {
                        SpecialOutcome::SubmittedInline => return Ok(None),
                        SpecialOutcome::StreamCoro(coro) => return Ok(Some(coro.unbind())),
                        SpecialOutcome::NotSpecial => encode_native_flushed_value(
                            py,
                            *request_id,
                            *default_status,
                            ret_val,
                            content_type_bound,
                        ),
                    }
                };
                let flushed = match flushed_res {
                    Ok(flushed) => flushed,
                    Err(err) => {
                        if let Some((method, path)) = error_meta {
                            prepare_native_error_response_logged(
                                py,
                                *request_id,
                                &err,
                                method.as_ref(),
                                path.as_str(),
                            )
                        } else {
                            return Err(err);
                        }
                    }
                };
                ResponseSubmitter::submit_flushed(py, flushed)?;
                Ok(None)
            }
        }
    }

    pub(super) fn log_error(&self, py: Python<'_>, protocol_label: &str, err: &PyErr) {
        if matches!(self, Self::Asgi(_)) && is_payload_too_large(py, err) {
            return;
        }
        if matches!(
            self,
            Self::Native {
                error_meta: Some(_),
                ..
            }
        ) {
            return;
        }
        let ctx = match self {
            Self::Asgi(proto) => {
                let (method, path, request_id) = proto.bind(py).get().error_context();
                AppExceptionContext {
                    method,
                    path,
                    request_id: Some(request_id),
                }
            }
            Self::Rsgi(proto) => {
                let (method, path, request_id) = proto.bind(py).get().error_context();
                AppExceptionContext {
                    method,
                    path,
                    request_id: Some(request_id),
                }
            }
            Self::Native { request_id, .. } => AppExceptionContext {
                request_id: Some(*request_id),
                ..AppExceptionContext::default()
            },
            Self::StreamDone {
                request_id,
                method,
                path,
            } => AppExceptionContext {
                method: method.as_deref(),
                path: path.as_deref(),
                request_id: *request_id,
            },
        };
        log_app_exception(py, protocol_label, err, ctx);
    }

    pub(super) fn on_error(&self, py: Python<'_>, err: &PyErr) -> PyResult<()> {
        match self {
            Self::Asgi(proto) => proto
                .bind(py)
                .get()
                .finalize_async_error_status(py, is_payload_too_large(py, err)),
            Self::Rsgi(proto) => proto.bind(py).get().finalize_async_error(py),
            Self::StreamDone { .. } => Ok(()),
            Self::Native {
                request_id,
                error_meta,
                ..
            } => {
                let flushed = match error_meta {
                    Some((method, path)) => prepare_native_error_response_logged(
                        py,
                        *request_id,
                        err,
                        method.as_ref(),
                        path.as_str(),
                    ),
                    None => prepare_native_error_response(py, *request_id, err),
                };
                flushed.submit_raw(py)
            }
        }
    }
}

/// Request coordinates attached to unhandled application exception log records.
#[derive(Default, Clone, Copy)]
pub(crate) struct AppExceptionContext<'a> {
    pub method: Option<&'a str>,
    pub path: Option<&'a str>,
    pub request_id: Option<u64>,
}

/// Log an unhandled application exception for a request slot in a `BatchSnapshot`.
#[inline]
pub(crate) fn log_snapshot_exception(
    py: Python<'_>,
    protocol_label: &str,
    err: &PyErr,
    snapshot: &BatchSnapshot,
    index: usize,
) {
    log_app_exception(
        py,
        protocol_label,
        err,
        AppExceptionContext {
            method: Some(snapshot.method(index)),
            path: Some(snapshot.path(index)),
            request_id: Some(snapshot.node(index).correlation_id),
        },
    );
}

/// Log an unhandled application exception on `vertebra.server` with a full `exc_info` tuple.
pub(crate) fn log_app_exception(
    py: Python<'_>,
    protocol_label: &str,
    err: &PyErr,
    ctx: AppExceptionContext<'_>,
) {
    let emit = || -> PyResult<()> {
        let logger = py
            .import(pyo3::intern!(py, "logging"))?
            .call_method1(pyo3::intern!(py, "getLogger"), ("vertebra.server",))?;
        let value = err.value(py);
        let tb_obj = err
            .traceback(py)
            .map_or_else(|| py.None().into_bound(py), |tb| tb.into_any());
        let kwargs = PyDict::new(py);
        kwargs.set_item(
            pyo3::intern!(py, "exc_info"),
            (err.get_type(py), value, tb_obj),
        )?;
        let extra = PyDict::new(py);
        extra.set_item(pyo3::intern!(py, "protocol"), protocol_label)?;
        if let Some(method) = ctx.method {
            extra.set_item(pyo3::intern!(py, "method"), method)?;
        }
        if let Some(path) = ctx.path {
            extra.set_item(pyo3::intern!(py, "path"), path)?;
        }
        if let Some(request_id) = ctx.request_id {
            extra.set_item(pyo3::intern!(py, "request_id"), request_id)?;
        }
        kwargs.set_item(pyo3::intern!(py, "extra"), extra)?;
        let args = match (ctx.method, ctx.path, ctx.request_id) {
            (Some(method), Some(path), Some(request_id)) => (
                "Unhandled exception in %s application (%s %s, request_id=%s): %s",
                protocol_label,
                method,
                path,
                request_id,
                value,
            )
                .into_pyobject(py)?,
            (Some(method), Some(path), None) => (
                "Unhandled exception in %s application (%s %s): %s",
                protocol_label,
                method,
                path,
                value,
            )
                .into_pyobject(py)?,
            (_, _, Some(request_id)) => (
                "Unhandled exception in %s application (request_id=%s): %s",
                protocol_label,
                request_id,
                value,
            )
                .into_pyobject(py)?,
            _ => (
                "Unhandled exception in %s application: %s",
                protocol_label,
                value,
            )
                .into_pyobject(py)?,
        };
        logger.call_method(pyo3::intern!(py, "error"), args, Some(&kwargs))?;
        Ok(())
    };
    let _ = emit();
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::PyTypeError;
    use pyo3::ffi::c_str;
    use pyo3::types::PyModule;

    use super::*;

    #[test]
    fn raw_responses_keep_their_payload_on_native_dispatch() {
        Python::attach(|py| {
            let body = Bytes::from(b"opaque".to_vec());
            let json = RawJsonResponse::from_bytes(body.clone(), 200, vec![]);
            let pack = RawMsgPackResponse::from_bytes(
                body.clone(),
                202,
                vec![(b"Content-Type".to_vec(), b"custom".to_vec())],
            );
            for (raw, status, expected) in [
                (
                    Bound::new(py, json).unwrap().into_any(),
                    201,
                    JSON_CONTENT_TYPE_COMPACT,
                ),
                (
                    Bound::new(py, pack).unwrap().into_any(),
                    202,
                    &b"\x0cContent-Type\x06\x00custom"[..],
                ),
            ] {
                assert!(matches!(
                    try_submit_native_special(py, 101, 201, &raw, None).unwrap(),
                    SpecialOutcome::NotSpecial
                ));
                let response =
                    prepare_native_flushed_response(py, 101, 201, &raw, None, None).unwrap();
                drop(raw);
                assert_eq!(response.status, status);
                assert_eq!(response.headers_raw, expected);
                assert_eq!(response.body.into_bytes(py).as_ptr(), body.as_ptr());
            }
        });
    }

    #[test]
    fn plain_struct_and_enc_hook_serialization_fastpath() {
        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
import datetime
import decimal
import uuid
import msgspec

class OrderWithStatus(msgspec.Struct, frozen=True, gc=False):
    order_id: int
    status: str
    status_code: int

class RichPayload(msgspec.Struct, frozen=True, gc=False):
    created_at: datetime.datetime
    item_id: uuid.UUID
    amount: decimal.Decimal

class StructWithIterTasks(msgspec.Struct, frozen=True, gc=False):
    name: str

    def iter_tasks(self):
        return ()

def make_order():
    return OrderWithStatus(order_id=9, status="shipped", status_code=200)

def make_rich():
    return RichPayload(
        created_at=datetime.datetime(2026, 5, 1, 12, 30, 0, tzinfo=datetime.timezone.utc),
        item_id=uuid.UUID("12345678-1234-5678-1234-567812345678"),
        amount=decimal.Decimal("19.95"),
    )

def make_iter_tasks_struct():
    return StructWithIterTasks(name="plain")

def make_unserializable():
    return object()
"#
                ),
                c_str!("test_finalize_helpers.py"),
                c_str!("test_finalize_helpers"),
            )
            .expect("compile helper module");

            let order = helper.getattr("make_order").unwrap().call0().unwrap();
            let outcome =
                try_submit_native_special(py, 101, 200, &order, None).expect("order special");
            assert!(matches!(outcome, SpecialOutcome::NotSpecial));

            let flushed_order = prepare_native_flushed_response(py, 101, 200, &order, None, None)
                .expect("order flushed");
            assert_eq!(flushed_order.request_id, 101);
            assert_eq!(flushed_order.status, 200);
            assert_eq!(
                flushed_order.headers_raw.as_ptr(),
                JSON_CONTENT_TYPE_COMPACT.as_ptr()
            );
            assert_eq!(
                crate::headers::iter_raw_headers(&flushed_order.headers_raw).collect::<Vec<_>>(),
                [(b"content-type".as_slice(), b"application/json".as_slice())]
            );
            assert_eq!(
                flushed_order.body.as_slice(py),
                br#"{"order_id":9,"status":"shipped","status_code":200}"#
            );

            let rich = helper.getattr("make_rich").unwrap().call0().unwrap();
            let rich_outcome =
                try_submit_native_special(py, 102, 200, &rich, None).expect("rich special");
            assert!(matches!(rich_outcome, SpecialOutcome::NotSpecial));

            let flushed_rich = prepare_native_flushed_response(py, 102, 200, &rich, None, None)
                .expect("rich flushed");
            let serializers = py.import("vertebra.utils.serializers").unwrap();
            let expected_rich = serializers
                .getattr("encode_json_bytes")
                .unwrap()
                .call1((&rich,))
                .unwrap();
            let expected_bytes = expected_rich.cast::<PyBytes>().unwrap().as_bytes();
            assert_eq!(flushed_rich.status, 200);
            assert_eq!(flushed_rich.headers_raw, JSON_CONTENT_TYPE_COMPACT);
            assert_eq!(flushed_rich.body.as_slice(py), expected_bytes);

            let iter_struct = helper
                .getattr("make_iter_tasks_struct")
                .unwrap()
                .call0()
                .unwrap();
            let iter_outcome =
                try_submit_native_special(py, 103, 200, &iter_struct, None).expect("iter struct");
            assert!(matches!(iter_outcome, SpecialOutcome::NotSpecial));

            let bad = helper
                .getattr("make_unserializable")
                .unwrap()
                .call0()
                .unwrap();
            let err = match prepare_native_flushed_response(py, 104, 200, &bad, None, None) {
                Ok(_) => panic!("unserializable must raise TypeError"),
                Err(err) => err,
            };
            assert!(err.is_instance_of::<PyTypeError>(py));
        });
    }

    #[test]
    fn prepare_native_error_response_logged_falls_back_for_base_exception() {
        Python::attach(|py| {
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
class CustomBaseError(BaseException):
    pass

def raise_base():
    raise CustomBaseError("halt")
"#
                ),
                c_str!("test_finalize_base_error.py"),
                c_str!("test_finalize_base_error"),
            )
            .expect("compile base error helper");

            let base_err = helper.getattr("raise_base").unwrap().call0().unwrap_err();
            let base_resp =
                prepare_native_error_response_logged(py, 205, &base_err, "GET", "/base");
            assert_eq!(base_resp.request_id, 205);
            assert_eq!(base_resp.status, 500);
            assert_eq!(base_resp.headers_raw, ERROR_500_HEADERS_RAW);
            assert_eq!(base_resp.body.as_slice(py), ERROR_500_HANDLER_BODY);
        });
    }

    #[test]
    fn native_finalizer_suppresses_fallback_error_when_special_return_already_submitted() {
        let guard = crate::transport::lock_test_bridge();
        let bridge = guard.bridge;
        let fallback_unary: Arc<std::sync::Mutex<Vec<vertebra_core::bridge::BridgeResponse>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let unary_sink = Arc::clone(&fallback_unary);
        bridge.set_response_sink(Arc::new(move |resp| {
            unary_sink.lock().unwrap().push(resp);
        }));

        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
import msgspec
import vertebra.server.dispatch.batch as _dispatch
import vertebra.server.responses.streaming as _responses
from vertebra._vertebra import STREAM_FLAG_HEADERS_SENT, STREAM_FLAG_STREAMING
from vertebra.framework.queues.background import BackgroundResponse

class FailingFastpathStruct(msgspec.Struct, frozen=True, gc=False):
    label: str

    def to_fastpath_tuple(self):
        raise ValueError("pre-submit failure")

class PostSubmitBaseError(BaseException):
    pass

def fail_bg_base():
    raise PostSubmitBaseError("post-submit boom")

def make_pre_submit_error():
    return FailingFastpathStruct(label="bad")

def make_post_submit_background():
    return BackgroundResponse(content=b"already-sent", background=fail_bg_base, status_code=202)

def make_post_submit_sync_stream():
    def _gen():
        yield b"chunk-1"
        raise PostSubmitBaseError("mid-stream boom")
    return (200, [(b"content-type", b"text/plain")], _gen())

submitted_unary = []
submitted_streams = []
expected_streams = [
    (303, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT, [(b"content-type", b"text/plain")], b""),
    (303, 200, STREAM_FLAG_STREAMING, None, b"chunk-1"),
]
_orig_submit = _dispatch.submit_response
_orig_stream = _responses.submit_stream_frame

def install_spies():
    submitted_unary.clear()
    submitted_streams.clear()
    _dispatch.submit_response = submitted_unary.append
    _responses.submit_stream_frame = lambda *args, **kwargs: submitted_streams.append(args)

def restore_spies():
    _dispatch.submit_response = _orig_submit
    _responses.submit_stream_frame = _orig_stream
"#
                ),
                c_str!("test_finalize_special_errors.py"),
                c_str!("test_finalize_special_errors"),
            )
            .expect("compile special error helper");

            helper.getattr("install_spies").unwrap().call0().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // Failure BEFORE submission must synthesize and submit one fallback error response.
                let pre_err = helper
                    .getattr("make_pre_submit_error")
                    .unwrap()
                    .call0()
                    .unwrap();
                let fin_pre = ProtocolFinalizer::Native {
                    request_id: 301,
                    default_status: 200,
                    error_meta: Some((Cow::Borrowed("GET"), "/pre-submit".to_owned())),
                    raw_header: None,
                    content_type: None,
                };
                assert!(fin_pre.on_return(py, &pre_err).unwrap().is_none());
                assert_eq!(helper.getattr("submitted_unary").unwrap().len().unwrap(), 0);
                {
                    let sent = fallback_unary.lock().unwrap();
                    assert_eq!(sent.len(), 1);
                    assert_eq!(sent[0].request_id, 301);
                    assert_eq!(sent[0].status, 500);
                }
                fallback_unary.lock().unwrap().clear();

                // Failure AFTER BackgroundResponse submission must NOT submit a second 500 response.
                let post_bg = helper
                    .getattr("make_post_submit_background")
                    .unwrap()
                    .call0()
                    .unwrap();
                let fin_bg = ProtocolFinalizer::Native {
                    request_id: 302,
                    default_status: 200,
                    error_meta: Some((Cow::Borrowed("POST"), "/post-bg".to_owned())),
                    raw_header: None,
                    content_type: None,
                };
                assert!(fin_bg.on_return(py, &post_bg).unwrap().is_none());
                assert!(
                    fallback_unary.lock().unwrap().is_empty(),
                    "must not synthesize duplicate 500 after special response was submitted"
                );
                let py_unary = helper.getattr("submitted_unary").unwrap();
                assert_eq!(py_unary.len().unwrap(), 1);
                let bg_resp = py_unary.get_item(0).unwrap();
                assert_eq!(
                    bg_resp
                        .getattr("request_id")
                        .unwrap()
                        .extract::<u64>()
                        .unwrap(),
                    302
                );
                assert_eq!(
                    bg_resp.getattr("status").unwrap().extract::<u16>().unwrap(),
                    202
                );
                assert_eq!(
                    bg_resp
                        .getattr("body")
                        .unwrap()
                        .extract::<Vec<u8>>()
                        .unwrap(),
                    b"already-sent"
                );

                // Failure AFTER sync stream headers went out must NOT submit a unary 500 response.
                let post_stream = helper
                    .getattr("make_post_submit_sync_stream")
                    .unwrap()
                    .call0()
                    .unwrap();
                let fin_stream = ProtocolFinalizer::Native {
                    request_id: 303,
                    default_status: 200,
                    error_meta: Some((Cow::Borrowed("GET"), "/post-stream".to_owned())),
                    raw_header: None,
                    content_type: None,
                };
                assert!(fin_stream.on_return(py, &post_stream).unwrap().is_none());
                assert!(
                    fallback_unary.lock().unwrap().is_empty(),
                    "must not synthesize unary 500 after stream headers were sent"
                );
                let frames = helper.getattr("submitted_streams").unwrap();
                let expected = helper.getattr("expected_streams").unwrap();
                assert!(frames.eq(&expected).unwrap(), "unexpected frames: {frames}");
            }));
            helper.getattr("restore_spies").unwrap().call0().unwrap();
            if let Err(payload) = result {
                std::panic::resume_unwind(payload);
            }
        });
    }

    #[test]
    fn prepare_native_flushed_response_applies_raw_header_and_content_type() {
        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
import types

TEXT_HEADER = b"\x0ccontent-type\x19\x00text/plain; charset=utf-8"
JSON_HEADER = b"\x0ccontent-type\x10\x00application/json"
MSGPACK_HEADER = b"\x0ccontent-type\x15\x00application/x-msgpack"

def _encode_text(val, encoders):
    assert encoders is None
    if not val:
        return b""
    raise ValueError("unrenderable text payload")

def _encode_msgpack(val, encoders):
    assert encoders is None
    return b"MP:" + str(val).encode("utf-8")

CT_TEXT = types.SimpleNamespace(encode=_encode_text, encoded_header=TEXT_HEADER)
CT_JSON = types.SimpleNamespace(encode=None, encoded_header=JSON_HEADER)
CT_MSGPACK = types.SimpleNamespace(encode=_encode_msgpack, encoded_header=MSGPACK_HEADER)

def make_bytearray():
    return bytearray(b"ba-body")

def make_memoryview():
    return memoryview(b"mv-body")
"#
                ),
                c_str!("test_finalize_content_type.py"),
                c_str!("test_finalize_content_type"),
            )
            .expect("compile content_type helper");

            let text_hdr_obj = helper.getattr("TEXT_HEADER").unwrap();
            let text_hdr = text_hdr_obj.cast::<PyBytes>().unwrap();
            let json_hdr = helper
                .getattr("JSON_HEADER")
                .unwrap()
                .cast::<PyBytes>()
                .unwrap()
                .as_bytes()
                .to_vec();
            let msgpack_hdr = helper
                .getattr("MSGPACK_HEADER")
                .unwrap()
                .cast::<PyBytes>()
                .unwrap()
                .as_bytes()
                .to_vec();
            let ct_text = helper.getattr("CT_TEXT").unwrap();
            let ct_json = helper.getattr("CT_JSON").unwrap();
            let ct_msgpack = helper.getattr("CT_MSGPACK").unwrap();

            let raw_str = PyString::new(py, "hello");
            let flushed_str = prepare_native_flushed_response(
                py,
                401,
                200,
                raw_str.as_any(),
                Some(text_hdr),
                Some(&ct_text),
            )
            .expect("str flushed");
            assert_eq!(flushed_str.headers_raw, text_hdr.as_bytes());
            assert_eq!(flushed_str.body.as_slice(py), b"hello");

            let raw_bytes = PyBytes::new(py, b"raw-bytes");
            let flushed_bytes = prepare_native_flushed_response(
                py,
                402,
                200,
                raw_bytes.as_any(),
                Some(text_hdr),
                Some(&ct_text),
            )
            .expect("bytes flushed");
            assert_eq!(flushed_bytes.headers_raw, text_hdr.as_bytes());
            assert_eq!(flushed_bytes.body.as_slice(py), b"raw-bytes");

            let raw_ba = helper.getattr("make_bytearray").unwrap().call0().unwrap();
            let flushed_ba = prepare_native_flushed_response(
                py,
                403,
                200,
                &raw_ba,
                Some(text_hdr),
                Some(&ct_text),
            )
            .expect("bytearray flushed");
            assert_eq!(flushed_ba.headers_raw, text_hdr.as_bytes());
            assert_eq!(flushed_ba.body.as_slice(py), b"ba-body");

            let raw_mv = helper.getattr("make_memoryview").unwrap().call0().unwrap();
            let flushed_mv = prepare_native_flushed_response(
                py,
                404,
                200,
                &raw_mv,
                Some(text_hdr),
                Some(&ct_text),
            )
            .expect("memoryview flushed");
            assert_eq!(flushed_mv.headers_raw, text_hdr.as_bytes());
            assert_eq!(flushed_mv.body.as_slice(py), b"mv-body");

            let resp_headers = PyList::new(
                py,
                [PyTuple::new(
                    py,
                    [
                        PyString::new(py, "content-type"),
                        PyString::new(py, "text/html"),
                    ],
                )
                .unwrap()],
            )
            .unwrap();
            let resp_obj = py
                .get_type::<Response>()
                .call1((201u16, PyBytes::new(py, b"custom"), resp_headers))
                .expect("Response instance");
            let flushed_resp = prepare_native_flushed_response(
                py,
                405,
                200,
                &resp_obj,
                Some(text_hdr),
                Some(&ct_text),
            )
            .expect("Response flushed");
            assert_eq!(flushed_resp.status, 201);
            assert_eq!(
                flushed_resp.headers_raw,
                encode_headers_compact(&[("content-type", "text/html")])
            );
            assert_eq!(flushed_resp.body.as_slice(py), b"custom");

            let py_none = py.None();
            let none_bound = py_none.bind(py);
            let flushed_none_text = prepare_native_flushed_response(
                py,
                406,
                200,
                none_bound,
                Some(text_hdr),
                Some(&ct_text),
            )
            .expect("None on text route");
            assert_eq!(flushed_none_text.headers_raw, text_hdr.as_bytes());
            assert_eq!(flushed_none_text.body.as_slice(py), b"");

            let flushed_none_json = prepare_native_flushed_response(
                py,
                407,
                200,
                none_bound,
                Some(text_hdr),
                Some(&ct_json),
            )
            .expect("None on JSON route");
            assert_eq!(flushed_none_json.headers_raw, json_hdr);
            assert_eq!(flushed_none_json.body.as_slice(py), b"null");

            let payload = PyDict::new(py);
            payload.set_item("k", 1).unwrap();
            let flushed_msgpack = prepare_native_flushed_response(
                py,
                408,
                200,
                payload.as_any(),
                Some(text_hdr),
                Some(&ct_msgpack),
            )
            .expect("msgpack route");
            assert_eq!(flushed_msgpack.headers_raw, msgpack_hdr);
            assert_eq!(flushed_msgpack.body.as_slice(py), b"MP:{'k': 1}");

            let err = match prepare_native_flushed_response(
                py,
                409,
                200,
                payload.as_any(),
                Some(text_hdr),
                Some(&ct_text),
            ) {
                Ok(_) => panic!("truthy non-raw payload on text/plain must raise"),
                Err(err) => err,
            };
            assert!(err.is_instance_of::<pyo3::exceptions::PyValueError>(py));
        });
    }

    #[test]
    fn topic_subscription_is_submitted_directly_before_attribute_probes() {
        let guard = crate::transport::lock_test_bridge();
        let bridge = guard.bridge;
        let captured: Arc<std::sync::Mutex<Vec<vertebra_core::bridge::ResponseStreamFrame>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink_buf = Arc::clone(&captured);
        bridge.set_stream_sink(Arc::new(move |frame| {
            sink_buf.lock().unwrap().push(frame);
            vertebra_core::bridge::StreamDelivery::Accepted
        }));

        Python::attach(|py| {
            let sub = py
                .get_type::<crate::sse::TopicSubscription>()
                .call1(("events",))
                .expect("TopicSubscription");
            let outcome = try_submit_native_special(py, 501, 202, &sub, None)
                .expect("submit TopicSubscription");
            assert!(matches!(outcome, SpecialOutcome::SubmittedInline));
            let frames = captured.lock().unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].request_id, 501);
            assert_eq!(frames[0].status, 202);
            assert_ne!(frames[0].flags & vertebra_core::ipc::FLAG_SSE_ATTACH, 0);
        });
    }

    #[test]
    fn drive_native_batch_validates_tuple_lengths_and_forwards_raw_header_and_content_type() {
        let guard = crate::transport::lock_test_bridge();
        let bridge = guard.bridge;
        let captured: Arc<std::sync::Mutex<Vec<vertebra_core::bridge::BridgeResponse>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink_buf = Arc::clone(&captured);
        bridge.set_response_sink(Arc::new(move |resp| {
            sink_buf.lock().unwrap().push(resp);
        }));

        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
import types

TEXT_HEADER = b"\x0ccontent-type\x19\x00text/plain; charset=utf-8"

def _encode_text(val, encoders):
    return b"" if not val else str(val).encode("utf-8")

CT_TEXT = types.SimpleNamespace(encode=_encode_text, encoded_header=TEXT_HEADER)

async def ret_str():
    return "ok"

async def ret_none():
    return None

def make_too_short():
    return [(1,)]

def make_too_long():
    return [(1, None, 200, None, None, None, "extra")]

def make_bad_raw_header():
    return [(1, None, 200, None, "not-bytes")]

def make_valid_items():
    return [
        (601, ret_str()),
        (602, ret_str(), 201),
        (603, ret_str(), 200, None),
        (604, ret_str(), 200, None, None),
        (605, ret_str(), 200, None, TEXT_HEADER),
        (606, ret_none(), 200, None, TEXT_HEADER, CT_TEXT),
    ]
"#
                ),
                c_str!("test_drive_native_tuples.py"),
                c_str!("test_drive_native_tuples"),
            )
            .expect("compile tuple helper");

            for bad_fn in ["make_too_short", "make_too_long", "make_bad_raw_header"] {
                let items = helper.getattr(bad_fn).unwrap().call0().unwrap();
                let err = super::super::batch::drive_native_batch(py, &items, None, false)
                    .expect_err("invalid tuple must raise TypeError");
                assert!(
                    err.is_instance_of::<PyTypeError>(py),
                    "{bad_fn} must raise TypeError"
                );
            }

            let items = helper.getattr("make_valid_items").unwrap().call0().unwrap();
            let completed = super::super::batch::drive_native_batch(py, &items, None, false)
                .expect("valid batch");
            assert_eq!(completed, 6);

            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 6);
            assert_eq!(sent[0].request_id, 601);
            assert_eq!(sent[0].status, 200);
            assert!(sent[0].headers_raw.is_empty());
            assert_eq!(sent[1].request_id, 602);
            assert_eq!(sent[1].status, 201);
            assert_eq!(sent[3].request_id, 604);
            assert!(sent[3].headers_raw.is_empty());
            assert_eq!(sent[4].request_id, 605);
            assert_eq!(
                sent[4].headers_raw.as_ref(),
                b"\x0ccontent-type\x19\x00text/plain; charset=utf-8"
            );
            assert_eq!(sent[5].request_id, 606);
            assert_eq!(
                sent[5].headers_raw.as_ref(),
                b"\x0ccontent-type\x19\x00text/plain; charset=utf-8"
            );
            assert_eq!(sent[5].body.as_ref(), b"");
        });
    }

    #[test]
    fn drive_native_batch_accepts_generator_without_len() {
        let guard = crate::transport::lock_test_bridge();
        let bridge = guard.bridge;
        let captured: Arc<std::sync::Mutex<Vec<vertebra_core::bridge::BridgeResponse>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink_buf = Arc::clone(&captured);
        bridge.set_response_sink(Arc::new(move |resp| {
            sink_buf.lock().unwrap().push(resp);
        }));

        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
async def ret_val(x):
    return x

def make_generator():
    return ((700 + i, ret_val(f"v{i}")) for i in range(3))
"#
                ),
                c_str!("test_drive_native_gen.py"),
                c_str!("test_drive_native_gen"),
            )
            .expect("compile generator helper");

            let items = helper.getattr("make_generator").unwrap().call0().unwrap();
            let completed = super::super::batch::drive_native_batch(py, &items, None, false)
                .expect("generator batch");
            assert_eq!(completed, 3);

            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 3);
            assert_eq!(
                (sent[0].request_id, sent[0].status, sent[0].body.as_ref()),
                (700, 200, b"v0".as_slice())
            );
            assert_eq!(
                (sent[1].request_id, sent[1].status, sent[1].body.as_ref()),
                (701, 200, b"v1".as_slice())
            );
            assert_eq!(
                (sent[2].request_id, sent[2].status, sent[2].body.as_ref()),
                (702, 200, b"v2".as_slice())
            );
        });
    }

    #[test]
    fn protocol_finalizer_into_stream_done_preserves_request_context_and_logs() {
        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
import logging

class CaptureHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)
"#
                ),
                c_str!("test_stream_done_log.py"),
                c_str!("test_stream_done_log"),
            )
            .expect("compile log capture helper");

            let logging = py.import("logging").expect("logging");
            let logger = logging
                .call_method1("getLogger", ("vertebra.server",))
                .expect("logger");
            let handler = helper
                .getattr("CaptureHandler")
                .unwrap()
                .call0()
                .expect("handler");
            logger.call_method1("addHandler", (&handler,)).unwrap();

            let res = (|| -> PyResult<()> {
                let native_with_meta = ProtocolFinalizer::Native {
                    request_id: 707,
                    default_status: 200,
                    error_meta: Some((Cow::Borrowed("POST"), "/stream".to_owned())),
                    raw_header: None,
                    content_type: None,
                };
                let stream_done = native_with_meta.into_stream_done(py);
                assert!(matches!(
                    stream_done,
                    ProtocolFinalizer::StreamDone {
                        request_id: Some(707),
                        method: Some(ref m),
                        path: Some(ref p),
                    } if m == "POST" && p == "/stream"
                ));

                let err = pyo3::exceptions::PyRuntimeError::new_err("stream boom");
                stream_done.log_error(py, "ResponseStream", &err);

                let records = handler.getattr("records")?;
                let mut matched = Vec::new();
                for item in records.try_iter()? {
                    let rec = item?;
                    if rec
                        .getattr("request_id")
                        .ok()
                        .and_then(|v| v.extract::<u64>().ok())
                        == Some(707)
                    {
                        matched.push(rec);
                    }
                }
                assert_eq!(matched.len(), 1);
                let rec = &matched[0];
                let msg = rec.call_method0("getMessage")?.extract::<String>()?;
                assert!(msg.contains("ResponseStream"));
                assert!(msg.contains("POST /stream"));
                assert!(msg.contains("request_id=707"));
                assert!(msg.contains("stream boom"));
                assert_eq!(
                    rec.getattr("protocol")?.extract::<String>()?,
                    "ResponseStream"
                );
                assert_eq!(rec.getattr("method")?.extract::<String>()?, "POST");
                assert_eq!(rec.getattr("path")?.extract::<String>()?, "/stream");
                assert_eq!(rec.getattr("request_id")?.extract::<u64>()?, 707);

                let native_no_meta = ProtocolFinalizer::Native {
                    request_id: 708,
                    default_status: 200,
                    error_meta: None,
                    raw_header: None,
                    content_type: None,
                };
                assert!(matches!(
                    native_no_meta.into_stream_done(py),
                    ProtocolFinalizer::StreamDone {
                        request_id: Some(708),
                        method: None,
                        path: None,
                    }
                ));
                Ok(())
            })();

            let _ = logger.call_method1("removeHandler", (&handler,));
            res.expect("stream_done log verification");
        });
    }

    #[test]
    fn prepared_raw_body_pystring_and_static_errors_and_json_header_avoid_copies() {
        Python::attach(|py| {
            let json_hdr = PyBytes::new(py, JSON_CONTENT_TYPE_COMPACT);
            let py_s = PyString::new(py, "hello-zero-copy");
            let flushed =
                prepare_native_flushed_response(py, 801, 200, py_s.as_any(), Some(&json_hdr), None)
                    .expect("str flushed");
            assert!(matches!(flushed.body, PreparedRawBody::PyString(_)));
            assert_eq!(
                flushed.headers_raw.as_ptr(),
                JSON_CONTENT_TYPE_COMPACT.as_ptr()
            );
            assert_eq!(flushed.body.as_slice(py), b"hello-zero-copy");
            assert_eq!(flushed.body.into_bytes(py).as_ref(), b"hello-zero-copy");

            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
class PermissionDeniedError(Exception):
    pass

def raise_perm():
    raise PermissionDeniedError("no")

def raise_generic():
    raise RuntimeError("boom")

def make_surrogate():
    return "\ud800"
"#
                ),
                c_str!("test_finalize_static.py"),
                c_str!("test_finalize_static"),
            )
            .expect("compile static helper");

            let bad_str = helper.getattr("make_surrogate").unwrap().call0().unwrap();
            assert!(
                prepare_native_flushed_response(py, 802, 200, &bad_str, None, None).is_err(),
                "lone surrogate string must fail UTF-8 validation"
            );

            let perm_err = helper.getattr("raise_perm").unwrap().call0().unwrap_err();
            let resp_403 = prepare_native_error_response(py, 803, &perm_err);
            assert_eq!(resp_403.status, 403);
            assert!(matches!(resp_403.body, PreparedRawBody::Shared(_)));
            assert_eq!(resp_403.body.as_slice(py), ERROR_403_BODY);

            let gen_err = helper
                .getattr("raise_generic")
                .unwrap()
                .call0()
                .unwrap_err();
            let resp_500 = prepare_native_error_response(py, 804, &gen_err);
            assert_eq!(resp_500.status, 500);
            assert!(matches!(resp_500.body, PreparedRawBody::Shared(_)));
            assert_eq!(resp_500.body.as_slice(py), ERROR_500_HANDLER_BODY);
        });
    }

    #[test]
    fn thread_local_json_encoder_and_non_special_struct_cache_concurrent() {
        let (order_cls, item_cls) = Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            let helper = PyModule::from_code(
                py,
                c_str!(
                    r#"
import msgspec

class ConcurrentOrder(msgspec.Struct, frozen=True, gc=False):
    id: int
    tag: str

class ConcurrentItem(msgspec.Struct, frozen=True, gc=False):
    sku: str
    qty: int
"#
                ),
                c_str!("test_finalize_concurrent.py"),
                c_str!("test_finalize_concurrent"),
            )
            .expect("compile concurrent helper");
            (
                helper.getattr("ConcurrentOrder").unwrap().unbind(),
                helper.getattr("ConcurrentItem").unwrap().unbind(),
            )
        });

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let t1 = std::thread::spawn(move || {
            b1.wait();
            Python::attach(|py| {
                let cls = order_cls.bind(py);
                for i in 0..32usize {
                    let obj = cls.call1((i, "alpha")).unwrap();
                    let outcome = try_submit_native_special(py, i as u64, 200, &obj, None).unwrap();
                    assert!(matches!(outcome, SpecialOutcome::NotSpecial));
                    // SAFETY: `py` is attached and `obj` is a valid live `PyObject*`.
                    let ptr = unsafe { ffi::Py_TYPE(obj.as_ptr()) } as usize;
                    assert!(is_cached_non_special_type(py, ptr));
                    let flushed =
                        prepare_native_flushed_response(py, i as u64, 200, &obj, None, None)
                            .unwrap();
                    assert_eq!(
                        flushed.body.as_slice(py),
                        format!(r#"{{"id":{i},"tag":"alpha"}}"#).as_bytes()
                    );
                }
            });
        });

        let b2 = Arc::clone(&barrier);
        let t2 = std::thread::spawn(move || {
            b2.wait();
            Python::attach(|py| {
                let cls = item_cls.bind(py);
                for i in 0..32usize {
                    let obj = cls.call1(("sku-x", i)).unwrap();
                    let outcome =
                        try_submit_native_special(py, (100 + i) as u64, 200, &obj, None).unwrap();
                    assert!(matches!(outcome, SpecialOutcome::NotSpecial));
                    let flushed = prepare_native_flushed_response(
                        py,
                        (100 + i) as u64,
                        200,
                        &obj,
                        None,
                        None,
                    )
                    .unwrap();
                    assert_eq!(
                        flushed.body.as_slice(py),
                        format!(r#"{{"sku":"sku-x","qty":{i}}}"#).as_bytes()
                    );
                }
            });
        });

        t1.join().unwrap();
        t2.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn memoryview_over_named_arrow_cursor_produces_shared_shm_body() {
        let payload = b"VTBARROW-direct-memoryview-payload-0123456789";
        let frame_len = vertebra_db::arrow_shm::ShmArrowFrameHeader::SIZE + payload.len();
        let path = format!("/tmp/vtb-fin-mv-{}", std::process::id());
        let _ = vertebra_core::shm::shm_unlink_named(&path);
        let mut region = vertebra_core::shm::ShmRegion::create_file_backed(&path, frame_len)
            .expect("create_file_backed");
        let hdr = vertebra_db::arrow_shm::ShmArrowFrameHeader {
            magic: *vertebra_db::arrow_shm::SHM_ARROW_MAGIC,
            byte_len: payload.len() as u64,
        }
        .to_bytes();
        // SAFETY: `region` is exclusively owned during test setup.
        unsafe {
            let s = region.as_mut_slice();
            s[..vertebra_db::arrow_shm::ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr);
            s[vertebra_db::arrow_shm::ShmArrowFrameHeader::SIZE..frame_len]
                .copy_from_slice(payload);
        }
        let region_arc = Arc::new(region);
        Python::attach(|py| {
            let cursor = Py::new(
                py,
                crate::db::ArrowCursor::from_shm_region(path.clone(), payload.len(), 1, region_arc),
            )
            .unwrap();
            let mv = PyMemoryView::from(cursor.bind(py)).unwrap();
            let flushed = try_prepare_common_native_response(py, 42, 200, mv.as_any(), None, None)
                .expect("PyMemoryView must hit fast path")
                .unwrap();
            let handoff = flushed
                .body
                .arrow_shm_handoff()
                .expect("non-empty memoryview over named ArrowCursor must emit SharedShm");
            assert_eq!(handoff.shm_name, path);
            assert_eq!(
                handoff.payload_offset,
                vertebra_db::arrow_shm::ShmArrowFrameHeader::SIZE as u64
            );
            assert_eq!(handoff.payload_len, payload.len() as u64);

            let empty_sub = mv.get_item(pyo3::types::PySlice::new(py, 0, 0, 1)).unwrap();
            let empty_flushed =
                try_prepare_common_native_response(py, 43, 200, &empty_sub, None, None)
                    .expect("empty PyMemoryView must hit fast path")
                    .unwrap();
            assert!(empty_flushed.body.arrow_shm_handoff().is_none());
        });
    }
}
