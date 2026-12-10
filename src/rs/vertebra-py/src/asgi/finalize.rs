//! Response finalization, native return conversion, and unhandled exception logging.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PyModule, PyString,
    PyTuple, PyType,
};

use vertebra_core::transport::encode_headers_compact;

use crate::response::Response;
use crate::transport::{ResponseSubmitter, with_buffer_slice};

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
    Owned(Vec<u8>),
}

impl PreparedRawBody {
    #[inline]
    pub(crate) fn as_slice<'a>(&'a self, py: Python<'a>) -> &'a [u8] {
        match self {
            Self::Empty => b"",
            Self::PyBytes(b) => b.bind(py).as_bytes(),
            Self::Owned(v) => v.as_slice(),
        }
    }
}

pub(crate) struct FlushedProtocolResponse {
    pub(crate) request_id: u64,
    pub(crate) status: u16,
    pub(crate) headers_raw: Vec<u8>,
    pub(crate) body: PreparedRawBody,
}

pub(crate) const JSON_CONTENT_TYPE_COMPACT: &[u8] = b"\x0ccontent-type\x10\x00application/json";
pub(crate) const ERROR_403_BODY: &[u8] = b"forbidden";
pub(crate) const ERROR_500_HANDLER_BODY: &[u8] = b"internal server error";

static ENCODE_JSON_BYTES_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static DISPATCH_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
static RESPONSES_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();
static IS_DATACLASS_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_STRUCT_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static FORMAT_DEFAULT_NATIVE_ERROR_FN: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

#[pyclass(name = "_TrackedSubmit", frozen, immutable_type)]
struct TrackedSubmit {
    inner: Py<PyAny>,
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
        let res = self.inner.bind(py).call(args, kwargs)?;
        self.submitted.store(true, Ordering::Release);
        Ok(res.unbind())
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

fn try_submit_native_special_checked<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
) -> Result<SpecialOutcome<'py>, SpecialSubmitError> {
    if raw.is_none()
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
    {
        return Ok(SpecialOutcome::NotSpecial);
    }
    if let Ok(stream) = raw.cast::<crate::grpc::GrpcResponseStream>() {
        stream
            .get()
            .finish_unfinished(py)
            .map_err(SpecialSubmitError::AfterSubmit)?;
        return Ok(SpecialOutcome::SubmittedInline);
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
    let candidate = if is_struct {
        let raw_type = raw.get_type();
        raw_type
            .hasattr(pyo3::intern!(py, "to_fastpath_tuple"))
            .map_err(SpecialSubmitError::BeforeSubmit)?
            || raw_type
                .hasattr(pyo3::intern!(py, "iter_tasks"))
                .map_err(SpecialSubmitError::BeforeSubmit)?
    } else {
        raw.is_instance_of::<PyTuple>()
            || raw
                .hasattr(pyo3::intern!(py, "__aiter__"))
                .map_err(SpecialSubmitError::BeforeSubmit)?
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
                .import(pyo3::intern!(py, "vertebra.server._dispatch"))?
                .unbind())
        })
        .map_err(SpecialSubmitError::BeforeSubmit)?
        .bind(py);
    let is_bg = dispatch_mod
        .getattr(pyo3::intern!(py, "_is_background_response"))
        .and_then(|f| f.call1((raw,)))
        .and_then(|v| v.is_truthy())
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    if !is_bg {
        let direct_types = dispatch_mod
            .getattr(pyo3::intern!(py, "_DIRECT_SUBMIT_TYPES"))
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        let is_direct = raw
            .is_instance(&direct_types)
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        if !is_direct {
            if is_struct {
                if !raw
                    .get_type()
                    .hasattr(pyo3::intern!(py, "to_fastpath_tuple"))
                    .map_err(SpecialSubmitError::BeforeSubmit)?
                {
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
                    return Ok(SpecialOutcome::NotSpecial);
                }
            }
        }
    }

    let submitted = Arc::new(AtomicBool::new(false));
    let submit_fn = dispatch_mod
        .getattr(pyo3::intern!(py, "submit_response"))
        .map_err(SpecialSubmitError::BeforeSubmit)?;
    let tracked_submit = Py::new(
        py,
        TrackedSubmit {
            inner: submit_fn.unbind(),
            submitted: Arc::clone(&submitted),
        },
    )
    .map_err(SpecialSubmitError::BeforeSubmit)?;

    let is_direct_async_stream = raw.hasattr(pyo3::intern!(py, "__aiter__")).unwrap_or(false)
        || raw.cast::<PyTuple>().ok().is_some_and(|t| {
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
        let responses_mod = RESPONSES_MODULE
            .get_or_try_init(py, || -> PyResult<Py<PyModule>> {
                Ok(py
                    .import(pyo3::intern!(py, "vertebra.server._responses"))?
                    .unbind())
            })
            .map_err(SpecialSubmitError::BeforeSubmit)?
            .bind(py);
        let stream_fn = responses_mod
            .getattr(pyo3::intern!(py, "submit_stream_frame"))
            .map_err(SpecialSubmitError::BeforeSubmit)?;
        let tracked_stream = Py::new(
            py,
            TrackedSubmit {
                inner: stream_fn.unbind(),
                submitted: Arc::clone(&submitted),
            },
        )
        .map_err(SpecialSubmitError::BeforeSubmit)?;
        kwargs
            .set_item(pyo3::intern!(py, "stream_submitter"), tracked_stream)
            .map_err(SpecialSubmitError::BeforeSubmit)?;
    }

    let dispatch_special_fn = dispatch_mod
        .getattr(pyo3::intern!(py, "_dispatch_special_return"))
        .map_err(SpecialSubmitError::BeforeSubmit)?;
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

pub(super) fn try_submit_native_special<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
) -> PyResult<SpecialOutcome<'py>> {
    match try_submit_native_special_checked(py, request_id, default_status, raw) {
        Ok(outcome) => Ok(outcome),
        Err(SpecialSubmitError::BeforeSubmit(err)) => Err(err),
        Err(SpecialSubmitError::AfterSubmit(err)) => {
            log_app_exception(
                py,
                "Native",
                &err,
                AppExceptionContext {
                    request_id: Some(request_id),
                    ..AppExceptionContext::default()
                },
            );
            Ok(SpecialOutcome::SubmittedInline)
        }
    }
}

pub(super) fn prepare_native_flushed_response(
    py: Python<'_>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'_, PyAny>,
) -> PyResult<FlushedProtocolResponse> {
    if let Ok(py_b) = raw.cast::<PyBytes>() {
        return Ok(FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw: Vec::new(),
            body: PreparedRawBody::PyBytes(py_b.clone().unbind()),
        });
    }
    if let Ok(py_s) = raw.cast::<PyString>() {
        return Ok(FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw: Vec::new(),
            body: PreparedRawBody::Owned(py_s.to_str()?.as_bytes().to_vec()),
        });
    }
    if let Ok(resp) = raw.cast::<Response>() {
        let r = resp.borrow();
        let resolved_id = if r.request_id == 0 {
            request_id
        } else {
            r.request_id
        };
        let headers_raw = encode_headers_compact(&r.headers);
        return Ok(FlushedProtocolResponse {
            request_id: resolved_id,
            status: r.status,
            headers_raw,
            body: PreparedRawBody::Owned(r.body.to_vec()),
        });
    }
    if raw.is_instance_of::<pyo3::types::PyByteArray>()
        || raw.is_instance_of::<pyo3::types::PyMemoryView>()
    {
        let owned = with_buffer_slice(py, raw, |s| Ok(s.to_vec()))?;
        return Ok(FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw: Vec::new(),
            body: PreparedRawBody::Owned(owned),
        });
    }
    let encode_fn = ENCODE_JSON_BYTES_FN.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        let json_mod = py.import(pyo3::intern!(py, "vertebra.utils.serializers._json"))?;
        let serializer = json_mod
            .getattr(pyo3::intern!(py, "JSONSerializer"))?
            .call_method0(pyo3::intern!(py, "default"))?;
        Ok(serializer
            .getattr(pyo3::intern!(py, "_encoder"))?
            .getattr(pyo3::intern!(py, "encode"))?
            .unbind())
    })?;
    let encoded_any = encode_fn.bind(py).call1((raw,))?;
    if let Ok(py_b) = encoded_any.cast::<PyBytes>() {
        return Ok(FlushedProtocolResponse {
            request_id,
            status: default_status,
            headers_raw: JSON_CONTENT_TYPE_COMPACT.to_vec(),
            body: PreparedRawBody::PyBytes(py_b.clone().unbind()),
        });
    }
    let extracted = with_buffer_slice(py, &encoded_any, |s| Ok(s.to_vec()))?;
    Ok(FlushedProtocolResponse {
        request_id,
        status: default_status,
        headers_raw: JSON_CONTENT_TYPE_COMPACT.to_vec(),
        body: PreparedRawBody::Owned(extracted),
    })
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
        FlushedProtocolResponse {
            request_id,
            status: 403,
            headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
            body: PreparedRawBody::Owned(ERROR_403_BODY.to_vec()),
        }
    } else {
        FlushedProtocolResponse {
            request_id,
            status: 500,
            headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
            body: PreparedRawBody::Owned(ERROR_500_HANDLER_BODY.to_vec()),
        }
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
                        py.import(pyo3::intern!(py, "vertebra.server._responses"))?;
                    Ok(mod_responses
                        .getattr(pyo3::intern!(py, "_format_default_native_error"))?
                        .unbind())
                })?;
            let res = helper_fn
                .bind(py)
                .call1((err.value(py), request_id, method, path))?;
            if let Ok(resp) = res.cast::<Response>() {
                let r = resp.borrow();
                let resolved_id = if r.request_id == 0 {
                    request_id
                } else {
                    r.request_id
                };
                let headers_raw = encode_headers_compact(&r.headers);
                return Ok(Some(FlushedProtocolResponse {
                    request_id: resolved_id,
                    status: r.status,
                    headers_raw,
                    body: PreparedRawBody::Owned(r.body.to_vec()),
                }));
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
        error_meta: Option<(&'static str, String)>,
    },
    StreamDone,
}

impl ProtocolFinalizer {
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
            Self::StreamDone => Ok(None),
            Self::Native {
                request_id,
                default_status,
                error_meta,
            } => {
                let special = match try_submit_native_special_checked(
                    py,
                    *request_id,
                    *default_status,
                    ret_val,
                ) {
                    Ok(outcome) => outcome,
                    Err(SpecialSubmitError::AfterSubmit(err)) => {
                        let (method, path) = error_meta
                            .as_ref()
                            .map_or((None, None), |(m, p)| (Some(*m), Some(p.as_str())));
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
                                method,
                                path.as_str(),
                            );
                            ResponseSubmitter::submit_raw_inner(
                                py,
                                flushed.request_id,
                                flushed.status,
                                &flushed.headers_raw,
                                flushed.body.as_slice(py),
                            )?;
                            return Ok(None);
                        }
                        return Err(err);
                    }
                };
                match special {
                    SpecialOutcome::SubmittedInline => return Ok(None),
                    SpecialOutcome::StreamCoro(coro) => return Ok(Some(coro.unbind())),
                    SpecialOutcome::NotSpecial => {}
                }
                let flushed = match prepare_native_flushed_response(
                    py,
                    *request_id,
                    *default_status,
                    ret_val,
                ) {
                    Ok(flushed) => flushed,
                    Err(err) => {
                        if let Some((method, path)) = error_meta {
                            prepare_native_error_response_logged(
                                py,
                                *request_id,
                                &err,
                                method,
                                path.as_str(),
                            )
                        } else {
                            return Err(err);
                        }
                    }
                };
                ResponseSubmitter::submit_raw_inner(
                    py,
                    flushed.request_id,
                    flushed.status,
                    &flushed.headers_raw,
                    flushed.body.as_slice(py),
                )?;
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
            Self::StreamDone => AppExceptionContext::default(),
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
            Self::StreamDone => Ok(()),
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
                        method,
                        path.as_str(),
                    ),
                    None => prepare_native_error_response(py, *request_id, err),
                };
                ResponseSubmitter::submit_raw_inner(
                    py,
                    flushed.request_id,
                    flushed.status,
                    &flushed.headers_raw,
                    flushed.body.as_slice(py),
                )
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
            let outcome = try_submit_native_special(py, 101, 200, &order).expect("order special");
            assert!(matches!(outcome, SpecialOutcome::NotSpecial));

            let flushed_order =
                prepare_native_flushed_response(py, 101, 200, &order).expect("order flushed");
            assert_eq!(flushed_order.request_id, 101);
            assert_eq!(flushed_order.status, 200);
            assert_eq!(flushed_order.headers_raw, JSON_CONTENT_TYPE_COMPACT);
            assert_eq!(
                flushed_order.body.as_slice(py),
                br#"{"order_id":9,"status":"shipped","status_code":200}"#
            );

            let rich = helper.getattr("make_rich").unwrap().call0().unwrap();
            let rich_outcome =
                try_submit_native_special(py, 102, 200, &rich).expect("rich special");
            assert!(matches!(rich_outcome, SpecialOutcome::NotSpecial));

            let flushed_rich =
                prepare_native_flushed_response(py, 102, 200, &rich).expect("rich flushed");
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
                try_submit_native_special(py, 103, 200, &iter_struct).expect("iter struct");
            assert!(matches!(iter_outcome, SpecialOutcome::NotSpecial));

            let bad = helper
                .getattr("make_unserializable")
                .unwrap()
                .call0()
                .unwrap();
            let err = match prepare_native_flushed_response(py, 104, 200, &bad) {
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
import vertebra.server._dispatch as _dispatch
import vertebra.server._responses as _responses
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
                    error_meta: Some(("GET", "/pre-submit".to_owned())),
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
                    error_meta: Some(("POST", "/post-bg".to_owned())),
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
                    error_meta: Some(("GET", "/post-stream".to_owned())),
                };
                assert!(fin_stream.on_return(py, &post_stream).unwrap().is_none());
                assert!(
                    fallback_unary.lock().unwrap().is_empty(),
                    "must not synthesize unary 500 after stream headers were sent"
                );
                let py_streams = helper.getattr("submitted_streams").unwrap();
                assert_eq!(py_streams.len().unwrap(), 2);
                let first_frame = py_streams.get_item(0).unwrap();
                assert_eq!(
                    first_frame.get_item(0).unwrap().extract::<u64>().unwrap(),
                    303
                );
                let second_frame = py_streams.get_item(1).unwrap();
                assert_eq!(
                    second_frame
                        .get_item(4)
                        .unwrap()
                        .extract::<Vec<u8>>()
                        .unwrap(),
                    b"chunk-1"
                );
            }));
            helper.getattr("restore_spies").unwrap().call0().unwrap();
            if let Err(payload) = result {
                std::panic::resume_unwind(payload);
            }
        });
    }
}
