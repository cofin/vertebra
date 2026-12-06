//! Response finalization, native return conversion, and unhandled exception logging.

use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PyString, PyTuple,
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

static ENCODE_JSON_BYTES_FN: pyo3::sync::PyOnceLock<Py<PyAny>> = pyo3::sync::PyOnceLock::new();
static TRY_SUBMIT_NATIVE_SPECIAL_FN: pyo3::sync::PyOnceLock<Py<PyAny>> =
    pyo3::sync::PyOnceLock::new();

pub(super) enum SpecialOutcome<'py> {
    NotSpecial,
    SubmittedInline,
    StreamCoro(Bound<'py, PyAny>),
}

pub(super) fn try_submit_native_special<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
) -> PyResult<SpecialOutcome<'py>> {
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
        stream.get().finish_unfinished(py)?;
        return Ok(SpecialOutcome::SubmittedInline);
    }
    let candidate = raw.is_instance_of::<PyTuple>()
        || raw.hasattr(pyo3::intern!(py, "__aiter__"))?
        || raw.hasattr(pyo3::intern!(py, "buffer_view"))?
        || raw.hasattr(pyo3::intern!(py, "status_code"))?
        || raw.hasattr(pyo3::intern!(py, "status"))?;
    if !candidate {
        return Ok(SpecialOutcome::NotSpecial);
    }
    let helper_fn =
        TRY_SUBMIT_NATIVE_SPECIAL_FN.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let dispatch_mod = py.import(pyo3::intern!(py, "vertebra.server._dispatch"))?;
            Ok(dispatch_mod
                .getattr(pyo3::intern!(py, "_try_submit_native_special_return"))?
                .unbind())
        })?;
    let res = helper_fn
        .bind(py)
        .call1((raw, request_id, default_status))?;
    if res.is(PyBool::new(py, false)) {
        return Ok(SpecialOutcome::NotSpecial);
    }
    if res.is(PyBool::new(py, true)) || res.is_none() {
        return Ok(SpecialOutcome::SubmittedInline);
    }
    Ok(SpecialOutcome::StreamCoro(res))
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
        let serializers = py.import(pyo3::intern!(py, "vertebra.utils.serializers"))?;
        Ok(serializers
            .getattr(pyo3::intern!(py, "encode_json_bytes"))?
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

pub(crate) enum ProtocolFinalizer {
    Asgi(Py<AsgiProtocol>),
    Rsgi(Py<crate::rsgi::http::RsgiHttpProtocol>),
    Native {
        request_id: u64,
        default_status: u16,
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
            } => {
                match try_submit_native_special(py, *request_id, *default_status, ret_val)? {
                    SpecialOutcome::SubmittedInline => return Ok(None),
                    SpecialOutcome::StreamCoro(coro) => return Ok(Some(coro.unbind())),
                    SpecialOutcome::NotSpecial => {}
                }
                let flushed =
                    prepare_native_flushed_response(py, *request_id, *default_status, ret_val)?;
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
            Self::Native { request_id, .. } => {
                let flushed = prepare_native_error_response(py, *request_id, err);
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
