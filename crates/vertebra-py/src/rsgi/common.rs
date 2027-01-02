//! Shared helpers between async and sync RSGI 2.0 HTTP protocol implementations.

use bytes::Bytes;
use pyo3::exceptions::PyIOError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_core::transport::decode_headers_raw;

use crate::asgi::{FlushedProtocolResponse, PreparedRawBody};
use crate::response::{Response, read_file_range_sync};
use crate::transport::{ResponseSubmitter, extract_pybytes_into_bytes};

/// Resolve optional `__rsgi__` entrypoint on an application object without raising `AttributeError`.
#[inline]
pub(super) fn resolve_rsgi_callable<'py>(app: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    Ok(app
        .getattr_opt(pyo3::intern!(app.py(), "__rsgi__"))?
        .unwrap_or_else(|| app.clone()))
}

/// Read an entire file or `[start, end)` range off-GIL while borrowing `file`.
pub(super) fn read_rsgi_file_payload(
    py: Python<'_>,
    file: &str,
    range: Option<(u64, u64)>,
) -> PyResult<Bytes> {
    let (start, end, err_prefix) = match range {
        Some((s, e)) => (Some(s), Some(e), "failed to read range from"),
        None => (None, None, "failed to read file"),
    };
    py.detach(|| read_file_range_sync(file, start, end))
        .map_err(|e| PyIOError::new_err(format!("{err_prefix} {file}: {e}")))
}

/// Submit an owned unary RSGI response without re-copying headers or body in embedded bridge mode.
#[inline]
pub(super) fn submit_rsgi_immediate(
    py: Python<'_>,
    request_id: u64,
    status: u16,
    headers_raw: Vec<u8>,
    body: PreparedRawBody,
) -> PyResult<()> {
    ResponseSubmitter::submit_flushed(
        py,
        FlushedProtocolResponse {
            request_id,
            status,
            headers_raw: Bytes::from(headers_raw),
            body,
        },
    )
}

/// Build a unary `Response` from buffered RSGI state, reusing `PyBytes` zero-copy when large.
pub(super) fn build_unary_rsgi_response(
    py: Python<'_>,
    request_id: u64,
    status: u16,
    single_body_py: Option<Py<PyBytes>>,
    body_bytes: Option<Bytes>,
    body: Vec<u8>,
    headers_raw: &mut Vec<u8>,
) -> Response {
    let payload = if let Some(py_b) = single_body_py {
        extract_pybytes_into_bytes(py_b.bind(py))
    } else if let Some(shared) = body_bytes {
        shared
    } else {
        Bytes::from(body)
    };
    let headers = decode_headers_raw(headers_raw);
    headers_raw.clear();
    Response {
        status,
        body: payload,
        headers,
        request_id,
        arrow_shm_handoff: None,
    }
}
