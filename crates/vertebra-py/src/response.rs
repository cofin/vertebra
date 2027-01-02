//! Response builder for the Vertebra batch runner.

use std::ffi::{c_int, c_void};
use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::Ordering;

use crate::db::cursor::ArrowShmHandoff;
use bytes::Bytes;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyBufferError, PyIOError, PyOverflowError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{
    PyAnyMethods, PyBytes, PyCapsule, PyCapsuleMethods, PyDict, PyList, PyMapping,
    PyMappingMethods, PyMemoryView, PyString, PyTuple, PyType,
};
use vertebra_db::py_async::{RAW_BYTES_CAPSULE_NAME, RawBytesCapsule, raw_status};

/// Read `[start, end)` bytes from `path` synchronously, clamping `end` to EOF.
pub fn read_file_range_sync(
    path: &str,
    start: Option<u64>,
    end: Option<u64>,
) -> std::io::Result<Bytes> {
    let mut file = std::fs::File::open(path)?;
    let total_len = file.metadata()?.len();
    let s = start.unwrap_or(0);
    let e = end.unwrap_or(total_len).min(total_len);
    if s > 0 {
        file.seek(SeekFrom::Start(s))?;
    }
    let len = usize::try_from(e.saturating_sub(s)).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "requested file range exceeds addressable memory",
        )
    })?;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf)?;
    Ok(Bytes::from(buf))
}

#[inline]
fn validate_header_pair<'a>(name: &'a str, value: &'a str) -> PyResult<(&'a [u8], &'a [u8])> {
    let name_bytes = name.as_bytes();
    let value_bytes = value.as_bytes();
    validate_header_bytes(name_bytes, value_bytes)?;
    Ok((name_bytes, value_bytes))
}

fn validate_header_bytes(name_bytes: &[u8], value_bytes: &[u8]) -> PyResult<()> {
    if name_bytes.len() > u8::MAX as usize || value_bytes.len() > u16::MAX as usize {
        return Err(PyValueError::new_err("header exceeds compact wire limits"));
    }
    if name_bytes.is_empty() || name_bytes.iter().any(|&b| !is_http_tchar(b)) {
        return Err(PyValueError::new_err("invalid header name"));
    }
    if value_bytes
        .iter()
        .any(|&b| (b < 0x20 && b != b'\t') || b == 0x7f)
    {
        return Err(PyValueError::new_err(
            "header value must not contain control bytes",
        ));
    }
    Ok(())
}

#[inline]
fn extract_header_bytes(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        Ok(b.as_bytes().to_vec())
    } else if let Ok(s) = obj.cast::<PyString>() {
        Ok(s.to_str()?.as_bytes().to_vec())
    } else {
        obj.extract::<Vec<u8>>()
    }
}

pub(crate) fn extract_buffer_bytes(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    extract_buffer_bytes_with_handoff(py, obj).map(|(bytes, _)| bytes)
}

pub(crate) fn extract_buffer_bytes_with_handoff(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<(Bytes, Option<ArrowShmHandoff>)> {
    if let Ok(py_bytes) = obj.cast_exact::<PyBytes>() {
        return Ok((crate::transport::extract_pybytes_into_bytes(py_bytes), None));
    }
    if let Ok(py_str) = obj.cast::<PyString>() {
        return Ok((Bytes::copy_from_slice(py_str.to_str()?.as_bytes()), None));
    }
    if let Ok(py_buf) = PyBuffer::<u8>::get(obj) {
        return snapshot_or_share_with_handoff(py, obj, &py_buf);
    }
    Ok((Bytes::from(obj.extract::<Vec<u8>>()?), None))
}

pub(crate) fn extract_byte_buffer(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    snapshot_or_share(py, obj, &PyBuffer::<u8>::get(obj)?)
}

pub(crate) fn extract_byte_buffer_with_handoff(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<(Bytes, Option<ArrowShmHandoff>)> {
    snapshot_or_share_with_handoff(py, obj, &PyBuffer::<u8>::get(obj)?)
}

pub(crate) use vertebra_core::py_buffer::{copy_pybuffer_to_slice, copy_pybuffer_to_vec};

fn snapshot_or_share(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    buffer: &PyBuffer<u8>,
) -> PyResult<Bytes> {
    snapshot_or_share_with_handoff(py, obj, buffer).map(|(bytes, _)| bytes)
}

fn snapshot_or_share_with_handoff(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    buffer: &PyBuffer<u8>,
) -> PyResult<(Bytes, Option<ArrowShmHandoff>)> {
    if buffer.readonly() && buffer.is_c_contiguous() {
        let owner;
        let exporter = if obj.is_instance_of::<PyMemoryView>() {
            owner = obj.getattr(pyo3::intern!(py, "obj"))?;
            &owner
        } else {
            obj
        };
        if let Ok(bytes) = exporter.cast_exact::<PyBytes>()
            && buffer.len_bytes() >= crate::transport::ZERO_COPY_BYTES_THRESHOLD
            && let Some(start) =
                (buffer.buf_ptr() as usize).checked_sub(bytes.as_bytes().as_ptr() as usize)
            && let Some(end) = start.checked_add(buffer.len_bytes())
            && end <= bytes.as_bytes().len()
        {
            return Ok((
                crate::transport::extract_pybytes_into_bytes(bytes).slice(start..end),
                None,
            ));
        }
        if let Some(raw) = RawResponse::extract(exporter)
            && buffer.buf_ptr().cast_const() == raw.payload.as_ptr().cast()
            && buffer.len_bytes() == raw.payload.len()
        {
            return Ok((raw.payload.clone(), None));
        }
        if let Ok(cursor) = exporter.cast_exact::<crate::db::ArrowCursor>() {
            let buf_ptr = buffer.buf_ptr().cast::<u8>().cast_const();
            let buf_len = buffer.len_bytes();
            if let Some(shared) = cursor.get().share_buffer_slice(buf_ptr, buf_len) {
                let handoff = cursor.get().shm_handoff(buf_ptr, buf_len);
                return Ok((shared, handoff));
            }
        }
    }
    // A read-only view can still wrap mutable storage.
    Ok((Bytes::from(copy_pybuffer_to_vec(py, obj, buffer)?), None))
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "Response", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "Response", immutable_type))]
#[derive(Clone)]
pub struct Response {
    pub status: u16,
    pub body: Bytes,
    pub headers: Vec<(Vec<u8>, Vec<u8>)>,
    pub request_id: u64,
    pub(crate) arrow_shm_handoff: Option<ArrowShmHandoff>,
}

#[pymethods]
impl Response {
    #[new]
    #[pyo3(signature = (status, body=None, headers=None, request_id=0))]
    pub fn new(
        py: Python<'_>,
        status: u16,
        body: Option<Bound<'_, PyAny>>,
        headers: Option<Bound<'_, PyAny>>,
        request_id: u64,
    ) -> PyResult<Self> {
        let (body_bytes, arrow_shm_handoff) = match body {
            Some(b) => extract_buffer_bytes_with_handoff(py, &b)?,
            None => (Bytes::new(), None),
        };

        let header_vec = response_headers(headers.as_ref())?;

        Ok(Self {
            status,
            body: body_bytes,
            headers: header_vec,
            request_id,
            arrow_shm_handoff,
        })
    }

    /// Construct a `Response` from standard error status code with interned error text.
    #[staticmethod]
    #[pyo3(signature = (status, request_id=0))]
    pub fn error(status: u16, request_id: u64) -> Self {
        let body = match status {
            400 => Bytes::from_static(b"bad request"),
            401 => Bytes::from_static(b"unauthorized"),
            403 => Bytes::from_static(b"forbidden"),
            404 => Bytes::from_static(b"not found"),
            405 => Bytes::from_static(b"method not allowed"),
            500 => Bytes::from_static(b"internal server error"),
            502 => Bytes::from_static(b"bad gateway"),
            503 => Bytes::from_static(b"service unavailable"),
            504 => Bytes::from_static(b"gateway timeout"),
            _ => Bytes::from(format!("HTTP error {status}")),
        };
        let headers = vec![
            (
                b"content-type".to_vec(),
                b"text/plain; charset=utf-8".to_vec(),
            ),
            (
                b"content-length".to_vec(),
                body.len().to_string().into_bytes(),
            ),
        ];
        Self {
            status,
            body,
            headers,
            request_id,
            arrow_shm_handoff: None,
        }
    }

    /// Construct a `Response` by reading a file or byte range in detached threads.
    #[staticmethod]
    #[pyo3(signature = (path, status=200, headers=None, request_id=0, offset=None, length=None))]
    pub fn from_file(
        py: Python<'_>,
        path: &str,
        status: u16,
        headers: Option<Bound<'_, PyAny>>,
        request_id: u64,
        offset: Option<u64>,
        length: Option<u64>,
    ) -> PyResult<Self> {
        let mut header_vec = response_headers(headers.as_ref())?;
        let end = match (offset, length) {
            (o, Some(l)) => Some(
                o.unwrap_or(0)
                    .checked_add(l)
                    .ok_or_else(|| PyOverflowError::new_err("offset + length overflows u64"))?,
            ),
            (_, None) => None,
        };
        let body_bytes = py
            .detach(|| read_file_range_sync(path, offset, end))
            .map_err(|e| PyIOError::new_err(format!("failed to read file {path}: {e}")))?;

        if !header_vec
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case(b"content-length"))
        {
            header_vec.push((
                b"content-length".to_vec(),
                body_bytes.len().to_string().into_bytes(),
            ));
        }

        Ok(Self {
            status,
            body: body_bytes,
            headers: header_vec,
            request_id,
            arrow_shm_handoff: None,
        })
    }

    /// Construct a `Response` directly from any CPython buffer-protocol object (`bytes`, `bytearray`, `memoryview`).
    #[staticmethod]
    #[pyo3(signature = (status, body, headers=None, request_id=0))]
    pub fn from_buffer(
        py: Python<'_>,
        status: u16,
        body: Bound<'_, PyAny>,
        headers: Option<Bound<'_, PyAny>>,
        request_id: u64,
    ) -> PyResult<Self> {
        Self::new(py, status, Some(body), headers, request_id)
    }

    #[getter]
    pub fn status(&self) -> u16 {
        self.status
    }

    #[getter]
    pub fn body<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.body)
    }

    #[getter]
    pub fn request_id(&self) -> u64 {
        self.request_id
    }

    #[setter]
    pub fn set_request_id(&mut self, request_id: u64) {
        self.request_id = request_id;
    }

    #[getter]
    pub fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        crate::headers::build_pylist_exact(py, self.headers.len(), |idx| {
            let (name, value) = &self.headers[idx];
            crate::headers::build_pytuple2(
                py,
                PyBytes::new(py, name).into_any(),
                PyBytes::new(py, value).into_any(),
            )
        })
    }

    /// Append a header unless one with the same name is already present.
    ///
    /// Names compare without regard to ASCII case. Returns `true` when the header was appended.
    pub fn set_header_if_absent(&mut self, name: &str, value: &str) -> PyResult<bool> {
        let (name_bytes, value_bytes) = validate_header_pair(name, value)?;
        if self
            .headers
            .iter()
            .any(|(existing, _)| existing.eq_ignore_ascii_case(name_bytes))
        {
            return Ok(false);
        }
        self.headers
            .push((name_bytes.to_vec(), value_bytes.to_vec()));
        Ok(true)
    }

    /// Append a header pair, permitting duplicate header names such as `set-cookie`.
    ///
    /// Validates header names against RFC 9110 `tchar` tokens and rejects control bytes in values.
    #[pyo3(signature = (name, value))]
    pub fn append_header(&mut self, name: &str, value: &str) -> PyResult<()> {
        let (name_bytes, value_bytes) = validate_header_pair(name, value)?;
        self.headers
            .push((name_bytes.to_vec(), value_bytes.to_vec()));
        Ok(())
    }

    /// Replace all existing headers matching `name` (ASCII case-insensitive) with `(name, value)`.
    ///
    /// Validates header names against RFC 9110 `tchar` tokens and rejects control bytes in values.
    #[pyo3(signature = (name, value))]
    pub fn set_header(&mut self, name: &str, value: &str) -> PyResult<()> {
        let (name_bytes, value_bytes) = validate_header_pair(name, value)?;
        self.headers
            .retain(|(existing, _)| !existing.eq_ignore_ascii_case(name_bytes));
        self.headers
            .push((name_bytes.to_vec(), value_bytes.to_vec()));
        Ok(())
    }

    /// Format this response as HTTP/1.1 wire bytes directly into a `PyBytes` buffer.
    pub fn to_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let headers_wire_len: usize = self
            .headers
            .iter()
            .map(|(k, v)| k.len() + 2 + v.len() + 2)
            .sum();
        if let Some(status_line) = static_status_line(self.status) {
            let total_len = status_line.len() + headers_wire_len + 2 + self.body.len();
            return PyBytes::new_with(py, total_len, |buf| {
                let mut pos = 0;
                buf[..status_line.len()].copy_from_slice(status_line);
                pos += status_line.len();
                for (k, v) in &self.headers {
                    buf[pos..pos + k.len()].copy_from_slice(k);
                    pos += k.len();
                    buf[pos..pos + 2].copy_from_slice(b": ");
                    pos += 2;
                    buf[pos..pos + v.len()].copy_from_slice(v);
                    pos += v.len();
                    buf[pos..pos + 2].copy_from_slice(b"\r\n");
                    pos += 2;
                }
                buf[pos..pos + 2].copy_from_slice(b"\r\n");
                pos += 2;
                buf[pos..pos + self.body.len()].copy_from_slice(&self.body);
                pos += self.body.len();
                debug_assert_eq!(pos, total_len);
                Ok(())
            });
        }
        let mut status_buf = [0u8; 20];
        let mut pos_num = status_buf.len();
        let mut val = u64::from(self.status);
        if val == 0 {
            pos_num -= 1;
            status_buf[pos_num] = b'0';
        } else {
            while val > 0 {
                pos_num -= 1;
                status_buf[pos_num] = b'0' + (val % 10) as u8;
                val /= 10;
            }
        }
        let status_bytes = &status_buf[pos_num..];
        let reason_bytes = http::StatusCode::from_u16(self.status)
            .ok()
            .and_then(|s| s.canonical_reason())
            .unwrap_or("")
            .as_bytes();
        let total_len = 9
            + status_bytes.len()
            + 1
            + reason_bytes.len()
            + 2
            + headers_wire_len
            + 2
            + self.body.len();
        PyBytes::new_with(py, total_len, |buf| {
            let mut pos = 0;
            let mut put = |slice: &[u8]| {
                buf[pos..pos + slice.len()].copy_from_slice(slice);
                pos += slice.len();
            };
            put(b"HTTP/1.1 ");
            put(status_bytes);
            put(b" ");
            put(reason_bytes);
            put(b"\r\n");
            for (k, v) in &self.headers {
                put(k);
                put(b": ");
                put(v);
                put(b"\r\n");
            }
            put(b"\r\n");
            put(&self.body);
            debug_assert_eq!(pos, total_len);
            Ok(())
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "Response(status={}, body_len={}, request_id={})",
            self.status,
            self.body.len(),
            self.request_id,
        )
    }
}

#[inline]
fn static_status_line(status: u16) -> Option<&'static [u8]> {
    Some(match status {
        200 => b"HTTP/1.1 200 OK\r\n",
        201 => b"HTTP/1.1 201 Created\r\n",
        202 => b"HTTP/1.1 202 Accepted\r\n",
        204 => b"HTTP/1.1 204 No Content\r\n",
        301 => b"HTTP/1.1 301 Moved Permanently\r\n",
        302 => b"HTTP/1.1 302 Found\r\n",
        304 => b"HTTP/1.1 304 Not Modified\r\n",
        307 => b"HTTP/1.1 307 Temporary Redirect\r\n",
        308 => b"HTTP/1.1 308 Permanent Redirect\r\n",
        400 => b"HTTP/1.1 400 Bad Request\r\n",
        401 => b"HTTP/1.1 401 Unauthorized\r\n",
        403 => b"HTTP/1.1 403 Forbidden\r\n",
        404 => b"HTTP/1.1 404 Not Found\r\n",
        405 => b"HTTP/1.1 405 Method Not Allowed\r\n",
        409 => b"HTTP/1.1 409 Conflict\r\n",
        413 => b"HTTP/1.1 413 Payload Too Large\r\n",
        422 => b"HTTP/1.1 422 Unprocessable Entity\r\n",
        429 => b"HTTP/1.1 429 Too Many Requests\r\n",
        500 => b"HTTP/1.1 500 Internal Server Error\r\n",
        502 => b"HTTP/1.1 502 Bad Gateway\r\n",
        503 => b"HTTP/1.1 503 Service Unavailable\r\n",
        504 => b"HTTP/1.1 504 Gateway Timeout\r\n",
        _ => return None,
    })
}

#[inline]
fn is_http_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

/// The consumer holds the producer's context until the final Bytes clone dies.
struct OwnedCapsuleBytes {
    ptr: *const u8,
    len: usize,
    ctx: *mut c_void,
    drop_fn: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: A producer hands off immutable bytes and a thread-independent destructor.
unsafe impl Send for OwnedCapsuleBytes {}
// SAFETY: Readers share only immutable data. Drop has exclusive access to ctx.
unsafe impl Sync for OwnedCapsuleBytes {}

impl AsRef<[u8]> for OwnedCapsuleBytes {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: The claimed context pins this allocation for the lifetime of self.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for OwnedCapsuleBytes {
    fn drop(&mut self) {
        // SAFETY: Only the winning consumer gets this context, and only its owner drops it.
        unsafe { (self.drop_fn)(self.ctx) }
    }
}

fn take_raw_payload(capsule: &Bound<'_, PyCapsule>) -> PyResult<Bytes> {
    let raw = capsule
        .pointer_checked(Some(RAW_BYTES_CAPSULE_NAME))?
        .cast::<RawBytesCapsule>();
    // SAFETY: The named capsule's producer supplies the shared repr(C) header. The
    // Python reference pins that header even if a competing consumer wins the claim.
    let header = unsafe { raw.as_ref() };
    if header.ptr.is_null() || header.len > isize::MAX as usize {
        return Err(PyValueError::new_err("invalid RawBytesCapsule buffer"));
    }
    let ctx = header.ctx.swap(std::ptr::null_mut(), Ordering::AcqRel);
    if ctx.is_null() {
        return Err(PyValueError::new_err("RawBytesCapsule already consumed"));
    }
    Ok(Bytes::from_owner(OwnedCapsuleBytes {
        ptr: header.ptr,
        len: header.len,
        ctx,
        drop_fn: header.drop_fn,
    }))
}

type Header = (Vec<u8>, Vec<u8>);

#[inline]
fn push_validated_header(
    out: &mut Vec<Header>,
    has_type: &mut bool,
    k_obj: &Bound<'_, PyAny>,
    v_obj: &Bound<'_, PyAny>,
) -> PyResult<()> {
    let push_checked =
        |out: &mut Vec<Header>, has_type: &mut bool, kb: &[u8], vb: &[u8]| -> PyResult<()> {
            validate_header_bytes(kb, vb)?;
            if kb.eq_ignore_ascii_case(b"content-type") {
                if *has_type {
                    return Err(PyValueError::new_err("duplicate content-type header"));
                }
                *has_type = true;
            }
            out.push((kb.to_vec(), vb.to_vec()));
            Ok(())
        };
    if let Ok(kb) = k_obj.cast::<PyBytes>() {
        if let Ok(vb) = v_obj.cast::<PyBytes>() {
            return push_checked(out, has_type, kb.as_bytes(), vb.as_bytes());
        }
        if let Ok(vs) = v_obj.cast::<PyString>() {
            return push_checked(out, has_type, kb.as_bytes(), vs.to_str()?.as_bytes());
        }
    } else if let Ok(ks) = k_obj.cast::<PyString>() {
        let k_bytes = ks.to_str()?.as_bytes();
        if let Ok(vs) = v_obj.cast::<PyString>() {
            return push_checked(out, has_type, k_bytes, vs.to_str()?.as_bytes());
        }
        if let Ok(vb) = v_obj.cast::<PyBytes>() {
            return push_checked(out, has_type, k_bytes, vb.as_bytes());
        }
    }
    let name = extract_header_bytes(k_obj)?;
    let value = extract_header_bytes(v_obj)?;
    validate_header_bytes(&name, &value)?;
    if name.eq_ignore_ascii_case(b"content-type") {
        if *has_type {
            return Err(PyValueError::new_err("duplicate content-type header"));
        }
        *has_type = true;
    }
    out.push((name, value));
    Ok(())
}

#[inline]
fn push_validated_header_entry(
    out: &mut Vec<Header>,
    has_type: &mut bool,
    item: &Bound<'_, PyAny>,
) -> PyResult<()> {
    if let Ok(t) = item.cast::<PyTuple>() {
        if t.len() != 2 {
            return Err(PyValueError::new_err(
                "expected a header name and value pair",
            ));
        }
        let k_obj = t.get_borrowed_item(0)?;
        let v_obj = t.get_borrowed_item(1)?;
        return push_validated_header(out, has_type, &k_obj, &v_obj);
    }
    if let Ok(l) = item.cast::<PyList>() {
        if l.len() != 2 {
            return Err(PyValueError::new_err(
                "expected a header name and value pair",
            ));
        }
        let k_obj = l.get_item(0)?;
        let v_obj = l.get_item(1)?;
        return push_validated_header(out, has_type, &k_obj, &v_obj);
    }
    if item.len()? != 2 {
        return Err(PyValueError::new_err(
            "expected a header name and value pair",
        ));
    }
    Err(PyTypeError::new_err(format!(
        "header entry must be a tuple or list, got {}",
        item.get_type().name()?
    )))
}

fn response_headers(headers: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Header>> {
    let Some(headers) = headers else {
        return Ok(Vec::new());
    };
    let mut pairs = Vec::new();
    let mut has_type = false;
    if let Ok(list) = headers.cast::<PyList>() {
        let len = list.len();
        pairs.reserve(len);
        for i in 0..len {
            let item = list.get_item(i)?;
            push_validated_header_entry(&mut pairs, &mut has_type, &item)?;
        }
    } else if let Ok(tuple) = headers.cast::<PyTuple>() {
        let len = tuple.len();
        pairs.reserve(len);
        for i in 0..len {
            let item = tuple.get_borrowed_item(i)?;
            push_validated_header_entry(&mut pairs, &mut has_type, &item)?;
        }
    } else if let Ok(dict) = headers.cast::<PyDict>() {
        pairs.reserve(dict.len());
        for (k, v) in dict.iter() {
            push_validated_header(&mut pairs, &mut has_type, &k, &v)?;
        }
    } else {
        let items = if let Ok(mapping) = headers.cast::<PyMapping>() {
            mapping.items()?.into_any()
        } else {
            headers.clone()
        };
        for item in items.try_iter()? {
            push_validated_header_entry(&mut pairs, &mut has_type, &item?)?;
        }
    }
    Ok(pairs)
}

pub(crate) struct RawResponse {
    pub(crate) payload: Bytes,
    pub(crate) status: u16,
    pub(crate) headers: Vec<Header>,
    pub(crate) media_type: &'static str,
}

impl RawResponse {
    pub(crate) fn extract<'a>(obj: &'a Bound<'_, PyAny>) -> Option<&'a Self> {
        if let Ok(raw) = obj.cast::<RawJsonResponse>() {
            return Some(&raw.get().0);
        }
        obj.cast::<RawMsgPackResponse>()
            .ok()
            .map(|raw| &raw.get().0)
    }

    /// Response headers take precedence over route defaults. Keep repeated fields
    /// such as Set-Cookie in their original order.
    fn fastpath_headers<'py>(
        &self,
        py: Python<'py>,
        defaults: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let defaults = response_headers(defaults)?;
        let merged = self
            .headers
            .iter()
            .chain(defaults.iter().filter(|(name, _)| {
                !self
                    .headers
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(name))
            }));
        let mut has_type = false;
        let out = PyList::empty(py);
        for (name, value) in merged {
            has_type |= name.eq_ignore_ascii_case(b"content-type");
            out.append((PyBytes::new(py, name), PyBytes::new(py, value)))?;
        }
        if !has_type {
            out.append((
                PyBytes::new(py, b"content-type"),
                PyBytes::new(py, self.media_type.as_bytes()),
            ))?;
        }
        Ok(out)
    }
}

// Pass the slot names at the call site so PyO3 generates its unsafe trampolines
// with the right spans under the Rust 2024 unsafe_op_in_unsafe_fn lint.
macro_rules! raw_response {
    ($name:ident, $media:literal, $allow_text:literal, $get_buffer:ident, $release_buffer:ident) => {
        #[cfg_attr(
            not(Py_GIL_DISABLED),
            pyclass(module = "vertebra._vertebra", frozen, immutable_type, freelist = 128)
        )]
        #[cfg_attr(
            Py_GIL_DISABLED,
            pyclass(module = "vertebra._vertebra", frozen, immutable_type)
        )]
        pub struct $name(RawResponse, u64);

        impl $name {
            pub(crate) fn from_bytes(payload: Bytes, status: u16, headers: Vec<Header>) -> Self {
                Self(
                    RawResponse {
                        payload,
                        status,
                        headers,
                        media_type: $media,
                    },
                    0,
                )
            }
        }

        #[pymethods]
        impl $name {
            #[new]
            #[pyo3(signature = (payload, status=200, headers=None))]
            fn new(
                payload: &Bound<'_, PyAny>,
                status: i64,
                headers: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<Self> {
                let status = raw_status(status)?;
                let headers = response_headers(headers)?;
                let data = if let Ok(bytes) = payload.cast::<PyBytes>() {
                    Bytes::copy_from_slice(bytes.as_bytes())
                } else if let Ok(text) = payload.cast::<PyString>() {
                    if !$allow_text {
                        return Err(PyTypeError::new_err("MessagePack requires a byte buffer"));
                    }
                    Bytes::copy_from_slice(text.to_str()?.as_bytes())
                } else {
                    let buffer = PyBuffer::<u8>::get(payload)?;
                    if !buffer.is_c_contiguous() {
                        return Err(PyBufferError::new_err("expected a contiguous byte buffer"));
                    }
                    snapshot_or_share(payload.py(), payload, &buffer)?
                };
                Ok(Self::from_bytes(data, status, headers))
            }

            #[classmethod]
            #[pyo3(signature = (capsule, status=200, headers=None, row_count=0))]
            fn _from_bytes_capsule(
                _cls: &Bound<'_, PyType>,
                capsule: &Bound<'_, PyCapsule>,
                status: i64,
                headers: Option<&Bound<'_, PyAny>>,
                row_count: u64,
            ) -> PyResult<Self> {
                let status = raw_status(status)?;
                let headers = response_headers(headers)?;
                let mut response = Self::from_bytes(take_raw_payload(capsule)?, status, headers);
                response.1 = row_count;
                Ok(response)
            }

            #[getter]
            fn _row_count(&self) -> u64 {
                self.1
            }

            #[getter(body)]
            fn payload_bytes(&self) -> &[u8] {
                &self.0.payload
            }

            #[getter]
            fn status(&self) -> u16 {
                self.0.status
            }

            #[getter]
            fn status_code(&self) -> u16 {
                self.0.status
            }

            #[getter]
            fn media_type(&self) -> &'static str {
                self.0.media_type
            }

            #[getter]
            fn headers(&self) -> Vec<(String, String)> {
                self.0
                    .headers
                    .iter()
                    .map(|(name, value)| {
                        (
                            String::from_utf8_lossy(name).into_owned(),
                            String::from_utf8_lossy(value).into_owned(),
                        )
                    })
                    .collect()
            }

            fn __len__(&self) -> usize {
                self.0.payload.len()
            }

            fn __bytes__<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
                PyBytes::new(py, self.payload_bytes())
            }

            fn buffer_view<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyMemoryView>> {
                PyMemoryView::from(slf.as_any())
            }

            #[pyo3(signature = (status=None, headers=None))]
            fn to_fastpath_tuple<'py>(
                slf: &Bound<'py, Self>,
                status: Option<i64>,
                headers: Option<&Bound<'py, PyAny>>,
            ) -> PyResult<Bound<'py, PyTuple>> {
                let raw = &slf.get().0;
                let status = status.map(raw_status).transpose()?.unwrap_or(raw.status);
                let headers = raw.fastpath_headers(slf.py(), headers)?;
                (status, headers, Self::buffer_view(slf)?).into_pyobject(slf.py())
            }

            unsafe fn $get_buffer(
                slf: Bound<'_, Self>,
                view: *mut ffi::Py_buffer,
                flags: c_int,
            ) -> PyResult<()> {
                let data = slf.get().payload_bytes();
                // SAFETY: The slice has a non-null pointer even when empty. FillInfo
                // rejects writable requests and holds a strong reference to slf.
                let result = unsafe {
                    ffi::PyBuffer_FillInfo(
                        view,
                        slf.as_ptr(),
                        data.as_ptr().cast_mut().cast(),
                        data.len() as isize,
                        1,
                        flags,
                    )
                };
                if result == -1 {
                    return Err(PyErr::fetch(slf.py()));
                }
                Ok(())
            }

            unsafe fn $release_buffer(&self, _view: *mut ffi::Py_buffer) {}
        }
    };
}

raw_response!(
    RawJsonResponse,
    "application/json",
    true,
    __getbuffer__,
    __releasebuffer__
);
raw_response!(
    RawMsgPackResponse,
    "application/x-msgpack",
    false,
    __getbuffer__,
    __releasebuffer__
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_response_view_shares_storage_and_slices_snapshot() {
        Python::attach(|py| {
            let data = pyo3::types::PyByteArray::new(py, b"abcd");
            let raw = py.get_type::<RawJsonResponse>().call1((&data,)).unwrap();
            data.set_item(0, b'z').unwrap();
            let mut writable = std::mem::MaybeUninit::<ffi::Py_buffer>::uninit();
            // SAFETY: GetBuffer receives a live object and writable output storage.
            let result = unsafe {
                ffi::PyObject_GetBuffer(raw.as_ptr(), writable.as_mut_ptr(), ffi::PyBUF_WRITABLE)
            };
            assert_eq!(result, -1);
            assert!(PyErr::fetch(py).is_instance_of::<PyBufferError>(py));
            let view = raw.call_method0("buffer_view").unwrap();
            assert!(view.getattr("readonly").unwrap().is_truthy().unwrap());
            assert!(view.set_item(0, b'x').is_err());
            let payload = raw.cast::<RawJsonResponse>().unwrap().get().payload_bytes();
            let full = Response::from_buffer(py, 200, view.clone(), None, 3).unwrap();
            assert_eq!(full.body.as_ptr(), payload.as_ptr());
            let part = view
                .get_item(pyo3::types::PySlice::new(py, 1, 3, 1))
                .unwrap();
            let partial = Response::from_buffer(py, 200, part, None, 4).unwrap();
            assert_eq!(&partial.body[..], b"bc");
            let readonly = PyMemoryView::from(&data)
                .unwrap()
                .call_method0("toreadonly")
                .unwrap();
            let snapshot = Response::from_buffer(py, 200, readonly, None, 5).unwrap();
            data.set_item(0, b'1').unwrap();
            assert_eq!(&snapshot.body[..], b"zbcd");
            drop(raw);
            drop(view);
            assert_eq!(&full.body[..], b"abcd");
        });
    }

    #[test]
    fn raw_response_headers_status_and_payload() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("Json", py.get_type::<RawJsonResponse>())
                .unwrap();
            locals
                .set_item("Pack", py.get_type::<RawMsgPackResponse>())
                .unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    r#"
from types import MappingProxyType
for cls, media in [(Json, b"application/json"), (Pack, b"application/x-msgpack")]:
    for code in (100, 200, 204, 404, 503, 599):
        raw = cls(b"", code)
        assert raw.status_code == raw.status == code
        assert raw.media_type == media.decode()
        status, headers, body = raw.to_fastpath_tuple()
        assert status == code and headers == [(b"content-type", media)]
        assert body.obj is raw and body.readonly and len(body) == len(raw) == 0
    for code, headers in [(-1, None), (99, None), (600, None), (200, [(b"x", b"bad\r\n")]),
                          (200, {"x\n": "val"}), (200, [(b"x y", b"val")]),
                          (200, {"Content-Type": "a", "content-type": "b"}),
                          (200, {"x" * 256: ""}), (200, {"test": "v" * 65536})]:
        try:
            cls(b"", code, headers)
        except ValueError:
            pass
        else:
            raise AssertionError((code, headers))
    raw = cls(b"abc", headers=MappingProxyType({"Content-Type": "custom", "x-tag": "blue"}))
    assert raw.headers == [("Content-Type", "custom"), ("x-tag", "blue")]
    status, headers, view = raw.to_fastpath_tuple(201, {"content-type": "default", "x-route": "on"})
    assert status == 201 and bytes(view) == raw.body == bytes(raw) == b"abc"
    assert headers == [(b"Content-Type", b"custom"), (b"x-tag", b"blue"), (b"x-route", b"on")]
assert Json("é").body == "é".encode()
try:
    Pack("text")
except TypeError:
    pass
else:
    raise AssertionError("MessagePack accepted a string")
"#
                ),
                Some(&locals),
                None,
            )
            .unwrap();
        });
    }

    #[test]
    fn raw_response_accepts_driver_vec_without_copying() {
        use vertebra_db::py_async::vec_to_raw_response;
        use vertebra_db::wire_encode::WireOutputFormat;

        Python::attach(|py| {
            crate::ensure_embedded_vertebra_module(py);
            for (format, payload, media) in [
                (
                    WireOutputFormat::JsonBytes,
                    b"[]".to_vec(),
                    "application/json",
                ),
                (
                    WireOutputFormat::MsgPackBytes,
                    vec![0x90],
                    "application/x-msgpack",
                ),
            ] {
                let original = payload.as_ptr();
                let raw = vec_to_raw_response(py, payload, format, 201, 17).unwrap();
                assert_eq!(
                    raw.getattr("_row_count").unwrap().extract::<u64>().unwrap(),
                    17
                );
                assert_eq!(
                    raw.getattr("status").unwrap().extract::<u16>().unwrap(),
                    201
                );
                assert_eq!(
                    raw.getattr("media_type")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    media
                );
                let view = PyBuffer::<u8>::get(&raw).unwrap();
                drop(raw);
                assert!(view.readonly());
                assert_eq!(view.buf_ptr().cast_const(), original.cast());
            }
            let error = vec_to_raw_response(py, vec![0x90], WireOutputFormat::MsgPackBytes, 600, 0)
                .unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn raw_response_capsule_transfers_once_after_validation() {
        use std::sync::Arc;

        unsafe extern "C" fn release(ctx: *mut c_void) {
            // SAFETY: The test hands off a single Arc reference via into_raw below.
            unsafe { drop(Arc::from_raw(ctx.cast::<Vec<u8>>())) }
        }

        Python::attach(|py| {
            let data = Arc::new(b"payload".to_vec());
            let mut header = RawBytesCapsule {
                ptr: data.as_ptr(),
                len: data.len(),
                ctx: Arc::into_raw(data.clone())
                    .cast_mut()
                    .cast::<c_void>()
                    .into(),
                drop_fn: release,
            };
            // SAFETY: The header outlives the capsule and all importer calls.
            let capsule = unsafe {
                PyCapsule::new_with_pointer(
                    py,
                    std::ptr::NonNull::from(&mut header).cast(),
                    RAW_BYTES_CAPSULE_NAME,
                )
            }
            .unwrap();
            let cls = py.get_type::<RawJsonResponse>();
            let import = cls.getattr("_from_bytes_capsule").unwrap();
            let other = PyCapsule::new_with_value(py, 1_u8, c"other").unwrap();
            assert!(import.call1((&other,)).is_err());
            assert!(import.call1((&capsule, 600)).is_err());
            assert!(import.call1((&capsule, 200, vec![("x", "bad\r")])).is_err());
            let raw = import.call1((&capsule,)).unwrap();
            assert!(
                import
                    .call1((&capsule,))
                    .unwrap_err()
                    .is_instance_of::<PyValueError>(py)
            );
            let persisted =
                Response::from_buffer(py, 200, raw.call_method0("buffer_view").unwrap(), None, 5)
                    .unwrap();
            drop(raw);
            drop(capsule);
            assert_eq!(persisted.body.as_ptr(), data.as_ptr());
            assert_eq!(&persisted.body[..], b"payload");
            assert_eq!(Arc::strong_count(&data), 2);
            drop(persisted);
            assert_eq!(Arc::strong_count(&data), 1);
        });
    }

    #[test]
    fn response_constructors_and_conditional_headers_reject_controls() {
        Python::attach(|py| {
            let bad = PyDict::new(py);
            bad.set_item("x", PyBytes::new(py, b"one\r\nx: two"))
                .unwrap();
            let headers = Some(bad.into_any());
            assert!(Response::new(py, 200, None, headers.clone(), 1).is_err());
            assert!(
                Response::from_buffer(
                    py,
                    200,
                    PyBytes::new(py, b"").into_any(),
                    headers.clone(),
                    1
                )
                .is_err()
            );
            let err = Response::from_file(py, "unused", 200, headers, 1, None, None)
                .err()
                .unwrap();
            assert!(err.is_instance_of::<PyValueError>(py));
            let mut response = Response::new(py, 200, None, None, 1).unwrap();
            assert!(response.set_header_if_absent("bad name", "").is_err());
            assert!(response.set_header_if_absent("x", "one\r\n").is_err());
            assert!(response.headers.is_empty());
            assert!(response.set_header_if_absent("x", "one").unwrap());
            assert!(!response.set_header_if_absent("X", "two").unwrap());
            assert_eq!(response.headers[0].1, b"one");
        });
    }

    #[test]
    fn append_header_allows_duplicates_and_rejects_crlf_injection() {
        Python::attach(|py| {
            let mut resp = Response::new(py, 200, None, None, 1).unwrap();
            resp.append_header("set-cookie", "a=1; Path=/").unwrap();
            resp.append_header("set-cookie", "b=2; HttpOnly").unwrap();
            assert_eq!(
                resp.headers,
                vec![
                    (b"set-cookie".to_vec(), b"a=1; Path=/".to_vec()),
                    (b"set-cookie".to_vec(), b"b=2; HttpOnly".to_vec()),
                ]
            );

            for bad_name in ["", "bad\r\nname", "bad:name", "bad name", "bad\0name"] {
                assert!(
                    resp.append_header(bad_name, "ok").is_err(),
                    "expected error for name {bad_name:?}"
                );
            }
            for bad_val in ["a\r\nX-Injected: 1", "a\nb", "a\rb", "a\0b"] {
                assert!(
                    resp.append_header("x-test", bad_val).is_err(),
                    "expected error for value {bad_val:?}"
                );
            }
        });
    }

    #[test]
    fn set_header_replaces_case_insensitively_collapses_duplicates_and_rejects_invalid() {
        Python::attach(|py| {
            let mut resp = Response::new(py, 200, None, None, 1).unwrap();
            resp.set_header("content-type", "text/html").unwrap();
            resp.append_header("Content-Security-Policy", "default-src 'none'")
                .unwrap();
            resp.append_header("content-security-policy", "script-src 'self'")
                .unwrap();

            resp.set_header(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'nonce-123'",
            )
            .unwrap();
            assert_eq!(
                resp.headers,
                vec![
                    (b"content-type".to_vec(), b"text/html".to_vec()),
                    (
                        b"Content-Security-Policy".to_vec(),
                        b"default-src 'self'; script-src 'nonce-123'".to_vec(),
                    ),
                ]
            );

            let snapshot = resp.headers.clone();
            for bad_name in ["", "bad\r\nname", "bad:name", "bad name", "bad\0name"] {
                assert!(
                    resp.set_header(bad_name, "ok").is_err(),
                    "expected error for name {bad_name:?}"
                );
            }
            for bad_val in ["a\r\nX-Injected: 1", "a\nb", "a\rb", "a\0b"] {
                assert!(
                    resp.set_header("Content-Security-Policy", bad_val).is_err(),
                    "expected error for value {bad_val:?}"
                );
            }
            assert_eq!(resp.headers, snapshot);
        });
    }

    #[test]
    fn copy_pybuffer_helpers_snapshot_bytearray_array_and_wrapped_exporters() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c"
import array

class Wrapper:
    def __init__(self, inner):
        self._inner = inner
    def __buffer__(self, flags):
        return memoryview(self._inner)

ba = bytearray(b'abcd')
arr_b = array.array('B', b'abcd')
samples = [
    b'abcd',
    ba,
    memoryview(ba),
    memoryview(ba).toreadonly(),
    arr_b,
    memoryview(arr_b),
    Wrapper(ba),
    Wrapper(arr_b),
]
arr_f = array.array('f', [1.5, -2.5])
f_samples = [arr_f, memoryview(arr_f), Wrapper(arr_f)]
",
                Some(&locals),
                Some(&locals),
            )
            .unwrap();

            let samples = locals.get_item("samples").unwrap().unwrap();
            for item in samples.try_iter().unwrap() {
                let obj = item.unwrap();
                let buf = PyBuffer::<u8>::get(&obj).unwrap();
                assert_eq!(copy_pybuffer_to_vec(py, &obj, &buf).unwrap(), b"abcd");
                let mut dst = [0u8; 4];
                copy_pybuffer_to_slice(py, &obj, &buf, &mut dst).unwrap();
                assert_eq!(&dst, b"abcd");
            }

            let f_samples = locals.get_item("f_samples").unwrap().unwrap();
            for item in f_samples.try_iter().unwrap() {
                let obj = item.unwrap();
                let buf = PyBuffer::<f32>::get(&obj).unwrap();
                assert_eq!(copy_pybuffer_to_vec(py, &obj, &buf).unwrap(), [1.5, -2.5]);
                let mut dst = [0.0f32; 2];
                copy_pybuffer_to_slice(py, &obj, &buf, &mut dst).unwrap();
                assert_eq!(dst, [1.5, -2.5]);
            }
        });
    }

    #[test]
    fn file_reads_respect_exclusive_end_and_clamp_to_eof() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let data = include_bytes!("../Cargo.toml");
        assert_eq!(read_file_range_sync(path, None, None).unwrap(), &data[..]);
        assert_eq!(
            read_file_range_sync(path, Some(3), Some(7)).unwrap(),
            &data[3..7]
        );
        assert_eq!(
            read_file_range_sync(path, Some(12), Some(u64::MAX)).unwrap(),
            &data[12..]
        );
    }

    #[test]
    fn response_to_bytes_emits_canonical_reason_phrases() {
        Python::attach(|py| {
            let ok = Response {
                status: 200,
                body: Bytes::from_static(b"hi"),
                headers: vec![(b"x-a".to_vec(), b"1".to_vec())],
                request_id: 1,
                arrow_shm_handoff: None,
            };
            assert_eq!(
                ok.to_bytes(py).unwrap().as_bytes(),
                b"HTTP/1.1 200 OK\r\nx-a: 1\r\n\r\nhi"
            );

            let not_found = Response {
                status: 404,
                body: Bytes::from_static(b"missing"),
                headers: Vec::new(),
                request_id: 2,
                arrow_shm_handoff: None,
            };
            assert_eq!(
                not_found.to_bytes(py).unwrap().as_bytes(),
                b"HTTP/1.1 404 Not Found\r\n\r\nmissing"
            );

            let custom = Response {
                status: 599,
                body: Bytes::new(),
                headers: Vec::new(),
                request_id: 3,
                arrow_shm_handoff: None,
            };
            assert_eq!(
                custom.to_bytes(py).unwrap().as_bytes(),
                b"HTTP/1.1 599 \r\n\r\n"
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn snapshot_or_share_shares_arrow_cursor_zero_copy_across_backings_and_slices() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use arrow_ipc::writer::StreamWriter;
        use vertebra_core::shm::ShmRegion;
        use vertebra_db::arrow_shm::{SHM_ARROW_MAGIC, ShmArrowFrameHeader};
        use vertebra_db::py_async::wrap_shm_region_capsule;

        use crate::db::ArrowCursor;

        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
        )])
        .unwrap();
        let mut ipc = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        assert!(ipc.len() >= 32);

        let frame_len = ShmArrowFrameHeader::SIZE + ipc.len();
        let pid = std::process::id();

        let make_vtbarrow_file = |tag: &str| -> (String, Arc<ShmRegion>) {
            let path = format!("/tmp/vtb-resp-{tag}-{pid}");
            let _ = vertebra_core::shm::shm_unlink_named(&path);
            let mut region = ShmRegion::create_file_backed(&path, frame_len).unwrap();
            let hdr = ShmArrowFrameHeader {
                magic: *SHM_ARROW_MAGIC,
                byte_len: ipc.len() as u64,
            }
            .to_bytes();
            // SAFETY: `region` is exclusively owned during test initialization.
            unsafe {
                let s = region.as_mut_slice();
                s[..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr);
                s[ShmArrowFrameHeader::SIZE..frame_len].copy_from_slice(&ipc);
            }
            (path, Arc::new(region))
        };

        Python::attach(|py| {
            // 1. Named Region cursor (direct + sliced memoryview + empty slice + post-release)
            let (reg_path, reg_arc) = make_vtbarrow_file("reg");
            let reg_weak = Arc::downgrade(&reg_arc);
            // SAFETY: `reg_arc` maps at least `frame_len` bytes.
            let payload_ptr = unsafe { reg_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let cursor_py = Py::new(
                py,
                ArrowCursor::from_shm_region(reg_path.clone(), ipc.len(), 4, reg_arc),
            )
            .unwrap();
            let resp = Response::new(
                py,
                200,
                Some(cursor_py.bind(py).clone().into_any()),
                None,
                1,
            )
            .unwrap();
            assert_eq!(resp.body.as_ptr(), payload_ptr.cast_const());
            assert_eq!(resp.body.as_ref(), ipc.as_slice());
            let handoff = resp
                .arrow_shm_handoff
                .as_ref()
                .expect("named Region must attach ArrowShmHandoff");
            assert_eq!(handoff.shm_name, reg_path);
            assert_eq!(handoff.payload_offset, ShmArrowFrameHeader::SIZE as u64);
            assert_eq!(handoff.payload_len, ipc.len() as u64);

            // Sliced memoryview: memoryview(cursor)[8:24]
            let mv = PyMemoryView::from(cursor_py.bind(py)).unwrap();
            let sub = mv
                .get_item(pyo3::types::PySlice::new(py, 8, 24, 1))
                .unwrap();
            let sub_resp = Response::new(py, 200, Some(sub), None, 2).unwrap();
            // SAFETY: `payload_ptr` has at least `ipc.len() >= 32` bytes.
            assert_eq!(
                sub_resp.body.as_ptr(),
                unsafe { payload_ptr.add(8) }.cast_const()
            );
            assert_eq!(sub_resp.body.as_ref(), &ipc[8..24]);
            let sub_handoff = sub_resp
                .arrow_shm_handoff
                .as_ref()
                .expect("sliced named Region must attach ArrowShmHandoff");
            assert_eq!(
                sub_handoff.payload_offset,
                (ShmArrowFrameHeader::SIZE + 8) as u64
            );
            assert_eq!(sub_handoff.payload_len, 16);

            // Empty slice: memoryview(cursor)[0:0] does not pin guard
            let empty_sub = mv.get_item(pyo3::types::PySlice::new(py, 0, 0, 1)).unwrap();
            let empty_resp = Response::new(py, 200, Some(empty_sub), None, 3).unwrap();
            assert!(empty_resp.body.is_empty());
            assert!(empty_resp.arrow_shm_handoff.is_none());

            // Post-release & drop lifecycle: bytes remain valid after cursor.release() and drop
            drop(mv);
            cursor_py.get().release(py);
            drop(cursor_py);
            assert_eq!(resp.body.as_ref(), ipc.as_slice());
            assert_eq!(sub_resp.body.as_ref(), &ipc[8..24]);
            assert!(reg_weak.upgrade().is_some());
            drop(sub_resp);
            drop(resp);
            assert!(
                reg_weak.upgrade().is_none(),
                "dropping final Response must release backing ShmRegion Arc"
            );
            drop(empty_resp);

            // 2. Named Capsule cursor
            let (cap_path, cap_arc) = make_vtbarrow_file("cap");
            let cap_weak = Arc::downgrade(&cap_arc);
            // SAFETY: `cap_arc` maps at least `frame_len` bytes.
            let cap_payload_ptr = unsafe { cap_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let py_cap = wrap_shm_region_capsule(py, cap_arc).unwrap();
            let cap_cursor = Py::new(
                py,
                ArrowCursor::_from_shm_capsule(py, Some(cap_path.clone()), ipc.len(), 4, &py_cap)
                    .unwrap(),
            )
            .unwrap();
            let cap_resp = Response::new(
                py,
                200,
                Some(cap_cursor.bind(py).clone().into_any()),
                None,
                4,
            )
            .unwrap();
            assert_eq!(cap_resp.body.as_ptr(), cap_payload_ptr.cast_const());
            assert_eq!(cap_resp.body.as_ref(), ipc.as_slice());
            assert_eq!(
                cap_resp.arrow_shm_handoff.as_ref().unwrap().shm_name,
                cap_path
            );
            cap_cursor.get().release(py);
            drop(cap_cursor);
            drop(py_cap);
            assert_eq!(cap_resp.body.as_ref(), ipc.as_slice());
            drop(cap_resp);
            assert!(cap_weak.upgrade().is_none());

            // 3. Anonymous Region cursor & Bytes-backed cursor share zero-copy with no handoff
            let mut anon_reg = ShmRegion::create_in_process(frame_len).unwrap();
            let hdr = ShmArrowFrameHeader {
                magic: *SHM_ARROW_MAGIC,
                byte_len: ipc.len() as u64,
            }
            .to_bytes();
            // SAFETY: `anon_reg` is exclusively owned during initialization.
            unsafe {
                let s = anon_reg.as_mut_slice();
                s[..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr);
                s[ShmArrowFrameHeader::SIZE..frame_len].copy_from_slice(&ipc);
            }
            let anon_arc = Arc::new(anon_reg);
            // SAFETY: `anon_arc` maps at least `frame_len` bytes.
            let anon_payload_ptr = unsafe { anon_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let anon_cursor = Py::new(
                py,
                ArrowCursor::from_shm_region("/vtb-anon".to_owned(), ipc.len(), 4, anon_arc),
            )
            .unwrap();
            let anon_resp = Response::new(
                py,
                200,
                Some(anon_cursor.bind(py).clone().into_any()),
                None,
                5,
            )
            .unwrap();
            assert_eq!(anon_resp.body.as_ptr(), anon_payload_ptr.cast_const());
            assert!(anon_resp.arrow_shm_handoff.is_none());

            let bytes_cursor = Py::new(
                py,
                ArrowCursor::from_ipc_bytes(py, PyBytes::new(py, &ipc).as_any()).unwrap(),
            )
            .unwrap();
            let bytes_buf = PyBuffer::<u8>::get(bytes_cursor.bind(py)).unwrap();
            let bytes_ptr = bytes_buf.buf_ptr().cast::<u8>().cast_const();
            drop(bytes_buf);
            let bytes_resp = Response::new(
                py,
                200,
                Some(bytes_cursor.bind(py).clone().into_any()),
                None,
                6,
            )
            .unwrap();
            assert_eq!(bytes_resp.body.as_ptr(), bytes_ptr);
            assert_eq!(bytes_resp.body.as_ref(), ipc.as_slice());
            assert!(bytes_resp.arrow_shm_handoff.is_none());
        });
    }
}
