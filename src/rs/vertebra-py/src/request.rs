//! Zero-object request proxy and batch container for the Vertebra batch runner.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::OnceLockExt;
use pyo3::types::{PyBytes, PyDict, PyString};

use vertebra_core::multipart::{
    MultipartError, MultipartLimits, MultipartPartValue, ParsedMultipart,
    parse_multipart_body_sync as parse_multipart_core_sync,
};
use vertebra_core::router::normalize_request_path;
use vertebra_core::transport::{
    BatchSnapshot, MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, TransportNode, encode_path_params,
    encode_peer_addr, iter_raw_headers, method_tag_from_str,
};

use crate::asgi::AsgiScope;
use crate::headers::{Headers, compact_pairs_dict, path_params_dict, wire_str};
use crate::rsgi::http::RsgiHttpProtocol;
use crate::rsgi::scope::RsgiScope;
use crate::rsgi::sync::RsgiSyncHttpProtocol;
use crate::wsgi::environ::WsgiEnviron;

#[inline]
pub(crate) fn intern_http_method<'py>(py: Python<'py>, name: &str) -> Bound<'py, PyString> {
    match name {
        "GET" => pyo3::intern!(py, "GET").clone(),
        "POST" => pyo3::intern!(py, "POST").clone(),
        "PUT" => pyo3::intern!(py, "PUT").clone(),
        "DELETE" => pyo3::intern!(py, "DELETE").clone(),
        "PATCH" => pyo3::intern!(py, "PATCH").clone(),
        "HEAD" => pyo3::intern!(py, "HEAD").clone(),
        "OPTIONS" => pyo3::intern!(py, "OPTIONS").clone(),
        "CONNECT" => pyo3::intern!(py, "CONNECT").clone(),
        "TRACE" => pyo3::intern!(py, "TRACE").clone(),
        "QUERY" => pyo3::intern!(py, "QUERY").clone(),
        _ => PyString::new(py, name),
    }
}

#[inline]
pub(crate) fn intern_http_version<'py>(py: Python<'py>, ver: &str) -> Bound<'py, PyString> {
    match ver {
        "1.1" => pyo3::intern!(py, "1.1").clone(),
        "1.0" => pyo3::intern!(py, "1.0").clone(),
        "2" => pyo3::intern!(py, "2").clone(),
        "2.0" => pyo3::intern!(py, "2.0").clone(),
        "3" => pyo3::intern!(py, "3").clone(),
        "HTTP/1.1" => pyo3::intern!(py, "HTTP/1.1").clone(),
        "HTTP/1.0" => pyo3::intern!(py, "HTTP/1.0").clone(),
        "HTTP/2" => pyo3::intern!(py, "HTTP/2").clone(),
        "HTTP/3" => pyo3::intern!(py, "HTTP/3").clone(),
        _ => PyString::new(py, ver),
    }
}

static NEXT_SYNTHETIC_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Ensure a freelist-recycled GC-capable PyO3 instance is tracked by CPython's cyclic GC.
///
/// Under GIL-enabled builds (`not(Py_GIL_DISABLED)`), instances recycled through PyO3's
/// freelist start untracked (`PyObject_Init`). Calling this before exposing or retaining
/// outgoing Python references guarantees CPython's cyclic GC discovers reference cycles.
/// Free-threaded builds have no freelist, so every instance is already tracked there.
#[inline]
pub(crate) fn ensure_gc_tracked<T: pyo3::PyClass>(obj: &Bound<'_, T>) {
    #[cfg(not(Py_GIL_DISABLED))]
    // SAFETY: `obj` is a live GC-capable `#[pyclass]` instance in this module (`__traverse__`
    // sets `Py_TPFLAGS_HAVE_GC`) attached to the GIL. Checking `PyObject_GC_IsTracked` before
    // `PyObject_GC_Track` avoids double-tracking already-tracked instances.
    unsafe {
        if ffi::PyObject_GC_IsTracked(obj.as_ptr()) == 0 {
            ffi::PyObject_GC_Track(obj.as_ptr().cast());
        }
    }
    #[cfg(Py_GIL_DISABLED)]
    let _ = obj;
}

/// Allocate a GC-capable `#[pyclass]` instance and ensure freelist-recycled slots are tracked.
#[inline]
pub(crate) fn new_gc_tracked<T>(py: Python<'_>, value: T) -> PyResult<Bound<'_, T>>
where
    T: pyo3::PyClass,
    pyo3::PyClassInitializer<T>: From<T>,
{
    let bound = Bound::new(py, value)?;
    ensure_gc_tracked(&bound);
    Ok(bound)
}

pub type MultipartPartPyTuple = (String, Option<String>, Option<String>, Py<PyAny>, bool);

fn multipart_error_to_py(err: MultipartError) -> PyErr {
    match err {
        MultipartError::TooManyFields { .. }
        | MultipartError::FileTooLarge { .. }
        | MultipartError::TotalSizeTooLarge { .. } => {
            pyo3::exceptions::PyValueError::new_err(format!("multipart_limit: {err}"))
        }
        MultipartError::MissingBoundary | MultipartError::Malformed(_) => {
            pyo3::exceptions::PyValueError::new_err(err.to_string())
        }
    }
}

fn parsed_multipart_to_py(py: Python<'_>, parsed: ParsedMultipart) -> Vec<MultipartPartPyTuple> {
    parsed
        .parts
        .into_iter()
        .map(|part| {
            let (value, is_file) = match part.value {
                MultipartPartValue::Text(text) => {
                    (PyString::new(py, &text).into_any().unbind(), false)
                }
                MultipartPartValue::File(bytes) => {
                    (PyBytes::new(py, &bytes).into_any().unbind(), true)
                }
            };
            (part.name, part.filename, part.content_type, value, is_file)
        })
        .collect()
}

/// Parse a `multipart/form-data` byte buffer in Rust with the GIL released.
#[pyfunction]
#[pyo3(signature = (body, content_type, max_fields=128, max_file_size=16_777_216, max_total_size=33_554_432))]
pub fn parse_multipart_body(
    py: Python<'_>,
    body: &Bound<'_, PyAny>,
    content_type: &str,
    max_fields: usize,
    max_file_size: usize,
    max_total_size: usize,
) -> PyResult<Vec<MultipartPartPyTuple>> {
    let body_bytes = if let Ok(py_bytes) = body.cast::<PyBytes>() {
        crate::transport::extract_pybytes_into_bytes(py_bytes)
    } else {
        crate::response::extract_byte_buffer(py, body)?
    };
    let limits = MultipartLimits {
        max_fields,
        max_file_size,
        max_total_size,
    };
    let parsed = py
        .detach(|| parse_multipart_core_sync(body_bytes, content_type, &limits))
        .map_err(multipart_error_to_py)?;
    Ok(parsed_multipart_to_py(py, parsed))
}

#[inline]
fn next_synthetic_request_id() -> u64 {
    loop {
        let id = NEXT_SYNTHETIC_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

/// Zero-object request proxy backed by a shared [`BatchSnapshot`].
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "Request", frozen, freelist = 128, immutable_type, weakref)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "Request", frozen, immutable_type, weakref)
)]
pub struct Request {
    pub(crate) batch: Arc<BatchSnapshot>,
    pub(crate) index: usize,
    state: OnceLock<Py<PyDict>>,
    app: OnceLock<Py<PyAny>>,
}

impl Request {
    /// Create a new request proxy pointing to `index` in `batch`.
    pub fn new(batch: Arc<BatchSnapshot>, index: usize) -> Self {
        Self {
            batch,
            index,
            state: OnceLock::new(),
            app: OnceLock::new(),
        }
    }

    fn into_bound_with_app<'py>(
        py: Python<'py>,
        batch: Arc<BatchSnapshot>,
        index: usize,
        app: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
        let req = Self::new(batch, index);
        let has_app = if let Some(app_obj) = app {
            let _ = req.app.set(app_obj);
            true
        } else {
            false
        };
        let bound = Bound::new(py, req)?;
        if has_app {
            ensure_gc_tracked(&bound);
        }
        Ok(bound)
    }

    pub fn get_headers(&self) -> Headers {
        Headers::from_snapshot(Arc::clone(&self.batch), self.index)
    }
}

/// Shared synthetic batch builder for standalone request proxies and protocol scopes.
pub struct SyntheticRequest;

impl SyntheticRequest {
    #[inline]
    pub fn method_tag(method: &str) -> u8 {
        method_tag_from_str(method)
    }

    #[inline]
    pub fn http_version_tag(http_version: &str) -> u8 {
        match http_version {
            "1" | "1.0" => 0,
            "1.1" => 1,
            "2" | "2.0" => 2,
            "3" | "3.0" => 3,
            _ => 1,
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "builder mirrors TransportNode fields directly across standalone request tests and scopes"
    )]
    pub fn build(
        method: &str,
        path: &str,
        query: Option<&str>,
        headers_raw: &[u8],
        body: &[u8],
        correlation_id: u64,
        handler_id: u64,
        http_version: &str,
    ) -> Arc<BatchSnapshot> {
        Self::build_with_path_params(
            method,
            path,
            query,
            headers_raw,
            body,
            correlation_id,
            handler_id,
            http_version,
            0,
            b"",
            None,
        )
    }

    /// Build a one-node batch carrying optional router path parameters
    /// ([`vertebra_core::transport::encode_path_params`] format) and optional peer address.
    #[allow(
        clippy::too_many_arguments,
        reason = "builder mirrors TransportNode fields directly without allocating an options wrapper"
    )]
    pub fn build_with_path_params(
        method: &str,
        path: &str,
        query: Option<&str>,
        headers_raw: &[u8],
        body: &[u8],
        correlation_id: u64,
        handler_id: u64,
        http_version: &str,
        request_flags: u8,
        path_params_raw: &[u8],
        peer_addr: Option<std::net::SocketAddr>,
    ) -> Arc<BatchSnapshot> {
        let (clean_path, clean_query) = match query {
            Some(q) => (path, q),
            None => path.split_once('?').unwrap_or((path, "")),
        };
        let path_bytes = clean_path.as_bytes();
        let query_bytes = clean_query.as_bytes();
        let (peer_buf, peer_len) = encode_peer_addr(peer_addr);
        let method_tag = Self::method_tag(method);
        let custom_method_bytes: &[u8] = if method_tag == METHOD_TAG_CUSTOM {
            let raw = method.as_bytes();
            &raw[..raw.len().min(MAX_CUSTOM_METHOD_LEN)]
        } else {
            b""
        };
        let mut slab = Vec::with_capacity(
            path_bytes.len()
                + query_bytes.len()
                + headers_raw.len()
                + body.len()
                + path_params_raw.len()
                + peer_len as usize
                + custom_method_bytes.len(),
        );

        let path_offset = 0u32;
        let path_len = path_bytes.len() as u32;
        slab.extend_from_slice(path_bytes);

        let query_offset = slab.len() as u32;
        let query_len = query_bytes.len() as u32;
        slab.extend_from_slice(query_bytes);

        let headers_offset = slab.len() as u32;
        let headers_len = headers_raw.len() as u32;
        slab.extend_from_slice(headers_raw);

        let body_offset = slab.len() as u32;
        let body_len = body.len() as u32;
        slab.extend_from_slice(body);
        slab.extend_from_slice(path_params_raw);
        if peer_len > 0 {
            slab.extend_from_slice(&peer_buf[..peer_len as usize]);
        }
        slab.extend_from_slice(custom_method_bytes);

        let node = TransportNode {
            method_tag,
            http_version_tag: Self::http_version_tag(http_version),
            request_flags,
            peer_addr_len: peer_len,
            path_params_len: path_params_raw.len() as u32,
            handler_id,
            correlation_id,
            path_offset,
            path_len,
            query_offset,
            query_len,
            headers_offset,
            headers_len,
            body_offset,
            body_len,
            custom_method_len: custom_method_bytes.len() as u8,
            _reserved: [0; 7],
        };

        Arc::new(BatchSnapshot::new(slab, vec![node]))
    }
}

#[pymethods]
impl Request {
    /// Construct a single-node `Request` from raw method, path, and body bytes.
    ///
    /// Header names are lowercased, as the HTTP/1.1, HTTP/2, and HTTP/3 ingress delivers
    /// them, so `headers` keys are lowercase for every request. When `request_id` is `None`,
    /// a monotonically increasing non-zero identifier is assigned automatically; explicit
    /// values (including `0`) are preserved verbatim. `tls=True` marks the request as
    /// received over TLS, so its protocol scopes report `https`. `path_params` stands in for
    /// the parameters the ingress router matches. `client` attaches a `(ip, port)` peer
    /// address exposed through `Request.client` and protocol scopes. `http_version` sets
    /// the version the request reports: `"1.0"`, `"1.1"`, `"2"`, or `"3"`; any other value
    /// raises `ValueError`.
    #[staticmethod]
    #[pyo3(signature = (method, path, body=None, request_id=None, handler_id=1, headers=None, *, tls=false, path_params=None, app=None, client=None, http_version="1.1"))]
    pub fn from_parts<'py>(
        py: Python<'py>,
        method: &str,
        path: &str,
        body: Option<&Bound<'py, PyAny>>,
        request_id: Option<u64>,
        handler_id: u64,
        headers: Option<Bound<'py, PyAny>>,
        tls: bool,
        path_params: Option<&Bound<'py, PyDict>>,
        app: Option<Py<PyAny>>,
        client: Option<(String, u16)>,
        http_version: &str,
    ) -> PyResult<Bound<'py, Self>> {
        if !matches!(http_version, "1.0" | "1.1" | "2" | "3") {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "unsupported http_version {http_version:?}; expected \"1.0\", \"1.1\", \"2\", or \"3\""
            )));
        }
        if method_tag_from_str(method) == METHOD_TAG_CUSTOM && method.len() > MAX_CUSTOM_METHOD_LEN
        {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "custom HTTP method length {} exceeds maximum of {MAX_CUSTOM_METHOD_LEN} bytes",
                method.len()
            )));
        }
        let request_id = request_id.unwrap_or_else(next_synthetic_request_id);
        let body_bytes = match body {
            Some(b) => crate::response::extract_buffer_bytes(py, b)?,
            None => Bytes::new(),
        };

        let raw_headers =
            crate::headers::encode_py_headers_compact_smallvec(headers.as_ref(), true)?;

        let raw_params = match path_params {
            Some(params) => {
                let pairs = params
                    .iter()
                    .map(|(name, value)| {
                        Ok((name.extract::<String>()?, value.extract::<String>()?))
                    })
                    .collect::<PyResult<Vec<(String, String)>>>()?;
                encode_path_params(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str())))
            }
            None => Bytes::new(),
        };

        let peer_addr = match client {
            Some((ip_raw, port)) => {
                let ip: std::net::IpAddr = ip_raw.parse().map_err(|_| {
                    pyo3::exceptions::PyValueError::new_err(format!(
                        "invalid client IP address: {ip_raw:?}"
                    ))
                })?;
                Some(std::net::SocketAddr::new(ip, port))
            }
            None => None,
        };

        let snapshot = SyntheticRequest::build_with_path_params(
            method,
            path,
            None,
            &raw_headers,
            &body_bytes,
            request_id,
            handler_id,
            http_version,
            if tls {
                vertebra_core::transport::NODE_FLAG_TLS
            } else {
                0
            },
            &raw_params,
            peer_addr,
        );

        Self::into_bound_with_app(py, snapshot, 0, app)
    }

    #[getter]
    fn method<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        let name = self.batch.method(self.index);
        intern_http_method(py, name)
    }

    #[getter]
    fn path<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        let path = normalize_request_path(self.batch.path(self.index));
        crate::headers::wire_str(py, path.as_bytes())
    }

    #[getter]
    fn raw_path<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        let path = self.batch.path(self.index).as_bytes();
        PyBytes::new(py, path)
    }

    #[getter]
    fn query<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyString>>> {
        self.batch
            .query(self.index)
            .map(|q| crate::headers::wire_str(py, q.as_bytes()))
            .transpose()
    }

    #[getter]
    fn raw_query<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        let query = self.batch.query(self.index).unwrap_or("");
        PyBytes::new(py, query.as_bytes())
    }

    #[getter]
    fn body<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        let slice = self.batch.body(self.index);
        if slice.is_empty() {
            None
        } else {
            Some(PyBytes::new(py, slice))
        }
    }

    /// Return a zero-copy read-only Python `memoryview` anchored to this `Request`.
    #[getter]
    pub fn body_view(slf: Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        // SAFETY: `py` witnesses the attached GIL, `slf.as_ptr()` is a valid borrowed `Request`
        // implementing PEP 3118 (`__getbuffer__`), and on non-null return `PyMemoryView_FromObject`
        // yields a fresh owned `PyObject*` whose reference `Bound::from_owned_ptr` adopts.
        unsafe {
            let mv = ffi::PyMemoryView_FromObject(slf.as_ptr());
            if mv.is_null() {
                return Err(PyErr::fetch(py));
            }
            Ok(Bound::from_owned_ptr(py, mv).unbind())
        }
    }

    /// Decode this request's body directly from its SHM PEP 3118 buffer via `msgspec` without a `PyBytes` copy.
    #[pyo3(signature = (target_type=None, format="json"))]
    pub fn decode_msgspec<'py>(
        slf: Bound<'py, Self>,
        target_type: Option<&Bound<'py, PyAny>>,
        format: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        crate::msgspec_bridge::decode_msgspec_from_buffer(slf.as_any(), target_type, format)
    }

    /// Decode this request's body directly from its SHM PEP 3118 buffer via a pre-compiled decoder callable without a `PyBytes` copy.
    pub fn decode_with<'py>(
        slf: Bound<'py, Self>,
        decoder: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        crate::msgspec_bridge::decode_with_from_buffer(slf.as_any(), decoder)
    }

    /// Decode this request's body directly from its SHM PEP 3118 buffer via `pydantic-core` `validate_json`.
    pub fn decode_pydantic_json<'py>(
        slf: Bound<'py, Self>,
        validator_or_type: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let req = slf.get();
        let slice = req.batch.body(req.index);
        crate::msgspec_bridge::decode_pydantic_from_buffer(slf.as_any(), validator_or_type, slice)
    }

    /// Decode a unary 5-byte LPM gRPC request body directly from the SHM slice in zero copy (`msgspec`, `pydantic`, or Protobuf).
    #[pyo3(signature = (target_type=None, format="msgpack"))]
    pub fn decode_grpc<'py>(
        slf: Bound<'py, Self>,
        target_type: Option<&Bound<'py, PyAny>>,
        format: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let req = slf.get();
        let slice = req.batch.body(req.index);
        crate::msgspec_bridge::decode_grpc_unary_from_buffer(
            slf.as_any(),
            slice,
            target_type,
            format,
        )
    }

    /// Decode all concatenated 5-byte LPM gRPC frames in this request's SHM body into a Python `list` in zero copy.
    #[pyo3(signature = (target_type=None, format="msgpack"))]
    pub fn decode_grpc_frames<'py>(
        slf: Bound<'py, Self>,
        target_type: Option<&Bound<'py, PyAny>>,
        format: &str,
    ) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        let req = slf.get();
        let slice = req.batch.body(req.index);
        crate::msgspec_bridge::decode_grpc_frames_from_buffer(
            slf.as_any(),
            slice,
            target_type,
            format,
        )
    }

    /// Parse this request's `multipart/form-data` body in Rust with the GIL released.
    #[pyo3(signature = (max_fields=128, max_file_size=16_777_216, max_total_size=33_554_432))]
    pub fn parse_multipart(
        &self,
        py: Python<'_>,
        max_fields: usize,
        max_file_size: usize,
        max_total_size: usize,
    ) -> PyResult<Vec<MultipartPartPyTuple>> {
        let limits = MultipartLimits {
            max_fields,
            max_file_size,
            max_total_size,
        };
        let parsed = py
            .detach(|| {
                let mut content_type: Option<&str> = None;
                for (name, value) in iter_raw_headers(self.batch.headers_raw(self.index)) {
                    if name.eq_ignore_ascii_case(b"content-type") {
                        let ct = std::str::from_utf8(value).map_err(|_| {
                            MultipartError::Malformed(
                                "invalid UTF-8 in Content-Type header".to_string(),
                            )
                        })?;
                        content_type = Some(ct);
                        break;
                    }
                }
                let body_bytes = self.batch.body_bytes_owned(self.index);
                parse_multipart_core_sync(body_bytes, content_type.unwrap_or(""), &limits)
            })
            .map_err(multipart_error_to_py)?;
        Ok(parsed_multipart_to_py(py, parsed))
    }

    // SAFETY: Invoked by CPython's buffer protocol with the GIL attached (`slf` is a live
    // `Request` and `view` is a valid non-null `Py_buffer*`). `PyBuffer_FillInfo` sets `(*view).obj`
    // to an incremented owning reference to `slf`, pinning `self.batch` (`Arc<BatchSnapshot>`)
    // until `__releasebuffer__` / `PyBuffer_Release` even when `slice` is empty (dangling non-null ptr).
    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: std::os::raw::c_int,
    ) -> PyResult<()> {
        let py = slf.py();
        let req = slf.get();
        let slice = req.batch.body(req.index);
        let ptr = if slice.is_empty() {
            std::ptr::NonNull::<u8>::dangling().as_ptr()
        } else {
            slice.as_ptr()
        };
        // SAFETY: Caller guarantees `view` is a valid non-null `Py_buffer*` and `slf` is attached to `py`.
        let ret = unsafe {
            ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                ptr as *mut std::os::raw::c_void,
                slice.len() as ffi::Py_ssize_t,
                1,
                flags,
            )
        };
        if ret == -1 {
            return Err(PyErr::fetch(py));
        }
        Ok(())
    }

    // SAFETY: Paired PEP 3118 release hook invoked by CPython on `PyBuffer_Release`; `Request`
    // holds no per-view heap allocation and `(*view).obj` drop decrefs the pinned exporter.
    unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer) {}

    #[getter]
    fn handler_id(&self) -> u64 {
        self.batch.node(self.index).handler_id
    }

    /// Protocol flags for this request's batch.
    #[getter]
    fn flags(&self) -> u32 {
        self.batch.flags()
    }

    #[getter]
    fn request_id(&self) -> u64 {
        self.batch.node(self.index).correlation_id
    }

    /// Mutable per-request dictionary allocated lazily on first access.
    #[getter]
    fn state<'py>(slf: Bound<'py, Self>) -> Bound<'py, PyDict> {
        let py = slf.py();
        ensure_gc_tracked(&slf);
        slf.get()
            .state
            .get_or_init_py_attached(py, || PyDict::new(py).unbind())
            .bind(py)
            .clone()
    }

    /// Return the application serving this request, or `None` when the request has none bound.
    ///
    /// A handler in a mounted `Vertebra` app sees the mounted app; middleware sees the app it
    /// belongs to.
    #[getter]
    fn app<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyAny>> {
        self.app.get().map(|app| app.bind(py).clone())
    }

    /// Bind the owning Vertebra application once for `url_for()` resolution.
    #[pyo3(signature = (app))]
    fn _bind_app(slf: &Bound<'_, Self>, app: Py<PyAny>) {
        if slf.get().app.set(app).is_ok() {
            ensure_gc_tracked(slf);
        }
    }

    /// Reverse-resolve a named route on the bound Vertebra application.
    #[pyo3(signature = (name, **path_params))]
    fn url_for<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        path_params: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let app = self.app.get().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err(
                "Request is not bound to a Vertebra application",
            )
        })?;
        app.bind(py)
            .call_method(pyo3::intern!(py, "route_reverse"), (name,), path_params)
    }

    /// Report the lazily created state dictionary and bound application to the cyclic GC.
    ///
    /// There is deliberately no `__clear__`: `state` is an exact `dict` whose own `tp_clear`
    /// breaks cycles through request state, and `app` is a Python application object whose own
    /// `tp_clear` breaks cycles through application references, while clearing here would wipe
    /// state that callers still hold a reference to.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(self.state.get())?;
        visit.call(self.app.get())
    }

    #[getter]
    fn http_version<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        let version = self.batch.node(self.index).http_version();
        intern_http_version(py, version)
    }

    /// Return a lazy zero-copy `Headers` view backed by this request's [`BatchSnapshot`].
    ///
    /// Retaining the returned `Headers` object (or an iterator over it) beyond the request keeps
    /// the entire batch snapshot alive, including its shared-memory slot. Use `headers_dict()` or
    /// `headers.as_dict()` when header values must outlive the request.
    #[getter]
    fn headers(&self) -> Headers {
        self.get_headers()
    }

    /// Return the request headers as a new `dict` with lowercase keys.
    ///
    /// Equal to `headers.as_dict()`, built straight from the request slot without allocating a
    /// `Headers` view or retaining the batch snapshot.
    fn headers_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        compact_pairs_dict(py, self.batch.headers_raw(self.index))
    }

    /// Path parameters the ingress router matched, as a new `dict` per access.
    ///
    /// Values are percent-encoded exactly as they appear in `path`. Mounted
    /// sub-application routes and requests built without parameters return `{}`.
    #[getter]
    fn path_params<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        path_params_dict(py, self.batch.path_params_raw(self.index))
    }

    /// Return a lazy ASGI scope backed by this request's snapshot slot.
    #[pyo3(signature = (root_path=None))]
    fn asgi_scope<'py>(
        &self,
        py: Python<'py>,
        root_path: Option<String>,
    ) -> PyResult<Bound<'py, AsgiScope>> {
        let shared_root = match root_path {
            Some(r) if !r.is_empty() => Arc::from(r),
            _ => crate::asgi::scope::empty_root_path(),
        };
        new_gc_tracked(
            py,
            AsgiScope::new_with_shared_root(Arc::clone(&self.batch), self.index, shared_root),
        )
    }

    /// Return a lazy WSGI environ backed by this request's snapshot slot.
    #[pyo3(signature = (server_name=None, server_port=None, url_scheme=None, *, root_path=""))]
    fn wsgi_environ<'py>(
        &self,
        py: Python<'py>,
        server_name: Option<String>,
        server_port: Option<u16>,
        url_scheme: Option<String>,
        root_path: &str,
    ) -> PyResult<Bound<'py, WsgiEnviron>> {
        if root_path.is_empty()
            && server_name.is_none()
            && server_port.is_none()
            && url_scheme.is_none()
        {
            return new_gc_tracked(
                py,
                WsgiEnviron::with_config(
                    Arc::clone(&self.batch),
                    self.index,
                    crate::wsgi::environ::default_wsgi_config(),
                ),
            );
        }
        let root = crate::headers::concrete_root_path(self.batch.path(self.index), root_path);
        new_gc_tracked(
            py,
            WsgiEnviron::with_root_path(
                Arc::clone(&self.batch),
                self.index,
                root.into_owned(),
                server_name.unwrap_or_else(|| "localhost".to_string()),
                server_port.unwrap_or(8000),
                url_scheme.unwrap_or_else(|| "http".to_string()),
            ),
        )
    }

    /// Return an RSGI 2.0 scope backed by this request's snapshot slot.
    #[pyo3(signature = (scheme="http", server="127.0.0.1:8000", client="127.0.0.1:0", root_path=""))]
    fn rsgi_scope(&self, scheme: &str, server: &str, client: &str, root_path: &str) -> RsgiScope {
        RsgiScope::from_batch(
            &self.batch,
            self.index,
            "http",
            scheme,
            server,
            client,
            root_path,
        )
    }

    /// Connected client `(ip, port)` when propagated from ingress, otherwise `None`.
    #[getter]
    fn client<'py>(&self, py: Python<'py>) -> PyResult<Option<(Bound<'py, PyString>, u16)>> {
        self.batch
            .peer_addr(self.index)
            .map(|addr| Ok((crate::headers::format_ip_py(py, addr.ip())?, addr.port())))
            .transpose()
    }

    /// URL scheme (`"https"` when TLS is active, otherwise `"http"`).
    #[getter]
    fn scheme<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        if self.batch.node(self.index).is_tls() {
            pyo3::intern!(py, "https").clone()
        } else {
            pyo3::intern!(py, "http").clone()
        }
    }

    /// Request `Host` header value, or `""` when absent.
    #[getter]
    fn host<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        let raw = self.batch.headers_raw(self.index);
        for (name, value) in iter_raw_headers(raw) {
            if name.eq_ignore_ascii_case(b"host") {
                return wire_str(py, value);
            }
        }
        Ok(pyo3::intern!(py, "").clone())
    }

    /// Return a native RSGI 2.0 HTTP protocol handler for this request.
    fn rsgi_protocol<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, RsgiHttpProtocol>> {
        new_gc_tracked(
            py,
            RsgiHttpProtocol::from_batch(Arc::clone(&self.batch), self.index, false, false, None),
        )
    }

    /// Return a native synchronous RSGI 2.0 HTTP protocol handler for this request.
    fn rsgi_sync_protocol<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, RsgiSyncHttpProtocol>> {
        Bound::new(
            py,
            RsgiSyncHttpProtocol::from_batch(Arc::clone(&self.batch), self.index, false, false),
        )
    }

    fn as_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        d.set_item("method", self.method(py))?;
        d.set_item("path", self.path(py)?)?;
        d.set_item("query", self.query(py)?)?;
        d.set_item("body", self.body(py))?;
        d.set_item("handler_id", self.handler_id())?;
        d.set_item("request_id", self.request_id())?;
        Ok(d)
    }

    fn __repr__(&self) -> String {
        let n = self.batch.node(self.index);
        format!(
            "Request(method={:?}, path={:?}, handler_id={}, request_id={})",
            self.batch.method(self.index),
            self.batch.path(self.index),
            n.handler_id,
            n.correlation_id,
        )
    }
}

/// Vectorized container for a sealed request batch.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RequestBatch", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "RequestBatch", immutable_type))]
pub struct RequestBatch {
    pub(crate) snapshot: Arc<BatchSnapshot>,
    app: OnceLock<Py<PyAny>>,
}

impl RequestBatch {
    /// Create a new vectorized request batch over `snapshot`.
    pub(crate) fn new(snapshot: Arc<BatchSnapshot>) -> Self {
        Self {
            snapshot,
            app: OnceLock::new(),
        }
    }
}

#[pymethods]
impl RequestBatch {
    pub fn __len__(&self) -> usize {
        self.snapshot.len()
    }

    pub fn __getitem__<'py>(&self, py: Python<'py>, index: usize) -> PyResult<Bound<'py, Request>> {
        if index >= self.snapshot.len() {
            return Err(pyo3::exceptions::PyIndexError::new_err(
                "batch index out of range",
            ));
        }
        let app = self.app.get().map(|app| app.clone_ref(py));
        Request::into_bound_with_app(py, Arc::clone(&self.snapshot), index, app)
    }

    pub fn __iter__<'py>(slf: PyRef<'py, Self>) -> PyResult<Bound<'py, RequestBatchIterator>> {
        let py = slf.py();
        let app = slf.app.get().map(|app| app.clone_ref(py));
        let has_app = app.is_some();
        let bound = Bound::new(
            py,
            RequestBatchIterator {
                snapshot: Arc::clone(&slf.snapshot),
                index: 0,
                app,
            },
        )?;
        if has_app {
            ensure_gc_tracked(&bound);
        }
        Ok(bound)
    }

    /// Bind the owning Vertebra application once so every yielded `Request` inherits it.
    #[pyo3(signature = (app))]
    pub fn _bind_app(slf: &Bound<'_, Self>, app: Py<PyAny>) {
        let res = slf.borrow().app.set(app);
        if res.is_ok() {
            ensure_gc_tracked(slf);
        }
    }

    /// Report whether any request in this batch targets a reserved ingress handler ID.
    #[inline]
    pub fn has_reserved(&self) -> bool {
        self.snapshot.has_reserved()
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(self.app.get())
    }

    fn __clear__(&mut self) {
        let _ = self.app.take();
    }
}

/// Iterator over requests in a `RequestBatch`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RequestBatchIterator", freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RequestBatchIterator", immutable_type)
)]
pub struct RequestBatchIterator {
    snapshot: Arc<BatchSnapshot>,
    index: usize,
    app: Option<Py<PyAny>>,
}

#[pymethods]
impl RequestBatchIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, Request>>> {
        if self.index < self.snapshot.len() {
            let app = self.app.as_ref().map(|app| app.clone_ref(py));
            let req =
                Request::into_bound_with_app(py, Arc::clone(&self.snapshot), self.index, app)?;
            self.index += 1;
            Ok(Some(req))
        } else {
            Ok(None)
        }
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.app)
    }

    fn __clear__(&mut self) {
        self.app = None;
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use super::*;

    #[test]
    fn request_batch_bind_app_propagates_to_getitem_and_iter_and_collects_cycles() {
        Python::attach(|py| {
            let snapshot = SyntheticRequest::build("GET", "/hello", None, b"", b"", 1, 1, "1.1");
            for _ in 0..16 {
                let b = Bound::new(py, RequestBatch::new(Arc::clone(&snapshot))).unwrap();
                let _ = b.call_method1("__getitem__", (0usize,)).unwrap();
                let it = b.call_method0("__iter__").unwrap();
                let _ = it.call_method0("__next__").unwrap();
            }

            let locals = PyDict::new(py);
            let unbound_batch = Bound::new(py, RequestBatch::new(Arc::clone(&snapshot))).unwrap();
            let bound_batch = Bound::new(py, RequestBatch::new(snapshot)).unwrap();
            locals.set_item("unbound_batch", unbound_batch).unwrap();
            locals.set_item("bound_batch", bound_batch).unwrap();
            locals
                .set_item("Request", py.get_type::<Request>())
                .unwrap();

            let script = CString::new(
                r#"
import gc
import weakref

class DummyApp:
    def __init__(self, prefix):
        self.prefix = prefix
        self.refs = []

    def route_reverse(self, name, **path_params):
        parts = "/".join(f"{k}={v}" for k, v in sorted(path_params.items()))
        return f"{self.prefix}/{name}/{parts}" if parts else f"{self.prefix}/{name}"

for req in (unbound_batch[0], next(iter(unbound_batch)), Request.from_parts("GET", "/"), Request.from_parts("GET", "/", app=None)):
    assert req.app is None
    try:
        req.url_for("home")
        raise AssertionError("expected RuntimeError for unbound request")
    except RuntimeError as exc:
        assert "not bound" in str(exc)

app = DummyApp("/v1")
other = DummyApp("/v2")
bound_batch._bind_app(app)
bound_batch._bind_app(other)

indexed = bound_batch[0]
batch_iter = iter(bound_batch)
iterated = next(batch_iter)
from_parts_req = Request.from_parts("GET", "/users/9", app=app)

assert indexed.app is app
assert iterated.app is app
assert from_parts_req.app is app
assert indexed.url_for("health") == "/v1/health"
assert indexed.url_for("user", id=42) == "/v1/user/id=42"
assert iterated.url_for("user", id=7) == "/v1/user/id=7"
assert from_parts_req.url_for("user", id=9) == "/v1/user/id=9"

app.refs.extend([bound_batch, batch_iter, indexed, iterated, from_parts_req])
indexed.state["app"] = app
app_ref = weakref.ref(app)
req_ref = weakref.ref(indexed)
from_parts_ref = weakref.ref(from_parts_req)

del bound_batch, batch_iter, indexed, iterated, from_parts_req, app
gc.collect()

assert app_ref() is None
assert req_ref() is None
assert from_parts_ref() is None
"#,
            )
            .unwrap();

            py.run(script.as_c_str(), None, Some(&locals)).unwrap();
        });
    }

    #[test]
    fn request_from_parts_client_scheme_and_host_getters() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("Request", py.get_type::<Request>())
                .unwrap();

            let script = CString::new(
                r#"
req_plain = Request.from_parts("GET", "/items?a=1")
assert req_plain.client is None
assert req_plain.scheme == "http"
assert req_plain.host == ""

req_v4 = Request.from_parts(
    "POST",
    "/items",
    b"hi",
    headers=[("Host", "api.example.com:8443")],
    tls=True,
    client=("203.0.113.5", 54321),
)
assert req_v4.client == ("203.0.113.5", 54321)
assert req_v4.scheme == "https"
assert req_v4.host == "api.example.com:8443"
assert req_v4.asgi_scope()["client"] == ("203.0.113.5", 54321)

req_v6 = Request.from_parts(
    "GET",
    "/v6",
    headers=[("host", "[::1]:8000")],
    client=("::1", 9000),
)
assert req_v6.client == ("::1", 9000)
assert req_v6.scheme == "http"
assert req_v6.host == "[::1]:8000"

try:
    Request.from_parts("GET", "/", client=("not-an-ip", 80))
    raise AssertionError("expected ValueError for invalid client IP")
except ValueError:
    pass
"#,
            )
            .unwrap();

            py.run(script.as_c_str(), None, Some(&locals)).unwrap();
        });
    }

    #[test]
    fn request_from_parts_custom_methods_and_path_normalization() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("Request", py.get_type::<Request>())
                .unwrap();

            let script = CString::new(
                r#"
req_custom = Request.from_parts("PROPFIND", "/dav/doc")
assert req_custom.method == "PROPFIND"
assert "PROPFIND" in repr(req_custom)

req_custom_peer = Request.from_parts(
    "PROPFIND",
    "/dav/doc",
    path_params={"item": "doc"},
    client=("203.0.113.5", 54321),
)
assert req_custom_peer.method == "PROPFIND"
assert req_custom_peer.client == ("203.0.113.5", 54321)
assert req_custom_peer.path_params == {"item": "doc"}

req_trace = Request.from_parts("TRACE", "/diag")
assert req_trace.method == "TRACE"

req_connect = Request.from_parts("CONNECT", "/tunnel")
assert req_connect.method == "CONNECT"

try:
    Request.from_parts("X" * 65, "/dav")
    raise AssertionError("expected ValueError for overlong custom method")
except ValueError:
    pass

req_norm = Request.from_parts("GET", "/users//42/")
assert req_norm.path == "/users/42"
assert req_norm.raw_path == b"/users//42/"

req_root = Request.from_parts("GET", "///")
assert req_root.path == "/"
assert req_root.raw_path == b"///"

req_clean = Request.from_parts("GET", "/users/42")
assert req_clean.path == "/users/42"
assert req_clean.raw_path == b"/users/42"
"#,
            )
            .unwrap();

            py.run(script.as_c_str(), None, Some(&locals)).unwrap();
        });
    }

    #[test]
    fn synthetic_request_encodes_custom_method_and_standard_tags() {
        let addr: std::net::SocketAddr = "203.0.113.5:54321".parse().unwrap();
        let params = encode_path_params([("id", "42")]);
        let custom = SyntheticRequest::build_with_path_params(
            "PROPFIND",
            "/dav/doc",
            None,
            b"",
            b"body",
            1,
            2,
            "1.1",
            0,
            &params,
            Some(addr),
        );
        let node = custom.node(0);
        assert_eq!(node.method_tag, METHOD_TAG_CUSTOM);
        assert_eq!(node.custom_method_len, 8);
        assert_eq!(node._reserved, [0; 7]);
        assert_eq!(custom.method(0), "PROPFIND");
        assert_eq!(custom.peer_addr(0), Some(addr));

        let trace = SyntheticRequest::build_with_path_params(
            "TRACE",
            "/diag",
            None,
            b"",
            b"",
            2,
            2,
            "1.1",
            0,
            b"",
            Some(addr),
        );
        assert_eq!(trace.node(0).method_tag, 7);
        assert_eq!(trace.node(0).custom_method_len, 0);
        assert_eq!(trace.method(0), "TRACE");

        let connect = SyntheticRequest::build_with_path_params(
            "CONNECT",
            "/tunnel",
            None,
            b"",
            b"",
            3,
            2,
            "1.1",
            0,
            b"",
            Some(addr),
        );
        assert_eq!(connect.node(0).method_tag, 8);
        assert_eq!(connect.node(0).custom_method_len, 0);
        assert_eq!(connect.method(0), "CONNECT");

        let long_method = "X".repeat(MAX_CUSTOM_METHOD_LEN + 1);
        let clamped = SyntheticRequest::build(&long_method, "/dav", None, b"", b"", 4, 1, "1.1");
        let clamped_node = clamped.node(0);
        assert_eq!(clamped_node.method_tag, METHOD_TAG_CUSTOM);
        assert_eq!(
            clamped_node.custom_method_len as usize,
            MAX_CUSTOM_METHOD_LEN
        );
        assert_eq!(clamped.method(0).len(), MAX_CUSTOM_METHOD_LEN);
    }

    #[test]
    fn request_parse_multipart_and_module_function() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("Request", py.get_type::<Request>())
                .unwrap();
            locals
                .set_item(
                    "parse_multipart_body",
                    pyo3::wrap_pyfunction!(parse_multipart_body, py).unwrap(),
                )
                .unwrap();

            let script = CString::new(
                r#"
boundary = b"----VertebraPyMultipartBoundary"
ct = f"multipart/form-data; boundary={boundary.decode()}; charset=utf-8"
payload = (
    b"--" + boundary + b"\r\n"
    b'Content-Disposition: form-data; name="title"\r\n\r\n'
    b"hello-world\r\n"
    b"--" + boundary + b"\r\n"
    b'Content-Disposition: form-data; name="raw"\r\n\r\n'
    b"\xff\xfe\x00\r\n"
    b"--" + boundary + b"\r\n"
    b'Content-Disposition: form-data; name="doc"; filename="data.bin"\r\n'
    b"Content-Type: application/octet-stream\r\n\r\n"
    b"\x89PNG\r\n\x1a\n\r\n"
    b"--" + boundary + b"--\r\n"
)

req = Request.from_parts("POST", "/upload", payload, headers=[("Content-Type", ct)])
parts_req = req.parse_multipart()
parts_fn = parse_multipart_body(memoryview(payload), ct)
assert parts_req == parts_fn
assert parts_req == [
    ("title", None, None, "hello-world", False),
    ("raw", None, None, b"\xff\xfe\x00", True),
    ("doc", "data.bin", "application/octet-stream", b"\x89PNG\r\n\x1a\n", True),
]

empty_req = Request.from_parts("POST", "/upload", b"", headers=[("content-type", ct)])
assert empty_req.parse_multipart() == []
assert parse_multipart_body(b"", ct) == []

missing_req = Request.from_parts("POST", "/upload", payload)
for call in (
    lambda: missing_req.parse_multipart(),
    lambda: parse_multipart_body(payload, "multipart/form-data"),
    lambda: parse_multipart_body(b"corrupt", ct),
):
    try:
        call()
        raise AssertionError("expected ValueError for missing/malformed boundary")
    except ValueError as exc:
        assert not str(exc).startswith("multipart_limit:")

for call in (
    lambda: req.parse_multipart(max_fields=2),
    lambda: req.parse_multipart(max_file_size=4),
    lambda: req.parse_multipart(max_total_size=16),
    lambda: parse_multipart_body(payload, ct, max_fields=2),
    lambda: parse_multipart_body(payload, ct, max_file_size=4),
    lambda: parse_multipart_body(payload, ct, max_total_size=16),
):
    try:
        call()
        raise AssertionError("expected ValueError for multipart limit")
    except ValueError as exc:
        assert str(exc).startswith("multipart_limit:")
"#,
            )
            .unwrap();

            py.run(script.as_c_str(), Some(&locals), None).unwrap();
        });
    }
}
