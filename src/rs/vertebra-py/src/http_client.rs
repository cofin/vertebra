//! `SyncHttpClient`, `AsyncHttpClient`, `HttpResponse`, `HttpResponseStream`, and `AWSSigV4`.
//!
//! Clients hold only an `Arc<OutboundClient>`, so one client serves any number of event loops
//! and free-threaded threads. Tokio threads never attach to Python; Python objects are built in
//! the completion mappers on the loop thread.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use vertebra_core::TlsProfile;
use vertebra_core::outbound::provider::{Dialect, ProviderStreamHandle, ProviderStreamOptions};
use vertebra_core::outbound::{
    AddressPolicy, BodyChunks, BufferedResponse, OutboundClient, OutboundClientConfig,
    OutboundError, OutboundRequest, SigV4Credentials, SseDecoder, StreamingResponse,
};

use crate::errors::{HttpExceptionTypes, http_exception_types};
use crate::provider_stream::PyProviderStream;
use crate::{block_on_db, db_runtime_handle, ready_err, ready_ok, spawn_rust_db_task};

const STREAM_BUFFER_BYTES: usize = 1024 * 1024;
const SSE_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Map an [`OutboundError`] to its Python exception.
pub fn outbound_error_to_py(py: Python<'_>, err: OutboundError) -> PyErr {
    match http_exception_types(py) {
        Ok(types) => outbound_error_with(py, types, err),
        Err(err) => err,
    }
}

fn outbound_error_with(py: Python<'_>, types: &HttpExceptionTypes, err: OutboundError) -> PyErr {
    let message = err.to_string();
    let ty = match &err {
        OutboundError::InvalidRequest(_) => return PyValueError::new_err(message),
        OutboundError::Closed => &types.client,
        OutboundError::PoolTimeout => &types.pool_timeout,
        OutboundError::Connect(_) | OutboundError::Protocol(_) => &types.connect,
        OutboundError::Timeout(_) => &types.timeout,
        OutboundError::AddressDenied(_) => &types.address_denied,
        OutboundError::TooLarge { .. } => &types.too_large,
    };
    PyErr::from_type(ty.bind(py).clone(), (message,))
}

fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    if !value.is_finite() || value <= 0.0 {
        return Err(PyValueError::new_err(format!(
            "{name} must be a positive finite number"
        )));
    }
    Duration::try_from_secs_f64(value)
        .map_err(|_| PyValueError::new_err(format!("{name} is out of range for a duration")))
}

fn optional_seconds(name: &str, value: Option<f64>) -> PyResult<Option<Duration>> {
    value.map(|v| seconds(name, v)).transpose()
}

/// Accept an exact `dict`, a mapping, or a sequence of `(name, value)` pairs.
pub(crate) fn extract_headers(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<(String, String)>> {
    let Some(obj) = obj.filter(|o| !o.is_none()) else {
        return Ok(Vec::new());
    };
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut out = Vec::with_capacity(dict.len());
        for (key, value) in dict.iter() {
            out.push((key.extract()?, value.extract()?));
        }
        return Ok(out);
    }
    if obj.hasattr("items")? {
        let mut out = Vec::new();
        for item in obj.call_method0("items")?.try_iter()? {
            out.push(item?.extract::<(String, String)>()?);
        }
        return Ok(out);
    }
    let mut out = Vec::new();
    for item in obj.try_iter()? {
        out.push(item?.extract::<(String, String)>()?);
    }
    Ok(out)
}

/// Copy a `bytes` or buffer-protocol request body into [`Bytes`]; `None` sends no body.
///
/// A `str` body raises `TypeError` because `str` does not export the buffer protocol. The
/// client refuses to pick a text encoding for the caller, so text bodies arrive already encoded
/// and the bytes on the wire match what the caller set in `content-type`.
fn extract_body(py: Python<'_>, body: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Bytes>> {
    let Some(body) = body.filter(|b| !b.is_none()) else {
        return Ok(None);
    };
    if let Ok(bytes) = body.cast_exact::<PyBytes>() {
        return Ok(Some(crate::transport::extract_pybytes_into_bytes(bytes)));
    }
    let buffer = PyBuffer::<u8>::get(body)?;
    Ok(Some(Bytes::from(crate::response::copy_pybuffer_to_vec(
        py, body, &buffer,
    )?)))
}

fn parse_method(method: &str) -> PyResult<http::Method> {
    http::Method::from_bytes(method.to_ascii_uppercase().as_bytes())
        .map_err(|_| PyValueError::new_err(format!("invalid HTTP method {method:?}")))
}

fn build_config(
    http2: bool,
    http2_prior_knowledge: bool,
    max_connections: usize,
    pool_max_idle_per_host: usize,
    pool_idle_timeout_s: f64,
    pool_timeout_s: f64,
    connect_timeout_s: f64,
    read_timeout_s: f64,
    timeout_s: Option<f64>,
    http2_keep_alive_interval_s: Option<f64>,
    follow_redirects: bool,
    max_redirects: usize,
    max_response_bytes: usize,
    default_headers: Option<&Bound<'_, PyAny>>,
    trust_env: bool,
    ca_certificates: Option<Vec<u8>>,
    address_policy: &str,
    user_agent: Option<String>,
    tls_profile: &str,
) -> PyResult<OutboundClientConfig> {
    if max_connections == 0 {
        return Err(PyValueError::new_err("max_connections must be positive"));
    }
    let tls_profile =
        TlsProfile::parse(tls_profile).map_err(|err| PyValueError::new_err(err.to_string()))?;
    Ok(OutboundClientConfig {
        http2,
        http2_prior_knowledge,
        max_connections,
        pool_max_idle_per_host,
        pool_idle_timeout: seconds("pool_idle_timeout_s", pool_idle_timeout_s)?,
        pool_timeout: seconds("pool_timeout_s", pool_timeout_s)?,
        connect_timeout: seconds("connect_timeout_s", connect_timeout_s)?,
        read_timeout: seconds("read_timeout_s", read_timeout_s)?,
        timeout: optional_seconds("timeout_s", timeout_s)?,
        http2_keep_alive_interval: optional_seconds(
            "http2_keep_alive_interval_s",
            http2_keep_alive_interval_s,
        )?,
        follow_redirects,
        max_redirects,
        max_response_bytes,
        default_headers: extract_headers(default_headers)?,
        trust_env,
        ca_certificates,
        address_policy: AddressPolicy::parse(address_policy).ok_or_else(|| {
            PyValueError::new_err("address_policy must be \"any\", \"public\", or \"private\"")
        })?,
        user_agent,
        tls_profile,
    })
}

fn new_client(py: Python<'_>, config: OutboundClientConfig) -> PyResult<Arc<OutboundClient>> {
    py.detach(|| OutboundClient::new(config))
        .map_err(|err| PyValueError::new_err(err.to_string()))
}

fn build_request(
    py: Python<'_>,
    method: &str,
    url: String,
    headers: Option<&Bound<'_, PyAny>>,
    body: Option<&Bound<'_, PyAny>>,
    timeout_s: Option<f64>,
) -> PyResult<OutboundRequest> {
    Ok(OutboundRequest {
        method: parse_method(method)?,
        url,
        headers: extract_headers(headers)?,
        body: extract_body(py, body)?,
        timeout: optional_seconds("timeout_s", timeout_s)?,
        sigv4: None,
    })
}

/// Fully read HTTP response.
#[pyclass(
    name = "HttpResponse",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyHttpResponse {
    status: u16,
    http_version: String,
    headers: Vec<(String, String)>,
    content: Py<PyBytes>,
}

impl PyHttpResponse {
    fn from_buffered(py: Python<'_>, response: BufferedResponse) -> Self {
        Self {
            status: response.status,
            http_version: response.http_version.to_owned(),
            headers: response.headers,
            content: PyBytes::new(py, &response.body).unbind(),
        }
    }
}

fn find_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn headers_list<'py>(
    py: Python<'py>,
    headers: &[(String, String)],
) -> PyResult<Bound<'py, PyList>> {
    let items = headers
        .iter()
        .map(|(k, v)| PyTuple::new(py, [PyString::new(py, k), PyString::new(py, v)]))
        .collect::<PyResult<Vec<_>>>()?;
    PyList::new(py, items)
}

#[pymethods]
impl PyHttpResponse {
    #[new]
    #[pyo3(signature = (status, headers=None, content=None, *, http_version="HTTP/1.1"))]
    fn new(
        py: Python<'_>,
        status: u16,
        headers: Option<&Bound<'_, PyAny>>,
        content: Option<&Bound<'_, PyAny>>,
        http_version: &str,
    ) -> PyResult<Self> {
        let body = extract_body(py, content)?.unwrap_or_default();
        Ok(Self {
            status,
            http_version: http_version.to_owned(),
            headers: extract_headers(headers)?
                .into_iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), v))
                .collect(),
            content: PyBytes::new(py, &body).unbind(),
        })
    }

    #[getter]
    fn status(&self) -> u16 {
        self.status
    }

    #[getter]
    fn http_version(&self) -> &str {
        &self.http_version
    }

    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        headers_list(py, &self.headers)
    }

    #[getter]
    fn content(&self, py: Python<'_>) -> Py<PyBytes> {
        self.content.clone_ref(py)
    }

    #[pyo3(signature = (name, default=None))]
    fn header(&self, name: &str, default: Option<String>) -> Option<String> {
        find_header(&self.headers, name)
            .map(str::to_owned)
            .or(default)
    }

    fn raise_for_status(&self, py: Python<'_>) -> PyResult<()> {
        if self.status < 400 {
            return Ok(());
        }
        let types = http_exception_types(py)?;
        Err(PyErr::from_type(
            types.status.bind(py).clone(),
            (
                format!("HTTP request returned status {}", self.status),
                self.status,
            ),
        ))
    }

    fn __repr__(&self) -> String {
        format!(
            "HttpResponse(status={}, http_version={:?})",
            self.status, self.http_version
        )
    }
}

const MODE_UNSET: u8 = 0;
const MODE_BYTES: u8 = 1;
const MODE_EVENTS: u8 = 2;

struct StreamShared {
    pump: BodyChunks,
    sse: Mutex<SseDecoder>,
    mode: AtomicU8,
    waiting: AtomicBool,
    max_response_bytes: usize,
    /// Body bytes `read` drained so far; a cancelled `read` leaves them for the next call.
    partial: Mutex<Vec<u8>>,
}

struct WaitGuard(Arc<StreamShared>);

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.0.waiting.store(false, Ordering::Release);
    }
}

type SseEvents = Vec<(Option<String>, String)>;

impl StreamShared {
    fn decode(&self, chunks: &[Bytes]) -> Result<SseEvents, OutboundError> {
        let mut events = Vec::new();
        let mut decoder = self.sse.lock().unwrap_or_else(|e| e.into_inner());
        for chunk in chunks {
            decoder
                .feed(chunk, &mut |event, data| {
                    events.push((
                        event.map(str::to_owned),
                        String::from_utf8_lossy(data).into_owned(),
                    ));
                    Ok(())
                })
                .map_err(|e| OutboundError::Protocol(e.to_string()))?;
        }
        Ok(events)
    }
}

fn chunks_to_py(py: Python<'_>, chunks: Vec<Bytes>) -> Py<PyAny> {
    match chunks.len() {
        0 => py.None(),
        1 => PyBytes::new(py, &chunks[0]).into_any().unbind(),
        _ => {
            let joined: Vec<u8> = chunks.concat();
            PyBytes::new(py, &joined).into_any().unbind()
        }
    }
}

fn events_to_py(py: Python<'_>, events: Option<SseEvents>) -> PyResult<Py<PyAny>> {
    let Some(events) = events else {
        return Ok(py.None());
    };
    let items = events
        .into_iter()
        .map(|(event, data)| {
            PyTuple::new(
                py,
                [
                    event.into_pyobject(py)?.into_any(),
                    PyString::new(py, &data).into_any(),
                ],
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    Ok(PyList::new(py, items)?.into_any().unbind())
}

/// Response whose body is read chunk by chunk or as Server-Sent Events.
#[pyclass(
    name = "HttpResponseStream",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyHttpResponseStream {
    status: u16,
    http_version: &'static str,
    headers: Vec<(String, String)>,
    shared: Arc<StreamShared>,
}

impl PyHttpResponseStream {
    fn start(response: StreamingResponse, max_response_bytes: usize) -> Self {
        let status = response.status;
        let http_version = response.http_version;
        let headers = response.headers.clone();
        let pump = BodyChunks::start(response, STREAM_BUFFER_BYTES, db_runtime_handle());
        Self {
            status,
            http_version,
            headers,
            shared: Arc::new(StreamShared {
                pump,
                sse: Mutex::new(SseDecoder::new(SSE_FRAME_BYTES)),
                mode: AtomicU8::new(MODE_UNSET),
                waiting: AtomicBool::new(false),
                max_response_bytes,
                partial: Mutex::new(Vec::new()),
            }),
        }
    }

    fn claim(&self, mode: u8) -> PyResult<WaitGuard> {
        match self.shared.mode.compare_exchange(
            MODE_UNSET,
            mode,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {}
            Err(current) if current == mode => {}
            Err(_) if mode == MODE_EVENTS => {
                return Err(PyRuntimeError::new_err("stream already read as bytes"));
            }
            Err(_) => return Err(PyRuntimeError::new_err("stream already read as events")),
        }
        if self.shared.waiting.swap(true, Ordering::AcqRel) {
            return Err(PyRuntimeError::new_err(
                "HTTP response stream is already awaited",
            ));
        }
        Ok(WaitGuard(Arc::clone(&self.shared)))
    }
}

#[pymethods]
impl PyHttpResponseStream {
    #[getter]
    fn status(&self) -> u16 {
        self.status
    }

    #[getter]
    fn http_version(&self) -> &str {
        self.http_version
    }

    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        headers_list(py, &self.headers)
    }

    #[pyo3(signature = (name, default=None))]
    fn header(&self, name: &str, default: Option<String>) -> Option<String> {
        find_header(&self.headers, name)
            .map(str::to_owned)
            .or(default)
    }

    fn next_chunk(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let guard = self.claim(MODE_BYTES)?;
        if let Some(outcome) = self.shared.pump.try_take() {
            drop(guard);
            return match outcome {
                Ok(chunks) => Ok(ready_ok(py, chunks_to_py(py, chunks))?.into_any()),
                Err(err) => Ok(ready_err(py, outbound_error_to_py(py, err))?.into_any()),
            };
        }
        let shared = Arc::clone(&self.shared);
        let awaitable = spawn_rust_db_task(
            py,
            async move {
                let _guard = guard;
                shared.pump.wait().await
            },
            |py, chunks| Ok(chunks_to_py(py, chunks)),
            outbound_error_to_py,
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn next_events(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let guard = self.claim(MODE_EVENTS)?;
        if let Some(outcome) = self.shared.pump.try_take() {
            let ready = match outcome {
                Ok(chunks) if chunks.is_empty() => Some(Ok(None)),
                Ok(chunks) => match self.shared.decode(&chunks) {
                    Ok(events) if events.is_empty() => None,
                    Ok(events) => Some(Ok(Some(events))),
                    Err(err) => Some(Err(err)),
                },
                Err(err) => Some(Err(err)),
            };
            if let Some(ready) = ready {
                drop(guard);
                return match ready {
                    Ok(events) => Ok(ready_ok(py, events_to_py(py, events)?)?.into_any()),
                    Err(err) => Ok(ready_err(py, outbound_error_to_py(py, err))?.into_any()),
                };
            }
        }
        let shared = Arc::clone(&self.shared);
        let awaitable = spawn_rust_db_task(
            py,
            async move {
                let _guard = guard;
                loop {
                    let chunks = shared.pump.wait().await?;
                    if chunks.is_empty() {
                        return Ok(None);
                    }
                    let events = shared.decode(&chunks)?;
                    if !events.is_empty() {
                        return Ok(Some(events));
                    }
                }
            },
            events_to_py,
            outbound_error_to_py,
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn read(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let guard = self.claim(MODE_BYTES)?;
        let shared = Arc::clone(&self.shared);
        let awaitable = spawn_rust_db_task(
            py,
            async move {
                let _guard = guard;
                loop {
                    let chunks = shared.pump.wait().await?;
                    let mut body = shared.partial.lock().unwrap_or_else(|e| e.into_inner());
                    if chunks.is_empty() {
                        return Ok(std::mem::take(&mut *body));
                    }
                    for chunk in chunks {
                        if body
                            .len()
                            .checked_add(chunk.len())
                            .is_none_or(|total| total > shared.max_response_bytes)
                        {
                            return Err(OutboundError::TooLarge {
                                limit: shared.max_response_bytes,
                            });
                        }
                        body.extend_from_slice(&chunk);
                    }
                }
            },
            |py, body: Vec<u8>| Ok(PyBytes::new(py, &body).into_any().unbind()),
            outbound_error_to_py,
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn close(&self) {
        self.shared.pump.close();
    }

    fn __aenter__(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        Ok(ready_ok(slf.py(), slf.clone().into_any().unbind())?.into_any())
    }

    #[pyo3(signature = (_exc_type=None, _exc=None, _tb=None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc: Option<&Bound<'_, PyAny>>,
        _tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.close();
        Ok(ready_ok(py, py.None())?.into_any())
    }
}

/// AWS Signature Version 4 credentials applied at send time.
#[pyclass(
    name = "AWSSigV4",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyAwsSigV4 {
    pub(crate) inner: SigV4Credentials,
}

#[pymethods]
impl PyAwsSigV4 {
    #[new]
    #[pyo3(signature = (service, region, access_key_id, secret_access_key, session_token=None))]
    fn new(
        service: String,
        region: String,
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    ) -> Self {
        Self {
            inner: SigV4Credentials {
                service,
                region,
                access_key_id,
                secret_access_key,
                session_token,
            },
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "AWSSigV4(service={:?}, region={:?}, access_key_id={:?})",
            self.inner.service, self.inner.region, self.inner.access_key_id
        )
    }
}

macro_rules! client_methods {
    ($ty:ident { $($rest:tt)* }) => {
        #[pymethods]
        impl $ty {
        #[new]
        #[pyo3(signature = (
            *, http2=true, http2_prior_knowledge=false, max_connections=256, pool_max_idle_per_host=32,
            pool_idle_timeout_s=90.0, pool_timeout_s=10.0, connect_timeout_s=10.0, read_timeout_s=120.0,
            timeout_s=None, http2_keep_alive_interval_s=Some(30.0), follow_redirects=false, max_redirects=5,
            max_response_bytes=67_108_864, default_headers=None, trust_env=true, ca_certificates=None,
            address_policy="any", user_agent=None, tls_profile="compatible"
        ))]
        #[pyo3(text_signature = "(*, http2=True, http2_prior_knowledge=False, max_connections=256, pool_max_idle_per_host=32, pool_idle_timeout_s=90.0, pool_timeout_s=10.0, connect_timeout_s=10.0, read_timeout_s=120.0, timeout_s=None, http2_keep_alive_interval_s=30.0, follow_redirects=False, max_redirects=5, max_response_bytes=67108864, default_headers=None, trust_env=True, ca_certificates=None, address_policy=\"any\", user_agent=None, tls_profile=\"compatible\")")]
        fn new(
            py: Python<'_>,
            http2: bool,
            http2_prior_knowledge: bool,
            max_connections: usize,
            pool_max_idle_per_host: usize,
            pool_idle_timeout_s: f64,
            pool_timeout_s: f64,
            connect_timeout_s: f64,
            read_timeout_s: f64,
            timeout_s: Option<f64>,
            http2_keep_alive_interval_s: Option<f64>,
            follow_redirects: bool,
            max_redirects: usize,
            max_response_bytes: usize,
            default_headers: Option<&Bound<'_, PyAny>>,
            trust_env: bool,
            ca_certificates: Option<Vec<u8>>,
            address_policy: &str,
            user_agent: Option<String>,
            tls_profile: &str,
        ) -> PyResult<Self> {
            let config = build_config(
                http2,
                http2_prior_knowledge,
                max_connections,
                pool_max_idle_per_host,
                pool_idle_timeout_s,
                pool_timeout_s,
                connect_timeout_s,
                read_timeout_s,
                timeout_s,
                http2_keep_alive_interval_s,
                follow_redirects,
                max_redirects,
                max_response_bytes,
                default_headers,
                trust_env,
                ca_certificates,
                address_policy,
                user_agent,
                tls_profile,
            )?;
            Ok(Self {
                inner: new_client(py, config)?,
            })
        }

        #[getter]
        fn closed(&self) -> bool {
            self.inner.is_closed()
        }

        #[getter]
        fn address_policy(&self) -> &'static str {
            self.inner.address_policy().as_str()
        }

        #[getter]
        fn tls_profile(&self) -> &'static str {
            self.inner.tls_profile().as_str()
        }

        #[getter]
        fn follow_redirects(&self) -> bool {
            self.inner.follow_redirects()
        }

        fn close(&self) {
            self.inner.close();
        }
            $($rest)*
        }
    };
}

/// Pooled asynchronous HTTP client shared across event loops.
///
/// `address_policy` limits the addresses the client connects to: `"any"` (default),
/// `"public"` (globally routable only), or `"private"` (also private and loopback, but
/// never link-local such as `169.254.169.254`, multicast, unspecified, or broadcast).
/// The policy applies to IP literals, resolved addresses, and redirect targets. Under
/// `"public"` and `"private"` the client ignores `HTTP_PROXY`, `HTTPS_PROXY`, and
/// `ALL_PROXY` even when `trust_env` is true, because a proxy would resolve the target
/// host outside the policy.
#[pyclass(
    name = "AsyncHttpClient",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyAsyncHttpClient {
    inner: Arc<OutboundClient>,
}

client_methods!(PyAsyncHttpClient {


    #[pyo3(signature = (method, url, *, headers=None, body=None, timeout_s=None))]
    fn request(
        &self,
        py: Python<'_>,
        method: &str,
        url: String,
        headers: Option<&Bound<'_, PyAny>>,
        body: Option<&Bound<'_, PyAny>>,
        timeout_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = build_request(py, method, url, headers, body, timeout_s)?;
        let client = Arc::clone(&self.inner);
        let awaitable = spawn_rust_db_task(
            py,
            async move { client.request(request).await },
            |py, response| Ok(Py::new(py, PyHttpResponse::from_buffered(py, response))?.into_any()),
            outbound_error_to_py,
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    #[pyo3(signature = (method, url, *, headers=None, body=None, timeout_s=None))]
    fn stream(
        &self,
        py: Python<'_>,
        method: &str,
        url: String,
        headers: Option<&Bound<'_, PyAny>>,
        body: Option<&Bound<'_, PyAny>>,
        timeout_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = build_request(py, method, url, headers, body, timeout_s)?;
        let client = Arc::clone(&self.inner);
        let limit = client.max_response_bytes();
        let awaitable = spawn_rust_db_task(
            py,
            async move { client.open(request).await },
            move |py, response| {
                Ok(Py::new(py, PyHttpResponseStream::start(response, limit))?.into_any())
            },
            outbound_error_to_py,
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    #[pyo3(signature = (
        url, *, headers, body, dialect, variant=None, aws_sigv4=None,
        max_frame_bytes=16_777_216, max_buffered_bytes=1_048_576, timeout_s=None
    ))]
    fn provider_stream(
        &self,
        py: Python<'_>,
        url: String,
        headers: &Bound<'_, PyAny>,
        body: &Bound<'_, PyAny>,
        dialect: &str,
        variant: Option<String>,
        aws_sigv4: Option<PyRef<'_, PyAwsSigV4>>,
        max_frame_bytes: usize,
        max_buffered_bytes: usize,
        timeout_s: Option<f64>,
    ) -> PyResult<PyProviderStream> {
        let dialect = Dialect::parse(dialect)
            .ok_or_else(|| PyValueError::new_err("Unknown provider dialect"))?;
        let request = OutboundRequest {
            method: http::Method::POST,
            url,
            headers: extract_headers(Some(headers))?,
            body: extract_body(py, Some(body))?,
            timeout: optional_seconds("timeout_s", timeout_s)?,
            sigv4: aws_sigv4.map(|s| s.inner.clone()),
        };
        let handle = ProviderStreamHandle::start(
            Arc::clone(&self.inner),
            request,
            ProviderStreamOptions {
                dialect,
                variant,
                max_frame_bytes: max_frame_bytes.max(1),
                max_buffered_bytes: max_buffered_bytes.max(1),
            },
            db_runtime_handle(),
        );
        Ok(PyProviderStream::new(handle))
    }

    fn to_sync(&self) -> PySyncHttpClient {
        PySyncHttpClient {
            inner: Arc::clone(&self.inner),
        }
    }
    }
);

/// Pooled blocking HTTP client; releases the GIL while waiting.
///
/// `address_policy` limits the addresses the client connects to: `"any"` (default),
/// `"public"` (globally routable only), or `"private"` (also private and loopback, but
/// never link-local such as `169.254.169.254`, multicast, unspecified, or broadcast).
/// The policy applies to IP literals, resolved addresses, and redirect targets. Under
/// `"public"` and `"private"` the client ignores `HTTP_PROXY`, `HTTPS_PROXY`, and
/// `ALL_PROXY` even when `trust_env` is true, because a proxy would resolve the target
/// host outside the policy.
#[pyclass(
    name = "SyncHttpClient",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PySyncHttpClient {
    inner: Arc<OutboundClient>,
}

client_methods!(PySyncHttpClient {


    #[pyo3(signature = (method, url, *, headers=None, body=None, timeout_s=None))]
    fn request(
        &self,
        py: Python<'_>,
        method: &str,
        url: String,
        headers: Option<&Bound<'_, PyAny>>,
        body: Option<&Bound<'_, PyAny>>,
        timeout_s: Option<f64>,
    ) -> PyResult<PyHttpResponse> {
        let request = build_request(py, method, url, headers, body, timeout_s)?;
        let client = Arc::clone(&self.inner);
        let response = py
            .detach(|| block_on_db(async move { client.request(request).await }))
            .map_err(|err| outbound_error_to_py(py, err))?;
        Ok(PyHttpResponse::from_buffered(py, response))
    }

    fn to_async(&self) -> PyAsyncHttpClient {
        PyAsyncHttpClient {
            inner: Arc::clone(&self.inner),
        }
    }
    }
);

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyAsyncHttpClient>()?;
    m.add_class::<PySyncHttpClient>()?;
    m.add_class::<PyHttpResponse>()?;
    m.add_class::<PyHttpResponseStream>()?;
    m.add_class::<PyAwsSigV4>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use pyo3::prelude::*;
    use pyo3::types::PyType;
    use vertebra_core::outbound::{OutboundError, TimeoutPhase};

    use super::outbound_error_with;
    use crate::errors::build_http_exception_types;

    #[test]
    fn outbound_error_mapping_table() {
        Python::attach(|py| {
            let exception = py.get_type::<pyo3::exceptions::PyException>();
            let base = py
                .get_type::<PyType>()
                .call1((
                    "VertebraError",
                    pyo3::types::PyTuple::new(py, [exception]).unwrap(),
                    pyo3::types::PyDict::new(py),
                ))
                .unwrap()
                .cast_into::<PyType>()
                .unwrap();
            let types = build_http_exception_types(py, &base).unwrap();
            let builtins = py.import("builtins").unwrap();
            let base = |name: &str| {
                builtins
                    .getattr(name)
                    .unwrap()
                    .cast_into::<PyType>()
                    .unwrap()
            };
            let cases: Vec<(OutboundError, &str, Option<&str>)> = vec![
                (
                    OutboundError::Connect("x".into()),
                    "HttpConnectError",
                    Some("ConnectionError"),
                ),
                (
                    OutboundError::Timeout(TimeoutPhase::Read),
                    "HttpTimeoutError",
                    Some("TimeoutError"),
                ),
                (OutboundError::PoolTimeout, "HttpPoolTimeoutError", None),
                (
                    OutboundError::AddressDenied("1.2.3.4".into()),
                    "HttpAddressDeniedError",
                    Some("ValueError"),
                ),
                (
                    OutboundError::TooLarge { limit: 1 },
                    "HttpResponseTooLargeError",
                    Some("ValueError"),
                ),
                (OutboundError::Closed, "HttpClientError", None),
            ];
            for (err, name, extra) in cases {
                let value = outbound_error_with(py, &types, err).into_value(py);
                let ty = value.bind(py).get_type();
                assert_eq!(ty.name().unwrap().to_string(), name);
                if let Some(extra) = extra {
                    assert!(ty.is_subclass(&base(extra)).unwrap());
                }
                if name == "HttpPoolTimeoutError" {
                    assert!(!ty.is_subclass(&base("TimeoutError")).unwrap());
                    assert!(!ty.is_subclass(&base("ConnectionError")).unwrap());
                }
            }
        });
    }
}
