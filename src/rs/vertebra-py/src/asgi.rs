//! Lazy ASGI 3.0 scope with a 20-slot inline key table (`0..14` ASGI + `14..20` Litestar v2/v3).

use std::collections::HashMap;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use pyo3::exceptions::{
    PyConnectionResetError, PyIOError, PyIndexError, PyKeyError, PyRuntimeError, PyStopIteration,
    PyTypeError, PyValueError,
};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PyString, PyTuple,
};

use vertebra_core::ipc::{
    FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
};
use vertebra_core::transport::{
    BatchSnapshot, decode_headers_raw, encode_headers_compact, push_compact_pair,
};

use crate::file_io::read_file_range_sync;
use crate::headers::{decode_asgi_headers, percent_decode_utf8, strip_root_path};
use crate::request::{Request, RequestBatch};
use crate::response::Response;
use crate::synthetic::SyntheticRequest;
use crate::transport::{ResponseSubmitter, with_buffer_slice};

/// 24 inline ASGI scope slots:
/// - `0..14`: standard ASGI 3.0 HTTP connection scope keys
/// - `14..20`: Litestar v2 + v3 hot-path scope keys (`app`, `litestar_app`, `path_params`, `route_handler`, `path_template`, `connection`)
/// - `20..24`: Starlette + FastAPI hot-path scope keys (`router`, `endpoint`, `route`, `vertebra_request`)
pub const KNOWN_KEYS: [&str; 24] = [
    "type",
    "asgi",
    "http_version",
    "method",
    "scheme",
    "path",
    "raw_path",
    "query_string",
    "root_path",
    "headers",
    "server",
    "client",
    "state",
    "extensions",
    "app",
    "litestar_app",
    "path_params",
    "route_handler",
    "path_template",
    "connection",
    "router",
    "endpoint",
    "route",
    "vertebra_request",
];

const IDX_STATE: usize = 12;
/// Slots `14..24` begin unset until populated by framework routing or middleware.
const INITIAL_UNSET_MASK: u32 = 0b11_1111_1111 << 14;

#[inline]
pub fn known_key_index(key: &str) -> Option<usize> {
    match key {
        "type" => Some(0),
        "asgi" => Some(1),
        "http_version" => Some(2),
        "method" => Some(3),
        "scheme" => Some(4),
        "path" => Some(5),
        "raw_path" => Some(6),
        "query_string" => Some(7),
        "root_path" => Some(8),
        "headers" => Some(9),
        "server" => Some(10),
        "client" => Some(11),
        "state" => Some(12),
        "extensions" => Some(13),
        "app" => Some(14),
        "litestar_app" => Some(15),
        "path_params" => Some(16),
        "route_handler" => Some(17),
        "path_template" => Some(18),
        "connection" => Some(19),
        "router" => Some(20),
        "endpoint" => Some(21),
        "route" => Some(22),
        "vertebra_request" => Some(23),
        _ => None,
    }
}

#[inline]
fn intern_known_key<'py>(py: Python<'py>, idx: usize) -> &'py Bound<'py, PyString> {
    match idx {
        0 => pyo3::intern!(py, "type"),
        1 => pyo3::intern!(py, "asgi"),
        2 => pyo3::intern!(py, "http_version"),
        3 => pyo3::intern!(py, "method"),
        4 => pyo3::intern!(py, "scheme"),
        5 => pyo3::intern!(py, "path"),
        6 => pyo3::intern!(py, "raw_path"),
        7 => pyo3::intern!(py, "query_string"),
        8 => pyo3::intern!(py, "root_path"),
        9 => pyo3::intern!(py, "headers"),
        10 => pyo3::intern!(py, "server"),
        11 => pyo3::intern!(py, "client"),
        12 => pyo3::intern!(py, "state"),
        13 => pyo3::intern!(py, "extensions"),
        14 => pyo3::intern!(py, "app"),
        15 => pyo3::intern!(py, "litestar_app"),
        16 => pyo3::intern!(py, "path_params"),
        17 => pyo3::intern!(py, "route_handler"),
        18 => pyo3::intern!(py, "path_template"),
        19 => pyo3::intern!(py, "connection"),
        20 => pyo3::intern!(py, "router"),
        21 => pyo3::intern!(py, "endpoint"),
        22 => pyo3::intern!(py, "route"),
        23 => pyo3::intern!(py, "vertebra_request"),
        _ => unreachable!(),
    }
}

static ASGI_VERSION_DICT: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();
#[cfg(Py_3_15)]
static PLAINTEXT_EXTENSIONS: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();
#[cfg(Py_3_15)]
static TLS_EXTENSIONS: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();

#[inline]
pub(crate) fn mark_immortal_if_supported(obj: &Bound<'_, PyAny>) {
    #[cfg(Py_3_15)]
    // SAFETY: Caller holds the GIL (`Bound` witness); `obj.as_ptr()` is a valid non-null `PyObject*`
    // safe to mark immortal on CPython 3.15+ via `PyUnstable_SetImmortal`.
    unsafe {
        let _ = pyo3::ffi::PyUnstable_SetImmortal(obj.as_ptr());
    }
    #[cfg(not(Py_3_15))]
    let _ = obj;
}

fn build_asgi_version_dict<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
    let dict_ref = ASGI_VERSION_DICT.get_or_try_init(py, || -> PyResult<Py<PyDict>> {
        let d = PyDict::new(py);
        d.set_item(pyo3::intern!(py, "version"), pyo3::intern!(py, "3.0"))?;
        d.set_item(pyo3::intern!(py, "spec_version"), pyo3::intern!(py, "2.4"))?;
        mark_immortal_if_supported(d.as_any());
        Ok(d.unbind())
    })?;
    dict_ref.bind(py).copy()
}

fn build_empty_capability_entry<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    #[cfg(Py_3_15)]
    {
        let fd = pyo3::types::PyFrozenDict::empty(py)?;
        mark_immortal_if_supported(fd.as_any());
        Ok(fd.into_any())
    }
    #[cfg(not(Py_3_15))]
    {
        Ok(PyDict::new(py).into_any())
    }
}

fn build_extensions_dict<'py>(py: Python<'py>, is_tls: bool) -> PyResult<Bound<'py, PyDict>> {
    #[cfg(Py_3_15)]
    {
        let cell = if is_tls {
            &TLS_EXTENSIONS
        } else {
            &PLAINTEXT_EXTENSIONS
        };
        let dict_ref = cell.get_or_try_init(py, || -> PyResult<Py<PyDict>> {
            let ext = PyDict::new(py);
            let empty = build_empty_capability_entry(py)?;
            ext.set_item(pyo3::intern!(py, "http.response.pathsend"), &empty)?;
            ext.set_item(pyo3::intern!(py, "http.response.zerocopysend"), &empty)?;
            ext.set_item(pyo3::intern!(py, "http.response.trailers"), &empty)?;
            ext.set_item(pyo3::intern!(py, "http.response.sse"), &empty)?;
            if is_tls {
                ext.set_item(pyo3::intern!(py, "tls"), &empty)?;
            }
            mark_immortal_if_supported(ext.as_any());
            Ok(ext.unbind())
        })?;
        dict_ref.bind(py).copy()
    }
    #[cfg(not(Py_3_15))]
    {
        let ext = PyDict::new(py);
        ext.set_item(
            pyo3::intern!(py, "http.response.pathsend"),
            build_empty_capability_entry(py)?,
        )?;
        ext.set_item(
            pyo3::intern!(py, "http.response.zerocopysend"),
            build_empty_capability_entry(py)?,
        )?;
        ext.set_item(
            pyo3::intern!(py, "http.response.trailers"),
            build_empty_capability_entry(py)?,
        )?;
        ext.set_item(
            pyo3::intern!(py, "http.response.sse"),
            build_empty_capability_entry(py)?,
        )?;
        if is_tls {
            ext.set_item(pyo3::intern!(py, "tls"), build_empty_capability_entry(py)?)?;
        }
        Ok(ext)
    }
}

/// Lazy ASGI 3.0 scope with a 24-slot bitmask-tracked inline cache and freelist pooling.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(mapping, name = "AsgiScope", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(mapping, name = "AsgiScope", immutable_type))]
pub struct AsgiScope {
    batch: Arc<BatchSnapshot>,
    index: usize,
    root_path: Arc<str>,
    cached: [MaybeUninit<Py<PyAny>>; KNOWN_KEYS.len()],
    populated_mask: u32,
    state_cache: Option<Py<PyDict>>,
    lifespan_state: Option<Py<PyDict>>,
    deleted_known: u32,
    extras: Option<HashMap<String, Py<PyAny>>>,
}

impl Drop for AsgiScope {
    fn drop(&mut self) {
        let mut mask = self.populated_mask;
        self.populated_mask = 0;
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            // SAFETY: Every set bit in `populated_mask` corresponds to an initialized
            // `self.cached[idx]` slot (`idx < KNOWN_KEYS.len()`), and `self.populated_mask`
            // was zeroed upfront so each slot is dropped at most once.
            unsafe {
                self.cached[idx].assume_init_drop();
            }
        }
    }
}

impl AsgiScope {
    /// Build a fresh `AsgiScope` over a `BatchSnapshot` entry with an owned `root_path`.
    pub fn new(batch: Arc<BatchSnapshot>, index: usize, root_path: String) -> Self {
        Self::new_with_shared_root(batch, index, Arc::from(root_path))
    }

    /// Build a fresh `AsgiScope` sharing a batch-level `Arc<str>` `root_path`.
    #[inline]
    pub(crate) fn new_with_shared_root(
        batch: Arc<BatchSnapshot>,
        index: usize,
        root_path: Arc<str>,
    ) -> Self {
        Self {
            batch,
            index,
            root_path,
            cached: [const { MaybeUninit::uninit() }; KNOWN_KEYS.len()],
            populated_mask: 0,
            state_cache: None,
            lifespan_state: None,
            deleted_known: INITIAL_UNSET_MASK,
            extras: None,
        }
    }

    #[inline]
    fn get_cached(&self, idx: usize) -> Option<&Py<PyAny>> {
        debug_assert!(idx < KNOWN_KEYS.len());
        if (self.populated_mask & (1u32 << idx)) != 0 {
            // SAFETY: Bit `idx` in `populated_mask` is set iff `self.cached[idx]` is initialized.
            Some(unsafe { self.cached[idx].assume_init_ref() })
        } else {
            None
        }
    }

    #[inline]
    fn set_cached(&mut self, idx: usize, value: Py<PyAny>) {
        debug_assert!(idx < KNOWN_KEYS.len());
        let bit = 1u32 << idx;
        if (self.populated_mask & bit) != 0 {
            self.populated_mask &= !bit;
            // SAFETY: Bit `idx` was set so `self.cached[idx]` held an initialized `Py<PyAny>`;
            // clearing the bit before `assume_init_drop` guarantees no double-drop on unwind.
            unsafe {
                self.cached[idx].assume_init_drop();
            }
        }
        self.cached[idx].write(value);
        self.populated_mask |= bit;
    }

    #[inline]
    fn clear_cached(&mut self, idx: usize) {
        debug_assert!(idx < KNOWN_KEYS.len());
        let bit = 1u32 << idx;
        if (self.populated_mask & bit) != 0 {
            self.populated_mask &= !bit;
            // SAFETY: Bit `idx` was set so `self.cached[idx]` held an initialized `Py<PyAny>`;
            // clearing the bit before `assume_init_drop` prevents double-drop.
            unsafe {
                self.cached[idx].assume_init_drop();
            }
        }
    }

    #[inline]
    pub(crate) fn set_lifespan_state(&mut self, state_dict: Py<PyDict>) {
        self.lifespan_state = Some(state_dict);
    }

    #[inline]
    fn is_known_deleted(&self, idx: usize) -> bool {
        (self.deleted_known & (1u32 << idx)) != 0
    }

    fn collect_keys(&self) -> Vec<String> {
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        let mut keys = Vec::with_capacity(KNOWN_KEYS.len() + extra_len);
        for (idx, name) in KNOWN_KEYS.iter().enumerate() {
            if !self.is_known_deleted(idx) {
                keys.push((*name).to_string());
            }
        }
        if let Some(ref extras) = self.extras {
            for k in extras.keys() {
                keys.push(k.clone());
            }
        }
        keys
    }

    fn build_known(&self, py: Python<'_>, idx: usize) -> PyResult<Py<PyAny>> {
        let node = self.batch.node(self.index);
        let val: Py<PyAny> = match idx {
            0 => pyo3::intern!(py, "http").clone().into_any().unbind(),
            1 => build_asgi_version_dict(py)?.into_any().unbind(),
            2 => crate::request::intern_http_version(py, node.http_version())
                .into_any()
                .unbind(),
            3 => crate::request::intern_http_method(py, node.method_name())
                .into_any()
                .unbind(),
            4 => {
                if node.is_tls() {
                    pyo3::intern!(py, "https").clone().into_any().unbind()
                } else {
                    pyo3::intern!(py, "http").clone().into_any().unbind()
                }
            }
            5 => {
                let full_path = self.batch.path(self.index);
                let stripped = strip_root_path(full_path, self.root_path.as_ref());
                let decoded = percent_decode_utf8(stripped);
                PyString::new(py, decoded.as_ref()).into_any().unbind()
            }
            6 => {
                let full_path = self.batch.path(self.index);
                let stripped = strip_root_path(full_path, self.root_path.as_ref());
                PyBytes::new(py, stripped.as_bytes()).into_any().unbind()
            }
            7 => {
                let q = self.batch.query(self.index).unwrap_or("");
                PyBytes::new(py, q.as_bytes()).into_any().unbind()
            }
            8 => PyString::new(py, self.root_path.as_ref())
                .into_any()
                .unbind(),
            9 => {
                let raw = self.batch.headers_raw(self.index);
                decode_asgi_headers(py, raw)?.into_any().unbind()
            }
            10 => {
                let t = PyTuple::new(
                    py,
                    [
                        pyo3::intern!(py, "127.0.0.1").clone().into_any(),
                        8000i32.into_pyobject(py)?.into_any(),
                    ],
                )?;
                t.into_any().unbind()
            }
            11 => {
                let (ip_obj, port_val): (Py<PyAny>, i32) = match self.batch.peer_addr(self.index) {
                    Some(addr) => {
                        let ip = addr.ip();
                        let ip_py = if ip == std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST) {
                            pyo3::intern!(py, "127.0.0.1").clone().into_any().unbind()
                        } else {
                            PyString::new(py, &ip.to_string()).into_any().unbind()
                        };
                        (ip_py, i32::from(addr.port()))
                    }
                    None => (
                        pyo3::intern!(py, "127.0.0.1").clone().into_any().unbind(),
                        0,
                    ),
                };
                let t = PyTuple::new(
                    py,
                    [
                        ip_obj.bind(py).clone(),
                        port_val.into_pyobject(py)?.into_any(),
                    ],
                )?;
                t.into_any().unbind()
            }
            12 => match self.lifespan_state {
                Some(ref shared) => shared.bind(py).copy()?.into_any().unbind(),
                None => PyDict::new(py).into_any().unbind(),
            },
            13 => {
                let is_tls = if let Some(c) = self.get_cached(4) {
                    c.bind(py)
                        .extract::<&str>()
                        .map(|s| s == "https" || s == "wss")
                        .unwrap_or(false)
                } else {
                    node.is_tls()
                };
                build_extensions_dict(py, is_tls)?.into_any().unbind()
            }
            _ => {
                return Err(PyKeyError::new_err(KNOWN_KEYS[idx].to_string()));
            }
        };
        Ok(val)
    }
}

#[pymethods]
impl AsgiScope {
    #[new]
    #[pyo3(signature = (root_path=None))]
    pub fn py_new(root_path: Option<String>) -> Self {
        let snapshot = SyntheticRequest::build("GET", "/", None, b"", b"", 0, 0, "1.1");
        Self::new(snapshot, 0, root_path.unwrap_or_default())
    }

    /// Construct a standalone `AsgiScope` directly from HTTP components for unit tests and direct dispatch.
    #[staticmethod]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (*, method="GET", path="/", query_string="", headers=None, root_path="", http_version="1.1", scheme="http", body=None))]
    pub fn from_parts(
        py: Python<'_>,
        method: &str,
        path: &str,
        query_string: &str,
        headers: Option<Vec<(Vec<u8>, Vec<u8>)>>,
        root_path: &str,
        http_version: &str,
        scheme: &str,
        body: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let raw_headers = encode_headers_compact(&headers.unwrap_or_default());
        let body_bytes = match body {
            Some(b) if !b.is_none() => crate::response::extract_buffer_bytes(py, b)?,
            _ => Bytes::new(),
        };
        let snapshot = SyntheticRequest::build(
            method,
            path,
            Some(query_string),
            &raw_headers,
            &body_bytes,
            0,
            0,
            http_version,
        );
        let mut scope = Self::new(snapshot, 0, root_path.to_string());
        let decoded_path = percent_decode_utf8(path);
        scope.set_cached(4, PyString::new(py, scheme).into_any().unbind());
        scope.set_cached(
            5,
            PyString::new(py, decoded_path.as_ref()).into_any().unbind(),
        );
        scope.set_cached(6, PyBytes::new(py, path.as_bytes()).into_any().unbind());
        Ok(scope)
    }

    #[staticmethod]
    pub fn known_keys() -> Vec<&'static str> {
        KNOWN_KEYS.to_vec()
    }

    /// Return a zero-object `Request` proxy backed by this scope's underlying `BatchSnapshot` slot.
    pub fn request(&self) -> Request {
        Request::new(Arc::clone(&self.batch), self.index)
    }

    /// Return the raw request body bytes directly from the underlying `BatchSnapshot` slot.
    pub fn body_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.batch.body(self.index))
    }

    /// Pre-seed `_body` on a Starlette/FastAPI `Request` instance via `PyObject_GenericSetAttr`.
    #[pyo3(signature = (request, body=None))]
    pub fn preseed_request_body(
        &self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        body: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let body_obj: Bound<'_, PyAny> = match body {
            Some(b) if !b.is_none() => b.clone(),
            _ => PyBytes::new(py, self.batch.body(self.index)).into_any(),
        };
        let attr_name = pyo3::intern!(py, "_body");
        // SAFETY: GIL is attached (`py`); `request.as_ptr()`, `attr_name.as_ptr()`, and
        // `body_obj.as_ptr()` are valid borrowed `PyObject*` pointers for `PyObject_GenericSetAttr`.
        let rc = unsafe {
            ffi::PyObject_GenericSetAttr(request.as_ptr(), attr_name.as_ptr(), body_obj.as_ptr())
        };
        if rc < 0 {
            // SAFETY: GIL is attached (`py`) and `rc < 0` guarantees CPython set an exception to clear.
            unsafe { ffi::PyErr_Clear() };
            request.setattr(attr_name, body_obj)?;
        }
        Ok(())
    }

    fn __getitem__(&mut self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        if let Some(idx) = known_key_index(key) {
            if self.is_known_deleted(idx) {
                return Err(PyKeyError::new_err(key.to_string()));
            }
            if idx == IDX_STATE {
                if let Some(ref d) = self.state_cache {
                    return Ok(d.clone_ref(py).into_any());
                }
                if let Some(c) = self.get_cached(idx) {
                    return Ok(c.clone_ref(py));
                }
                let val = self.build_known(py, idx)?;
                self.lifespan_state = None;
                if let Ok(d) = val.bind(py).clone().cast_into::<PyDict>() {
                    self.state_cache = Some(d.unbind());
                }
                self.set_cached(idx, val.clone_ref(py));
                return Ok(val);
            }
            if let Some(c) = self.get_cached(idx) {
                return Ok(c.clone_ref(py));
            }
            let val = self.build_known(py, idx)?;
            self.set_cached(idx, val.clone_ref(py));
            return Ok(val);
        }
        if let Some(ref extras) = self.extras
            && let Some(val) = extras.get(key)
        {
            return Ok(val.clone_ref(py));
        }
        Err(PyKeyError::new_err(key.to_string()))
    }

    fn __setitem__(&mut self, py: Python<'_>, key: String, value: Py<PyAny>) {
        if let Some(idx) = known_key_index(&key) {
            self.deleted_known &= !(1u32 << idx);
            if idx == IDX_STATE {
                self.lifespan_state = None;
                let bound = value.bind(py);
                if let Ok(dict) = bound.cast::<PyDict>() {
                    self.state_cache = Some(dict.clone().unbind());
                } else {
                    self.state_cache = None;
                }
            }
            self.set_cached(idx, value);
            return;
        }
        let extras = self.extras.get_or_insert_with(HashMap::new);
        extras.insert(key, value);
    }

    fn __delitem__(&mut self, _py: Python<'_>, key: &str) -> PyResult<()> {
        if let Some(idx) = known_key_index(key) {
            if self.is_known_deleted(idx) {
                return Err(PyKeyError::new_err(key.to_string()));
            }
            self.deleted_known |= 1u32 << idx;
            self.clear_cached(idx);
            if idx == IDX_STATE {
                self.state_cache = None;
                self.lifespan_state = None;
            }
            return Ok(());
        }
        if let Some(ref mut extras) = self.extras
            && extras.remove(key).is_some()
        {
            return Ok(());
        }
        Err(PyKeyError::new_err(key.to_string()))
    }

    fn __contains__(&self, key: &str) -> bool {
        if let Some(idx) = known_key_index(key) {
            return !self.is_known_deleted(idx);
        }
        self.extras
            .as_ref()
            .is_some_and(|extras| extras.contains_key(key))
    }

    fn __len__(&self) -> usize {
        let mut live_known = 0usize;
        for idx in 0..KNOWN_KEYS.len() {
            if !self.is_known_deleted(idx) {
                live_known += 1;
            }
        }
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        live_known + extra_len
    }

    fn __iter__(slf: PyRef<'_, Self>, py: Python<'_>) -> PyResult<Py<AsgiScopeIterator>> {
        let extras = slf
            .extras
            .as_ref()
            .map(|e| e.keys().cloned().collect())
            .unwrap_or_default();
        Py::new(
            py,
            AsgiScopeIterator {
                deleted_known: slf.deleted_known,
                known_pos: 0,
                extras,
                extra_pos: 0,
            },
        )
    }

    #[pyo3(signature = (key, default=None))]
    fn get(
        &mut self,
        py: Python<'_>,
        key: &str,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match self.__getitem__(py, key) {
            Ok(v) => Ok(v),
            Err(err) if err.is_instance_of::<PyKeyError>(py) => {
                Ok(default.unwrap_or_else(|| py.None()))
            }
            Err(err) => Err(err),
        }
    }

    /// Pop a key from the scope, returning its value and deleting it.
    #[pyo3(signature = (key, default=None))]
    pub fn pop(
        &mut self,
        py: Python<'_>,
        key: &str,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match self.__getitem__(py, key) {
            Ok(v) => {
                self.__delitem__(py, key)?;
                Ok(v)
            }
            Err(err) if err.is_instance_of::<PyKeyError>(py) => match default {
                Some(d) => Ok(d),
                None => Err(err),
            },
            Err(err) => Err(err),
        }
    }

    #[pyo3(signature = (key, default=None))]
    fn setdefault(
        &mut self,
        py: Python<'_>,
        key: String,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if key == "state" {
            if !self.is_known_deleted(IDX_STATE) {
                if let Some(ref cached_state) = self.state_cache {
                    return Ok(cached_state.clone_ref(py).into_any());
                }
                if let Some(existing) = self.get_cached(IDX_STATE) {
                    return Ok(existing.clone_ref(py));
                }
                if self.lifespan_state.is_some() {
                    return self.__getitem__(py, "state");
                }
            }
            if let Some(def_val) = default {
                let bound = def_val.bind(py);
                if let Ok(dict) = bound.cast::<PyDict>() {
                    let stored_dict = dict.clone().unbind();
                    let any_ref = stored_dict.clone_ref(py).into_any();
                    let ret_ref = stored_dict.clone_ref(py).into_any();
                    self.deleted_known &= !(1u32 << IDX_STATE);
                    self.lifespan_state = None;
                    self.state_cache = Some(stored_dict);
                    self.set_cached(IDX_STATE, any_ref);
                    return Ok(ret_ref);
                }
                let clone = def_val.clone_ref(py);
                self.__setitem__(py, key, def_val);
                return Ok(clone);
            }
        }
        match self.__getitem__(py, &key) {
            Ok(v) => Ok(v),
            Err(err) if err.is_instance_of::<PyKeyError>(py) => {
                let val = default.unwrap_or_else(|| py.None());
                let clone = val.clone_ref(py);
                self.__setitem__(py, key, val);
                Ok(clone)
            }
            Err(err) => Err(err),
        }
    }

    fn keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        let mut items: Vec<Bound<'py, PyAny>> = Vec::with_capacity(KNOWN_KEYS.len() + extra_len);
        for idx in 0..KNOWN_KEYS.len() {
            if !self.is_known_deleted(idx) {
                items.push(intern_known_key(py, idx).clone().into_any());
            }
        }
        if let Some(ref extras) = self.extras {
            for k in extras.keys() {
                items.push(PyString::new(py, k).into_any());
            }
        }
        PyList::new(py, &items)
    }

    fn values<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let keys = self.collect_keys();
        let mut items: Vec<Bound<'py, PyAny>> = Vec::with_capacity(keys.len());
        for k in &keys {
            let v = self.__getitem__(py, k)?;
            items.push(v.into_bound(py));
        }
        PyList::new(py, &items)
    }

    fn items<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let keys = self.collect_keys();
        let mut tuples: Vec<Bound<'py, PyAny>> = Vec::with_capacity(keys.len());
        for k in &keys {
            let v = self.__getitem__(py, k)?;
            let key_obj = if let Some(idx) = known_key_index(k) {
                intern_known_key(py, idx).clone().into_any()
            } else {
                PyString::new(py, k).into_any()
            };
            let t = PyTuple::new(py, [key_obj, v.into_bound(py)])?;
            tuples.push(t.into_any());
        }
        PyList::new(py, &tuples)
    }

    #[pyo3(signature = (other=None, /, **kwargs))]
    fn update(
        &mut self,
        py: Python<'_>,
        other: Option<&Bound<'_, PyAny>>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        if let Some(src) = other {
            if let Ok(dict) = src.cast::<PyDict>() {
                for (k, v) in dict.iter() {
                    let key: String = k.extract()?;
                    self.__setitem__(py, key, v.unbind());
                }
            } else if src.hasattr(pyo3::intern!(py, "keys"))? {
                let keys = src.call_method0(pyo3::intern!(py, "keys"))?;
                for k in keys.try_iter()? {
                    let k = k?;
                    let v = src.get_item(&k)?;
                    let key: String = k.extract()?;
                    self.__setitem__(py, key, v.unbind());
                }
            } else if src.hasattr(pyo3::intern!(py, "items"))? {
                let items = src.call_method0(pyo3::intern!(py, "items"))?;
                for item in items.try_iter()? {
                    let (key, val) = unpack_update_pair(&item?)?;
                    self.__setitem__(py, key, val);
                }
            } else {
                for item in src.try_iter()? {
                    let (key, val) = unpack_update_pair(&item?)?;
                    self.__setitem__(py, key, val);
                }
            }
        }
        if let Some(kw) = kwargs {
            for (k, v) in kw.iter() {
                let key: String = k.extract()?;
                self.__setitem__(py, key, v.unbind());
            }
        }
        Ok(())
    }

    fn copy<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        let keys = self.collect_keys();
        for k in &keys {
            let v = self.__getitem__(py, k)?;
            if let Some(idx) = known_key_index(k) {
                d.set_item(intern_known_key(py, idx), v)?;
            } else {
                d.set_item(k, v)?;
            }
        }
        Ok(d)
    }

    fn __repr__(&self) -> String {
        format!(
            "AsgiScope(path={:?}, index={})",
            self.batch.path(self.index),
            self.index
        )
    }
}

/// Iterator over key strings in an `AsgiScope`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "AsgiScopeIterator", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "AsgiScopeIterator", immutable_type))]
pub struct AsgiScopeIterator {
    deleted_known: u32,
    known_pos: usize,
    extras: Vec<String>,
    extra_pos: usize,
}

#[pymethods]
impl AsgiScopeIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> Option<Bound<'py, PyString>> {
        while self.known_pos < KNOWN_KEYS.len() {
            let idx = self.known_pos;
            self.known_pos += 1;
            if (self.deleted_known & (1u32 << idx)) == 0 {
                return Some(intern_known_key(py, idx).clone());
            }
        }
        if self.extra_pos < self.extras.len() {
            let k = &self.extras[self.extra_pos];
            self.extra_pos += 1;
            return Some(PyString::new(py, k));
        }
        None
    }
}

fn unpack_update_pair(item: &Bound<'_, PyAny>) -> PyResult<(String, Py<PyAny>)> {
    if let Ok(t) = item.cast::<PyTuple>() {
        if t.len() != 2 {
            return Err(PyValueError::new_err(format!(
                "dictionary update sequence element has length {}; 2 is required",
                t.len()
            )));
        }
        return Ok((t.get_item(0)?.extract()?, t.get_item(1)?.unbind()));
    }
    let mut iter = item.try_iter()?;
    let first = iter.next().ok_or_else(|| {
        PyValueError::new_err("dictionary update sequence element has length 0; 2 is required")
    })??;
    let second = iter.next().ok_or_else(|| {
        PyValueError::new_err("dictionary update sequence element has length 1; 2 is required")
    })??;
    if iter.next().is_some() {
        return Err(PyValueError::new_err(
            "dictionary update sequence element has length > 2; 2 is required",
        ));
    }
    Ok((first.extract()?, second.unbind()))
}

pub(crate) const ERROR_500_HEADERS_RAW: &[u8] = b"\x0ccontent-type\x0a\x00text/plain";
pub(crate) const ERROR_500_BODY: &[u8] = b"Internal Server Error";
const ERROR_413_HEADERS_RAW: &[u8] =
    b"\x0ccontent-type\x19\x00text/plain; charset=utf-8\x0econtent-length\x02\x0017";
const ERROR_413_BODY: &[u8] = b"Payload Too Large";

#[inline]
fn is_payload_too_large(py: Python<'_>, err: &PyErr) -> bool {
    err.get_type(py)
        .name()
        .is_ok_and(|n| n == "PayloadTooLargeError")
}

/// Immediately completed zero-suspension awaitable resolving to `None`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "EmptyAwaitable", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "EmptyAwaitable", frozen, immutable_type)
)]
pub struct EmptyAwaitable;

#[pymethods]
impl EmptyAwaitable {
    #[new]
    pub fn py_new() -> Self {
        Self
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Err(PyStopIteration::new_err(py.None()))
    }
}

static EMPTY_AWAITABLE: pyo3::sync::PyOnceLock<Py<EmptyAwaitable>> = pyo3::sync::PyOnceLock::new();

#[inline]
pub fn get_empty_awaitable(py: Python<'_>) -> PyResult<Py<EmptyAwaitable>> {
    EMPTY_AWAITABLE
        .get_or_try_init(py, || {
            let empty = Py::new(py, EmptyAwaitable)?;
            mark_immortal_if_supported(empty.bind(py).as_any());
            Ok(empty)
        })
        .map(|p| p.clone_ref(py))
}

/// Immediately completed zero-suspension awaitable resolving to a stored Python value.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "ValueAwaitable", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "ValueAwaitable", frozen, immutable_type)
)]
pub struct ValueAwaitable {
    value: Py<PyAny>,
}

impl ValueAwaitable {
    #[inline]
    pub fn with_value(py: Python<'_>, value: Py<PyAny>) -> PyResult<Py<Self>> {
        Py::new(py, Self { value })
    }
}

#[pymethods]
impl ValueAwaitable {
    #[new]
    #[pyo3(signature = (value=None))]
    pub fn py_new(py: Python<'_>, value: Option<Py<PyAny>>) -> Self {
        Self {
            value: value.unwrap_or_else(|| py.None()),
        }
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Err(PyStopIteration::new_err(self.value.clone_ref(py)))
    }
}

static EMPTY_HTTP_REQUEST_DICT: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();
static HTTP_DISCONNECT_DICT: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();

fn build_http_request_dict<'py>(py: Python<'py>, body: &[u8]) -> PyResult<Bound<'py, PyDict>> {
    if body.is_empty() {
        let tmpl = EMPTY_HTTP_REQUEST_DICT.get_or_try_init(py, || -> PyResult<Py<PyDict>> {
            let d = PyDict::new(py);
            d.set_item(pyo3::intern!(py, "type"), pyo3::intern!(py, "http.request"))?;
            d.set_item(pyo3::intern!(py, "body"), PyBytes::new(py, b""))?;
            d.set_item(pyo3::intern!(py, "more_body"), PyBool::new(py, false))?;
            mark_immortal_if_supported(d.as_any());
            Ok(d.unbind())
        })?;
        return tmpl.bind(py).copy();
    }
    let d = PyDict::new(py);
    d.set_item(pyo3::intern!(py, "type"), pyo3::intern!(py, "http.request"))?;
    d.set_item(pyo3::intern!(py, "body"), PyBytes::new(py, body))?;
    d.set_item(pyo3::intern!(py, "more_body"), PyBool::new(py, false))?;
    Ok(d)
}

fn build_http_disconnect_dict<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
    let tmpl = HTTP_DISCONNECT_DICT.get_or_try_init(py, || -> PyResult<Py<PyDict>> {
        let d = PyDict::new(py);
        d.set_item(
            pyo3::intern!(py, "type"),
            pyo3::intern!(py, "http.disconnect"),
        )?;
        mark_immortal_if_supported(d.as_any());
        Ok(d.unbind())
    })?;
    tmpl.bind(py).copy()
}

pub(crate) enum AsgiBodySource {
    Snapshot {
        batch: Arc<BatchSnapshot>,
        index: usize,
    },
    Owned(Bytes),
}

impl AsgiBodySource {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Snapshot { batch, index } => batch.body(*index),
            Self::Owned(b) => b.as_ref(),
        }
    }
}

#[derive(Default)]
struct AsgiProtocolState {
    body_received: bool,
    started: bool,
    complete: bool,
    submitted: bool,
    immediate_submit: bool,
    streaming: bool,
    stream_closed: bool,
    expects_trailers: bool,
    trailers_done: bool,
    has_content_length: bool,
    status: u16,
    headers_raw: Vec<u8>,
    trailers_raw: Vec<u8>,
    single_body_py: Option<Py<PyBytes>>,
    body_buf: Vec<u8>,
    disconnect_future: Option<Py<PyAny>>,
    loop_obj: Option<Py<PyAny>>,
}

struct PendingStreamFlush {
    status: u16,
    flags: u16,
    headers_raw: Vec<u8>,
    body: Vec<u8>,
}

#[inline]
fn extract_header_component_bytes<R>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        return f(b.as_bytes());
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return f(s.to_str()?.as_bytes());
    }
    with_buffer_slice(py, obj, f)
}

#[inline]
fn encode_header_pair(
    py: Python<'_>,
    pair: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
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
    extract_header_component_bytes(py, &k, |kb| {
        if kb.eq_ignore_ascii_case(b"content-length") {
            *has_content_length = true;
        }
        extract_header_component_bytes(py, &v, |vb| {
            push_compact_pair(out, kb, vb);
            Ok(())
        })
    })
}

pub(crate) fn encode_py_headers_into(
    py: Python<'_>,
    headers_obj: &Bound<'_, PyAny>,
    out: &mut Vec<u8>,
    has_content_length: &mut bool,
) -> PyResult<()> {
    if headers_obj.is_none() {
        return Ok(());
    }
    if let Ok(list) = headers_obj.cast::<PyList>() {
        if out.capacity() == 0 && !list.is_empty() {
            out.reserve(list.len() * 32);
        }
        for item in list.iter() {
            encode_header_pair(py, &item, out, has_content_length)?;
        }
        return Ok(());
    }
    if let Ok(tup) = headers_obj.cast::<PyTuple>() {
        if out.capacity() == 0 && !tup.is_empty() {
            out.reserve(tup.len() * 32);
        }
        for item in tup.iter() {
            encode_header_pair(py, &item, out, has_content_length)?;
        }
        return Ok(());
    }
    for item in headers_obj.try_iter()? {
        let item = item?;
        encode_header_pair(py, &item, out, has_content_length)?;
    }
    Ok(())
}

/// Split an SSE field value on CRLF, LF, or standalone CR, preserving trailing empty lines.
fn for_each_sse_line(text: &str, mut emit: impl FnMut(&str)) {
    let bytes = text.as_bytes();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\r' => {
                emit(&text[start..i]);
                if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                    i += 2;
                } else {
                    i += 1;
                }
                start = i;
            }
            b'\n' => {
                emit(&text[start..i]);
                i += 1;
                start = i;
            }
            _ => {
                i += 1;
            }
        }
    }
    emit(&text[start..]);
}

fn encode_sse_message_into(message: &Bound<'_, PyDict>, out: &mut Vec<u8>) -> PyResult<()> {
    let data_opt = message.get_item("data")?;
    let event_opt = message.get_item("event")?;
    let id_opt = message.get_item("id")?;
    let retry_opt = message.get_item("retry")?;
    let comment_opt = message.get_item("comment")?;

    let data_str = match data_opt {
        Some(ref v) if !v.is_none() => Some(v.str()?.to_str()?.to_owned()),
        _ => None,
    };
    let has_event = event_opt.as_ref().is_some_and(|v| !v.is_none());
    let has_id = id_opt.as_ref().is_some_and(|v| !v.is_none());
    let has_retry = retry_opt.as_ref().is_some_and(|v| !v.is_none());
    let has_comment = comment_opt.as_ref().is_some_and(|v| !v.is_none());

    if data_str.as_deref().unwrap_or("").is_empty()
        && !has_event
        && !has_id
        && !has_retry
        && !has_comment
    {
        return Ok(());
    }

    if let Some(ref c) = comment_opt
        && !c.is_none()
    {
        let c_str = c.str()?;
        let s = c_str.to_str()?;
        for_each_sse_line(s, |line| {
            out.extend_from_slice(b": ");
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        });
    }
    if let Some(ref id_v) = id_opt
        && !id_v.is_none()
    {
        let id_s = id_v.str()?;
        let clean: String = id_s
            .to_str()?
            .chars()
            .filter(|&ch| ch != '\r' && ch != '\n' && ch != '\0')
            .collect();
        if !clean.is_empty() {
            out.extend_from_slice(b"id: ");
            out.extend_from_slice(clean.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
    if let Some(ref ev_v) = event_opt
        && !ev_v.is_none()
    {
        let ev_s = ev_v.str()?;
        let clean: String = ev_s
            .to_str()?
            .chars()
            .filter(|&ch| ch != '\r' && ch != '\n' && ch != '\0')
            .collect();
        if !clean.is_empty() {
            out.extend_from_slice(b"event: ");
            out.extend_from_slice(clean.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
    if let Some(ref r_v) = retry_opt
        && let Ok(retry_num) = r_v.extract::<i64>()
        && retry_num >= 0
    {
        out.extend_from_slice(b"retry: ");
        out.extend_from_slice(retry_num.to_string().as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if let Some(ref d) = data_str {
        for_each_sse_line(d, |line| {
            out.extend_from_slice(b"data: ");
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        });
    }
    out.extend_from_slice(b"\r\n");
    Ok(())
}

/// Rust-native ASGI 3.0 HTTP protocol state machine (`receive`, `send`).
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "AsgiProtocol", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "AsgiProtocol", frozen, immutable_type)
)]
pub struct AsgiProtocol {
    body_source: AsgiBodySource,
    request_id: u64,
    direct_submit: bool,
    state: Mutex<AsgiProtocolState>,
    disconnected: AtomicBool,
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

impl AsgiProtocol {
    /// Borrow method, path, and request id for error logging without allocating.
    pub(crate) fn error_context(&self) -> (Option<&'static str>, Option<&str>, u64) {
        match &self.body_source {
            AsgiBodySource::Snapshot { batch, index } => (
                Some(batch.node(*index).method_name()),
                Some(batch.path(*index)),
                self.request_id,
            ),
            AsgiBodySource::Owned(_) => (None, None, self.request_id),
        }
    }

    pub(crate) fn from_batch(
        batch: Arc<BatchSnapshot>,
        index: usize,
        loop_obj: Option<Py<PyAny>>,
    ) -> Self {
        let request_id = batch.node(index).correlation_id;
        Self {
            body_source: AsgiBodySource::Snapshot { batch, index },
            request_id,
            direct_submit: true,
            state: Mutex::new(AsgiProtocolState {
                status: 200,
                immediate_submit: false,
                loop_obj,
                ..AsgiProtocolState::default()
            }),
            disconnected: AtomicBool::new(false),
        }
    }

    #[inline]
    fn materialize_single_into_buf(py: Python<'_>, st: &mut AsgiProtocolState) {
        if let Some(prev_py) = st.single_body_py.take() {
            let bytes_slice = prev_py.bind(py).as_bytes();
            st.body_buf.extend_from_slice(bytes_slice);
        }
    }

    #[inline]
    fn extract_prepared_from_guard(
        request_id: u64,
        st: &mut AsgiProtocolState,
    ) -> FlushedProtocolResponse {
        st.submitted = true;
        let body = if let Some(py_b) = st.single_body_py.take() {
            PreparedRawBody::PyBytes(py_b)
        } else if !st.body_buf.is_empty() {
            PreparedRawBody::Owned(std::mem::take(&mut st.body_buf))
        } else {
            PreparedRawBody::Empty
        };
        FlushedProtocolResponse {
            request_id,
            status: st.status,
            headers_raw: std::mem::take(&mut st.headers_raw),
            body,
        }
    }

    #[inline]
    fn prepare_stream_chunk_locked(
        st: &mut AsgiProtocolState,
        chunk: &[u8],
        more_body: bool,
    ) -> PyResult<Option<PendingStreamFlush>> {
        if st.stream_closed {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        if !st.streaming {
            st.streaming = true;
            st.submitted = true;
            let headers_raw = std::mem::take(&mut st.headers_raw);
            let mut flags = FLAG_STREAMING | FLAG_HEADERS_SENT;
            if !more_body {
                st.complete = true;
                if !st.expects_trailers || st.trailers_done {
                    flags |= FLAG_FINAL;
                    st.stream_closed = true;
                }
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags,
                headers_raw,
                body: chunk.to_vec(),
            }));
        }

        if more_body {
            if chunk.is_empty() {
                return Ok(None);
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags: FLAG_STREAMING,
                headers_raw: Vec::new(),
                body: chunk.to_vec(),
            }));
        }

        st.complete = true;
        if st.expects_trailers && !st.trailers_done {
            if chunk.is_empty() {
                return Ok(None);
            }
            return Ok(Some(PendingStreamFlush {
                status: st.status,
                flags: FLAG_STREAMING,
                headers_raw: Vec::new(),
                body: chunk.to_vec(),
            }));
        }

        st.stream_closed = true;
        Ok(Some(PendingStreamFlush {
            status: st.status,
            flags: FLAG_STREAMING | FLAG_FINAL,
            headers_raw: Vec::new(),
            body: chunk.to_vec(),
        }))
    }

    fn flush_stream_chunk(&self, py: Python<'_>, flush: PendingStreamFlush) -> PyResult<()> {
        if self.disconnected.load(Ordering::Acquire) {
            if let Ok(mut st) = self.state.lock() {
                st.stream_closed = true;
            }
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        match ResponseSubmitter::submit_stream_frame_inner(
            py,
            self.request_id,
            flush.status,
            flush.flags,
            &flush.headers_raw,
            &flush.body,
        ) {
            Ok(()) => Ok(()),
            Err(err) => {
                if err.is_instance_of::<PyConnectionResetError>(py) {
                    if let Ok(mut st) = self.state.lock() {
                        st.stream_closed = true;
                    }
                    let _ = self.notify_disconnect(py);
                }
                Err(err)
            }
        }
    }

    pub(crate) fn take_completed_for_batch(
        &self,
        py: Python<'_>,
        is_return: bool,
    ) -> PyResult<Option<FlushedProtocolResponse>> {
        let mut finalize_stream_status: Option<u16> = None;
        let maybe_unary = {
            let Ok(mut st) = self.state.lock() else {
                return Ok(None);
            };
            if st.streaming {
                if is_return && self.direct_submit && !st.stream_closed {
                    st.stream_closed = true;
                    st.complete = true;
                    finalize_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else {
                let ready = if is_return {
                    true
                } else {
                    st.complete && (!st.expects_trailers || st.trailers_done)
                };
                if !ready {
                    st.immediate_submit = true;
                    None
                } else if !st.started {
                    st.submitted = true;
                    Some(FlushedProtocolResponse {
                        request_id: self.request_id,
                        status: 500,
                        headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
                        body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                    })
                } else {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                }
            }
        };
        if let Some(status) = finalize_stream_status {
            match ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_FINAL,
                b"",
                b"",
            ) {
                Ok(()) => {}
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                    let _ = self.notify_disconnect(py);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(maybe_unary)
    }

    #[inline]
    pub(crate) fn is_streaming_open(&self) -> bool {
        self.state
            .lock()
            .is_ok_and(|st| st.streaming && !st.stream_closed)
    }

    pub(crate) fn take_error_for_batch(
        &self,
        py: Python<'_>,
        err: &PyErr,
    ) -> Option<FlushedProtocolResponse> {
        let payload_too_large = is_payload_too_large(py, err);
        let mut error_stream_status: Option<u16> = None;
        let maybe_unary = {
            let mut st = self.state.lock().ok()?;
            if st.streaming {
                if self.direct_submit && !st.stream_closed {
                    st.stream_closed = true;
                    error_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else if payload_too_large {
                if st.started {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                } else {
                    st.submitted = true;
                    Some(FlushedProtocolResponse {
                        request_id: self.request_id,
                        status: 413,
                        headers_raw: ERROR_413_HEADERS_RAW.to_vec(),
                        body: PreparedRawBody::Owned(ERROR_413_BODY.to_vec()),
                    })
                }
            } else {
                st.submitted = true;
                Some(FlushedProtocolResponse {
                    request_id: self.request_id,
                    status: 500,
                    headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
                    body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                })
            }
        };
        if let Some(status) = error_stream_status {
            let _ = ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_ERROR,
                b"",
                b"",
            );
        }
        maybe_unary
    }

    pub(crate) fn finalize_async_return(&self, py: Python<'_>) -> PyResult<()> {
        let mut finalize_stream_status: Option<u16> = None;
        let maybe_resp = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            if !self.direct_submit {
                None
            } else if st.streaming {
                if !st.stream_closed {
                    st.stream_closed = true;
                    st.complete = true;
                    finalize_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else if !st.started {
                st.submitted = true;
                Some(FlushedProtocolResponse {
                    request_id: self.request_id,
                    status: 500,
                    headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
                    body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                })
            } else {
                Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
            }
        };
        if let Some(status) = finalize_stream_status {
            match ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_FINAL,
                b"",
                b"",
            ) {
                Ok(()) => {}
                Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                    let _ = self.notify_disconnect(py);
                }
                Err(err) => return Err(err),
            }
            return Ok(());
        }
        if let Some(flushed) = maybe_resp {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }
        Ok(())
    }

    pub(crate) fn finalize_async_error(&self, py: Python<'_>) -> PyResult<()> {
        self.finalize_async_error_status(py, false)
    }

    pub(crate) fn finalize_async_error_status(
        &self,
        py: Python<'_>,
        payload_too_large: bool,
    ) -> PyResult<()> {
        let mut error_stream_status: Option<u16> = None;
        let maybe_resp = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            if !self.direct_submit {
                None
            } else if st.streaming {
                if !st.stream_closed {
                    st.stream_closed = true;
                    error_stream_status = Some(st.status);
                }
                None
            } else if st.submitted {
                None
            } else if payload_too_large {
                if st.started {
                    Some(Self::extract_prepared_from_guard(self.request_id, &mut st))
                } else {
                    st.submitted = true;
                    Some(FlushedProtocolResponse {
                        request_id: self.request_id,
                        status: 413,
                        headers_raw: ERROR_413_HEADERS_RAW.to_vec(),
                        body: PreparedRawBody::Owned(ERROR_413_BODY.to_vec()),
                    })
                }
            } else {
                st.submitted = true;
                Some(FlushedProtocolResponse {
                    request_id: self.request_id,
                    status: 500,
                    headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
                    body: PreparedRawBody::Owned(ERROR_500_BODY.to_vec()),
                })
            }
        };
        if let Some(status) = error_stream_status {
            let _ = ResponseSubmitter::submit_stream_frame_inner(
                py,
                self.request_id,
                status,
                FLAG_STREAMING | FLAG_ERROR,
                b"",
                b"",
            );
            return Ok(());
        }
        if let Some(flushed) = maybe_resp {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }
        Ok(())
    }
}

#[pymethods]
impl AsgiProtocol {
    #[new]
    #[pyo3(signature = (body=None, request_id=0, *, direct_submit=false, loop_obj=None))]
    pub fn py_new(
        py: Python<'_>,
        body: Option<&Bound<'_, PyAny>>,
        request_id: u64,
        direct_submit: bool,
        loop_obj: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let owned = match body {
            Some(b) if !b.is_none() => crate::response::extract_buffer_bytes(py, b)?,
            _ => Bytes::new(),
        };
        Ok(Self {
            body_source: AsgiBodySource::Owned(owned),
            request_id,
            direct_submit,
            state: Mutex::new(AsgiProtocolState {
                status: 200,
                immediate_submit: direct_submit,
                loop_obj,
                ..AsgiProtocolState::default()
            }),
            disconnected: AtomicBool::new(false),
        })
    }

    pub fn receive(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
        if !st.body_received {
            st.body_received = true;
            drop(st);
            let msg = build_http_request_dict(py, self.body_source.as_slice())?;
            return Ok(ValueAwaitable::with_value(py, msg.into_any().unbind())?.into_any());
        }

        if self.disconnected.load(Ordering::Acquire) {
            drop(st);
            let disc = build_http_disconnect_dict(py)?;
            return Ok(ValueAwaitable::with_value(py, disc.into_any().unbind())?.into_any());
        }

        if let Some(ref fut) = st.disconnect_future {
            return Ok(fut.clone_ref(py));
        }

        let fut = if let Some(ref lp) = st.loop_obj {
            lp.bind(py)
                .call_method0(pyo3::intern!(py, "create_future"))?
        } else {
            let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
            let lp = asyncio.call_method0(pyo3::intern!(py, "get_running_loop"))?;
            lp.call_method0(pyo3::intern!(py, "create_future"))?
        };
        let fut_py = fut.unbind();
        st.disconnect_future = Some(fut_py.clone_ref(py));
        Ok(fut_py)
    }

    pub fn body_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.body_source.as_slice())
    }

    pub fn __call__(
        &self,
        py: Python<'_>,
        message: &Bound<'_, PyDict>,
    ) -> PyResult<Py<EmptyAwaitable>> {
        self.send(py, message)
    }

    #[pyo3(signature = (status, headers=None, body=None))]
    pub fn send_raw_response(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Option<&Bound<'_, PyAny>>,
        body: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<EmptyAwaitable>> {
        let mut immediate_flush: Option<FlushedProtocolResponse> = None;
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            if st.started {
                return Err(PyRuntimeError::new_err(
                    "Duplicate 'http.response.start' message",
                ));
            }
            st.started = true;
            st.complete = true;
            st.status = status;
            if let Some(hdrs) = headers {
                let mut has_cl = st.has_content_length;
                encode_py_headers_into(py, hdrs, &mut st.headers_raw, &mut has_cl)?;
                st.has_content_length = has_cl;
            }
            if let Some(body_obj) = body
                && !body_obj.is_none()
            {
                if let Ok(py_b) = body_obj.cast::<PyBytes>() {
                    if !py_b.as_bytes().is_empty() {
                        st.single_body_py = Some(py_b.clone().unbind());
                    }
                } else {
                    with_buffer_slice(py, body_obj, |slice| {
                        if !slice.is_empty() {
                            st.body_buf.extend_from_slice(slice);
                        }
                        Ok(())
                    })?;
                }
            }
            if self.direct_submit && st.immediate_submit && !st.submitted {
                immediate_flush = Some(Self::extract_prepared_from_guard(self.request_id, &mut st));
            }
        }
        if let Some(flushed) = immediate_flush {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }
        get_empty_awaitable(py)
    }

    pub fn send(
        &self,
        py: Python<'_>,
        message: &Bound<'_, PyDict>,
    ) -> PyResult<Py<EmptyAwaitable>> {
        let type_obj = message
            .get_item(pyo3::intern!(py, "type"))?
            .ok_or_else(|| PyKeyError::new_err("type"))?;
        let msg_type = type_obj.cast::<PyString>()?.to_str()?;

        let mut immediate_flush: Option<FlushedProtocolResponse> = None;
        let mut stream_flushes: [Option<PendingStreamFlush>; 2] = [None, None];
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;

            match msg_type {
                "http.response.start" => {
                    if st.started {
                        return Err(PyRuntimeError::new_err(
                            "Duplicate 'http.response.start' message",
                        ));
                    }
                    st.started = true;
                    let status_obj = message
                        .get_item(pyo3::intern!(py, "status"))?
                        .ok_or_else(|| PyKeyError::new_err("status"))?;
                    st.status = status_obj.extract::<u16>()?;
                    if let Some(tr) = message.get_item(pyo3::intern!(py, "trailers"))? {
                        st.expects_trailers = tr.is_truthy()?;
                    }
                    if let Some(hdrs) = message.get_item(pyo3::intern!(py, "headers"))? {
                        let mut has_cl = st.has_content_length;
                        encode_py_headers_into(py, &hdrs, &mut st.headers_raw, &mut has_cl)?;
                        st.has_content_length = has_cl;
                    }
                }
                "http.response.body" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.body' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.body' after response was already complete",
                        ));
                    }
                    let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                        Some(v) => v.is_truthy()?,
                        None => false,
                    };
                    if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                        let body_item = message.get_item(pyo3::intern!(py, "body"))?;
                        stream_flushes[0] = match body_item {
                            Some(ref body_obj) if !body_obj.is_none() => {
                                with_buffer_slice(py, body_obj, |slice| {
                                    Self::prepare_stream_chunk_locked(&mut st, slice, more_body)
                                })?
                            }
                            _ => Self::prepare_stream_chunk_locked(&mut st, b"", more_body)?,
                        };
                    } else {
                        if let Some(body_obj) = message.get_item(pyo3::intern!(py, "body"))?
                            && !body_obj.is_none()
                        {
                            if !more_body && st.body_buf.is_empty() && st.single_body_py.is_none() {
                                if let Ok(py_b) = body_obj.cast::<PyBytes>() {
                                    if !py_b.as_bytes().is_empty() {
                                        st.single_body_py = Some(py_b.clone().unbind());
                                    }
                                } else {
                                    with_buffer_slice(py, &body_obj, |slice| {
                                        if !slice.is_empty() {
                                            st.body_buf.extend_from_slice(slice);
                                        }
                                        Ok(())
                                    })?;
                                }
                            } else {
                                Self::materialize_single_into_buf(py, &mut st);
                                with_buffer_slice(py, &body_obj, |slice| {
                                    if !slice.is_empty() {
                                        st.body_buf.extend_from_slice(slice);
                                    }
                                    Ok(())
                                })?;
                            }
                        }
                        if !more_body {
                            st.complete = true;
                            if self.direct_submit
                                && st.immediate_submit
                                && !st.submitted
                                && (!st.expects_trailers || st.trailers_done)
                            {
                                immediate_flush = Some(Self::extract_prepared_from_guard(
                                    self.request_id,
                                    &mut st,
                                ));
                            }
                        }
                    }
                }
                "http.response.zerocopysend" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.zerocopysend' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.zerocopysend' after response was already complete",
                        ));
                    }
                    let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                        Some(v) => v.is_truthy()?,
                        None => false,
                    };
                    if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                        let buf_item = message.get_item(pyo3::intern!(py, "buffer"))?;
                        stream_flushes[0] = match buf_item {
                            Some(ref buf_obj) if !buf_obj.is_none() => {
                                with_buffer_slice(py, buf_obj, |slice| {
                                    Self::prepare_stream_chunk_locked(&mut st, slice, more_body)
                                })?
                            }
                            _ => Self::prepare_stream_chunk_locked(&mut st, b"", more_body)?,
                        };
                    } else {
                        if let Some(buf_obj) = message.get_item(pyo3::intern!(py, "buffer"))?
                            && !buf_obj.is_none()
                        {
                            Self::materialize_single_into_buf(py, &mut st);
                            with_buffer_slice(py, &buf_obj, |slice| {
                                if !slice.is_empty() {
                                    st.body_buf.extend_from_slice(slice);
                                }
                                Ok(())
                            })?;
                        }
                        if !more_body {
                            st.complete = true;
                            if self.direct_submit
                                && st.immediate_submit
                                && !st.submitted
                                && (!st.expects_trailers || st.trailers_done)
                            {
                                immediate_flush = Some(Self::extract_prepared_from_guard(
                                    self.request_id,
                                    &mut st,
                                ));
                            }
                        }
                    }
                }
                "http.response.pathsend" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.pathsend' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.pathsend' after response was already complete",
                        ));
                    }
                    let path_obj = message
                        .get_item(pyo3::intern!(py, "path"))?
                        .ok_or_else(|| PyKeyError::new_err("path"))?;
                    let path_buf: std::path::PathBuf = path_obj.extract()?;
                    let path_str = path_buf.to_string_lossy().into_owned();
                    drop(st);
                    let path_clone = path_str.clone();
                    let file_bytes = py
                        .detach(|| read_file_range_sync(&path_clone, None, None))
                        .map_err(|e| {
                            PyIOError::new_err(format!("failed to read file {path_str}: {e}"))
                        })?;

                    let mut st_after = self
                        .state
                        .lock()
                        .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
                    if st_after.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.pathsend' after response was already complete",
                        ));
                    }
                    if self.direct_submit && (st_after.streaming || st_after.expects_trailers) {
                        stream_flushes[0] =
                            Self::prepare_stream_chunk_locked(&mut st_after, &file_bytes, false)?;
                        drop(st_after);
                        if let Some(flush) = stream_flushes[0].take() {
                            self.flush_stream_chunk(py, flush)?;
                        }
                        return get_empty_awaitable(py);
                    }
                    Self::materialize_single_into_buf(py, &mut st_after);
                    if !st_after.has_content_length {
                        let cl_val = file_bytes.len().to_string();
                        push_compact_pair(
                            &mut st_after.headers_raw,
                            b"content-length",
                            cl_val.as_bytes(),
                        );
                        st_after.has_content_length = true;
                    }
                    st_after.body_buf.extend_from_slice(&file_bytes);
                    st_after.complete = true;
                    if self.direct_submit
                        && st_after.immediate_submit
                        && !st_after.submitted
                        && (!st_after.expects_trailers || st_after.trailers_done)
                    {
                        immediate_flush = Some(Self::extract_prepared_from_guard(
                            self.request_id,
                            &mut st_after,
                        ));
                    }
                    drop(st_after);
                    if let Some(flushed) = immediate_flush {
                        ResponseSubmitter::submit_raw_inner(
                            py,
                            flushed.request_id,
                            flushed.status,
                            &flushed.headers_raw,
                            flushed.body.as_slice(py),
                        )?;
                    }
                    return get_empty_awaitable(py);
                }
                "http.response.trailers" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.trailers' before 'http.response.start'",
                        ));
                    }
                    if st.trailers_done {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.trailers' after trailers were already complete",
                        ));
                    }
                    if let Some(hdrs) = message.get_item(pyo3::intern!(py, "headers"))? {
                        let mut has_cl = false;
                        encode_py_headers_into(py, &hdrs, &mut st.trailers_raw, &mut has_cl)?;
                    }
                    let more_trailers =
                        match message.get_item(pyo3::intern!(py, "more_trailers"))? {
                            Some(v) => v.is_truthy()?,
                            None => false,
                        };
                    if !more_trailers {
                        st.trailers_done = true;
                        st.complete = true;
                        if self.direct_submit {
                            if st.stream_closed {
                                return Err(PyConnectionResetError::new_err(
                                    "stream closed by peer",
                                ));
                            }
                            let mut slot = 0usize;
                            if !st.streaming {
                                st.streaming = true;
                                st.submitted = true;
                                stream_flushes[slot] = Some(PendingStreamFlush {
                                    status: st.status,
                                    flags: FLAG_STREAMING | FLAG_HEADERS_SENT,
                                    headers_raw: std::mem::take(&mut st.headers_raw),
                                    body: Vec::new(),
                                });
                                slot += 1;
                            }
                            st.submitted = true;
                            st.stream_closed = true;
                            stream_flushes[slot] = Some(PendingStreamFlush {
                                status: st.status,
                                flags: FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL,
                                headers_raw: std::mem::take(&mut st.trailers_raw),
                                body: Vec::new(),
                            });
                        }
                    }
                }
                "http.response.sse" => {
                    if !st.started {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.sse' before 'http.response.start'",
                        ));
                    }
                    if st.complete {
                        return Err(PyRuntimeError::new_err(
                            "Received 'http.response.sse' after response was already complete",
                        ));
                    }
                    let more_body = match message.get_item(pyo3::intern!(py, "more_body"))? {
                        Some(v) => v.is_truthy()?,
                        None => false,
                    };
                    if self.direct_submit && (st.streaming || more_body || st.expects_trailers) {
                        let mut sse_buf = Vec::new();
                        encode_sse_message_into(message, &mut sse_buf)?;
                        stream_flushes[0] =
                            Self::prepare_stream_chunk_locked(&mut st, &sse_buf, more_body)?;
                    } else {
                        Self::materialize_single_into_buf(py, &mut st);
                        encode_sse_message_into(message, &mut st.body_buf)?;
                        if !more_body {
                            st.complete = true;
                            if self.direct_submit
                                && st.immediate_submit
                                && !st.submitted
                                && (!st.expects_trailers || st.trailers_done)
                            {
                                immediate_flush = Some(Self::extract_prepared_from_guard(
                                    self.request_id,
                                    &mut st,
                                ));
                            }
                        }
                    }
                }
                other => {
                    return Err(PyRuntimeError::new_err(format!(
                        "Unexpected ASGI send message type: {other:?}"
                    )));
                }
            }
        }

        for flush in stream_flushes.into_iter().flatten() {
            self.flush_stream_chunk(py, flush)?;
        }

        if let Some(flushed) = immediate_flush {
            ResponseSubmitter::submit_raw_inner(
                py,
                flushed.request_id,
                flushed.status,
                &flushed.headers_raw,
                flushed.body.as_slice(py),
            )?;
        }

        get_empty_awaitable(py)
    }

    pub fn notify_disconnect(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnected.store(true, Ordering::Release);
        let maybe_fut = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
            st.disconnect_future.take()
        };
        if let Some(fut) = maybe_fut {
            let disc = build_http_disconnect_dict(py)?;
            let _ = fut
                .bind(py)
                .call_method1(pyo3::intern!(py, "set_result"), (disc,));
        }
        Ok(())
    }

    #[getter]
    pub fn started(&self) -> bool {
        self.state.lock().is_ok_and(|st| st.started)
    }

    #[getter]
    pub fn complete(&self) -> bool {
        self.state.lock().is_ok_and(|st| st.complete)
    }

    #[getter]
    pub fn status(&self) -> u16 {
        self.state.lock().map_or(200, |st| st.status)
    }

    pub fn take_response(&self, py: Python<'_>) -> PyResult<Response> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("ASGI state lock poisoned"))?;
        if !st.started {
            return Err(PyRuntimeError::new_err(
                "ASGI application did not send 'http.response.start' before completing",
            ));
        }
        let body = if let Some(py_b) = st.single_body_py.take() {
            Bytes::copy_from_slice(py_b.bind(py).as_bytes())
        } else {
            Bytes::from(std::mem::take(&mut st.body_buf))
        };
        let headers = decode_headers_raw(&st.headers_raw);
        st.headers_raw.clear();
        Ok(Response {
            status: st.status,
            body,
            headers,
            request_id: self.request_id,
        })
    }
}

pub(crate) const JSON_CONTENT_TYPE_COMPACT: &[u8] = b"\x0ccontent-type\x10\x00application/json";
pub(crate) const NATIVE_ERROR_403_BODY: &[u8] = b"forbidden";
pub(crate) const NATIVE_ERROR_500_BODY: &[u8] = b"internal server error";

static ENCODE_JSON_BYTES_FN: pyo3::sync::PyOnceLock<Py<PyAny>> = pyo3::sync::PyOnceLock::new();
static TRY_SUBMIT_NATIVE_SPECIAL_FN: pyo3::sync::PyOnceLock<Py<PyAny>> =
    pyo3::sync::PyOnceLock::new();

enum NativeSpecialOutcome<'py> {
    NotSpecial,
    SubmittedInline,
    StreamCoro(Bound<'py, PyAny>),
}

fn try_submit_native_special<'py>(
    py: Python<'py>,
    request_id: u64,
    default_status: u16,
    raw: &Bound<'py, PyAny>,
) -> PyResult<NativeSpecialOutcome<'py>> {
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
        return Ok(NativeSpecialOutcome::NotSpecial);
    }
    if let Ok(stream) = raw.cast::<crate::grpc::GrpcResponseStream>() {
        stream.get().finish_unfinished(py)?;
        return Ok(NativeSpecialOutcome::SubmittedInline);
    }
    let candidate = raw.is_instance_of::<PyTuple>()
        || raw.hasattr(pyo3::intern!(py, "__aiter__"))?
        || raw.hasattr(pyo3::intern!(py, "buffer_view"))?
        || raw.hasattr(pyo3::intern!(py, "status_code"))?
        || raw.hasattr(pyo3::intern!(py, "status"))?;
    if !candidate {
        return Ok(NativeSpecialOutcome::NotSpecial);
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
        return Ok(NativeSpecialOutcome::NotSpecial);
    }
    if res.is(PyBool::new(py, true)) || res.is_none() {
        return Ok(NativeSpecialOutcome::SubmittedInline);
    }
    Ok(NativeSpecialOutcome::StreamCoro(res))
}

fn prepare_native_flushed_response(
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

fn prepare_native_error_response(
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
            body: PreparedRawBody::Owned(NATIVE_ERROR_403_BODY.to_vec()),
        }
    } else {
        FlushedProtocolResponse {
            request_id,
            status: 500,
            headers_raw: ERROR_500_HEADERS_RAW.to_vec(),
            body: PreparedRawBody::Owned(NATIVE_ERROR_500_BODY.to_vec()),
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
    fn on_return(&self, py: Python<'_>, ret_val: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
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
                    NativeSpecialOutcome::SubmittedInline => return Ok(None),
                    NativeSpecialOutcome::StreamCoro(coro) => return Ok(Some(coro.unbind())),
                    NativeSpecialOutcome::NotSpecial => {}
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

    fn log_error(&self, py: Python<'_>, protocol_label: &str, err: &PyErr) {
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

    fn on_error(&self, py: Python<'_>, err: &PyErr) -> PyResult<()> {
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

/// Rust coroutine continuation resuming a coroutine that yielded on its initial `PyIter_Send`.
#[pyclass(name = "_SteppedCoroutine", immutable_type)]
pub struct SteppedCoroutine {
    coro: Option<Py<PyAny>>,
    first_yielded: Option<Py<PyAny>>,
    finalizer: Option<ProtocolFinalizer>,
    self_task: Option<Py<PyAny>>,
    protocol_label: &'static str,
}

impl SteppedCoroutine {
    fn step_ptr(&mut self, py: Python<'_>, mut arg_ptr: *mut ffi::PyObject) -> PyResult<Py<PyAny>> {
        if let Some(first) = self.first_yielded.take() {
            return Ok(first);
        }
        loop {
            let Some(ref coro) = self.coro else {
                return Err(PyStopIteration::new_err(py.None()));
            };
            let mut yielded: *mut ffi::PyObject = std::ptr::null_mut();
            // SAFETY: GIL is attached (`py`); `coro.as_ptr()` and `arg_ptr` stay borrowed for
            // `PyIter_Send`, which writes a fresh owned `PyObject*` to `yielded` on `PYGEN_NEXT`/`PYGEN_RETURN`.
            let send_res = unsafe { ffi::PyIter_Send(coro.as_ptr(), arg_ptr, &mut yielded) };
            match send_res {
                ffi::PySendResult::PYGEN_NEXT => {
                    // SAFETY: `PYGEN_NEXT` guarantees `yielded` is a non-null freshly owned
                    // `PyObject*` returned by `PyIter_Send` with the GIL attached.
                    return Ok(unsafe { Bound::from_owned_ptr(py, yielded) }.unbind());
                }
                ffi::PySendResult::PYGEN_RETURN => {
                    let ret_val = if yielded.is_null() {
                        py.None()
                    } else {
                        // SAFETY: `PYGEN_RETURN` with non-null `yielded` transfers a freshly owned
                        // `PyObject*` return value from `PyIter_Send` with the GIL attached.
                        unsafe { Bound::from_owned_ptr(py, yielded) }.unbind()
                    };
                    self.coro = None;
                    if let Some(fin) = self.finalizer.take()
                        && let Some(followup_coro) = fin.on_return(py, ret_val.bind(py))?
                    {
                        self.coro = Some(followup_coro);
                        self.finalizer = Some(ProtocolFinalizer::StreamDone);
                        // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to immortal `None`.
                        arg_ptr = unsafe { ffi::Py_None() };
                        continue;
                    }
                    self.self_task = None;
                    return Err(PyStopIteration::new_err(ret_val));
                }
                ffi::PySendResult::PYGEN_ERROR => {
                    let err = PyErr::fetch(py);
                    self.coro = None;
                    self.self_task = None;
                    match self.finalizer.as_ref() {
                        Some(fin) => fin.log_error(py, self.protocol_label, &err),
                        None => log_app_exception(
                            py,
                            self.protocol_label,
                            &err,
                            AppExceptionContext::default(),
                        ),
                    }
                    if let Some(fin) = self.finalizer.take() {
                        let _ = fin.on_error(py, &err);
                    }
                    return Err(PyStopIteration::new_err(py.None()));
                }
            }
        }
    }
}

#[pymethods]
impl SteppedCoroutine {
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to immortal `None`
        // kept valid for the synchronous `step_ptr` call.
        self.step_ptr(py, unsafe { ffi::Py_None() })
    }

    fn send(&mut self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.step_ptr(py, value.as_ptr())
    }

    #[pyo3(signature = (typ, val=None, tb=None))]
    fn throw(
        &mut self,
        py: Python<'_>,
        typ: &Bound<'_, PyAny>,
        val: Option<&Bound<'_, PyAny>>,
        tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.first_yielded = None;
        let Some(ref coro) = self.coro else {
            return Err(PyStopIteration::new_err(py.None()));
        };
        let res = match (val, tb) {
            (None, None) => coro
                .bind(py)
                .call_method1(pyo3::intern!(py, "throw"), (typ,)),
            (Some(v), None) => coro
                .bind(py)
                .call_method1(pyo3::intern!(py, "throw"), (typ, v)),
            (v, t) => coro.bind(py).call_method1(
                pyo3::intern!(py, "throw"),
                (
                    typ,
                    v.map_or_else(|| py.None(), |x| x.clone().unbind()),
                    t.map_or_else(|| py.None(), |x| x.clone().unbind()),
                ),
            ),
        };
        match res {
            Ok(yielded) => Ok(yielded.unbind()),
            Err(err) => {
                self.coro = None;
                if err.is_instance_of::<PyStopIteration>(py) {
                    if let Some(fin) = self.finalizer.take() {
                        let val_bound = err
                            .value(py)
                            .getattr(pyo3::intern!(py, "value"))
                            .unwrap_or_else(|_| py.None().into_bound(py));
                        if let Some(followup_coro) = fin.on_return(py, &val_bound)? {
                            self.coro = Some(followup_coro);
                            self.finalizer = Some(ProtocolFinalizer::StreamDone);
                            // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to
                            // immortal `None` kept valid for the `step_ptr` call.
                            return self.step_ptr(py, unsafe { ffi::Py_None() });
                        }
                    }
                    self.self_task = None;
                    return Err(err);
                }
                self.self_task = None;
                if let Ok(asyncio) = py.import(pyo3::intern!(py, "asyncio"))
                    && let Ok(cancelled_cls) = asyncio.getattr(pyo3::intern!(py, "CancelledError"))
                    && err.value(py).is_instance(&cancelled_cls).unwrap_or(false)
                {
                    if let Some(ProtocolFinalizer::Asgi(proto)) = self.finalizer.take() {
                        let proto_ref = proto.bind(py).get();
                        if proto_ref.is_streaming_open() {
                            let _ = proto_ref.finalize_async_error(py);
                        }
                    }
                    return Err(err);
                }
                match self.finalizer.as_ref() {
                    Some(fin) => fin.log_error(py, self.protocol_label, &err),
                    None => log_app_exception(
                        py,
                        self.protocol_label,
                        &err,
                        AppExceptionContext::default(),
                    ),
                }
                if let Some(fin) = self.finalizer.take() {
                    let _ = fin.on_error(py, &err);
                }
                Err(PyStopIteration::new_err(py.None()))
            }
        }
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        self.first_yielded = None;
        self.self_task = None;
        self.finalizer = None;
        if let Some(coro) = self.coro.take() {
            let _ = coro.bind(py).call_method0(pyo3::intern!(py, "close"));
        }
        Ok(())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.coro)?;
        visit.call(&self.first_yielded)?;
        visit.call(&self.self_task)?;
        match self.finalizer {
            Some(ProtocolFinalizer::Asgi(ref proto)) => visit.call(proto)?,
            Some(ProtocolFinalizer::Rsgi(ref proto)) => visit.call(proto)?,
            Some(ProtocolFinalizer::Native { .. } | ProtocolFinalizer::StreamDone) | None => {}
        }
        Ok(())
    }

    fn __clear__(&mut self) {
        self.coro = None;
        self.first_yielded = None;
        self.finalizer = None;
        self.self_task = None;
    }
}

pub(crate) fn spawn_stepped_coroutine<'py>(
    py: Python<'py>,
    loop_bound: &Bound<'py, PyAny>,
    coro: Py<PyAny>,
    first_yielded: Py<PyAny>,
    finalizer: ProtocolFinalizer,
    protocol_label: &'static str,
) -> PyResult<Bound<'py, PyAny>> {
    let stepped = Py::new(
        py,
        SteppedCoroutine {
            coro: Some(coro),
            first_yielded: Some(first_yielded),
            finalizer: Some(finalizer),
            self_task: None,
            protocol_label,
        },
    )?;
    let task = loop_bound.call_method1(pyo3::intern!(py, "create_task"), (stepped.bind(py),))?;
    stepped.borrow_mut(py).self_task = Some(task.clone().unbind());
    Ok(task)
}

#[derive(Clone)]
pub(crate) enum BatchTargets {
    Contiguous(Arc<BatchSnapshot>),
    Indexed(Arc<BatchSnapshot>, Vec<usize>),
    Requests(Vec<(Arc<BatchSnapshot>, usize)>),
}

impl BatchTargets {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Contiguous(snap) => snap.is_empty(),
            Self::Indexed(_, idxs) => idxs.is_empty(),
            Self::Requests(reqs) => reqs.is_empty(),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Contiguous(snap) => snap.len(),
            Self::Indexed(_, idxs) => idxs.len(),
            Self::Requests(reqs) => reqs.len(),
        }
    }

    pub(crate) fn for_each(
        &self,
        mut f: impl FnMut(&Arc<BatchSnapshot>, usize) -> PyResult<()>,
    ) -> PyResult<()> {
        match self {
            Self::Contiguous(snap) => {
                for idx in 0..snap.len() {
                    f(snap, idx)?;
                }
            }
            Self::Indexed(snap, idxs) => {
                for &idx in idxs {
                    f(snap, idx)?;
                }
            }
            Self::Requests(reqs) => {
                for (snap, idx) in reqs {
                    f(snap, *idx)?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn collect_batch_targets(
    batch: &Bound<'_, PyAny>,
    indices: Option<Vec<usize>>,
) -> PyResult<BatchTargets> {
    if let Ok(rb) = batch.cast::<RequestBatch>() {
        let snap = Arc::clone(&rb.borrow().snapshot);
        if let Some(idxs) = indices {
            for &idx in &idxs {
                if idx >= snap.len() {
                    return Err(PyIndexError::new_err("batch index out of range"));
                }
            }
            return Ok(BatchTargets::Indexed(snap, idxs));
        }
        return Ok(BatchTargets::Contiguous(snap));
    }

    let mut pairs = Vec::with_capacity(batch.len().unwrap_or(8));
    for item in batch.try_iter()? {
        let item = item?;
        let req = item
            .cast::<Request>()
            .map_err(|_| PyTypeError::new_err("batch items must be RequestBatch or Request"))?;
        let req_ref = req.get();
        pairs.push((Arc::clone(&req_ref.batch), req_ref.index));
    }
    if let Some(idxs) = indices {
        let mut selected = Vec::with_capacity(idxs.len());
        for idx in idxs {
            let entry = pairs
                .get(idx)
                .ok_or_else(|| PyIndexError::new_err("batch index out of range"))?;
            selected.push((Arc::clone(&entry.0), entry.1));
        }
        return Ok(BatchTargets::Requests(selected));
    }
    Ok(BatchTargets::Requests(pairs))
}

pub(crate) fn current_running_loop(py: Python<'_>) -> Option<Bound<'_, PyAny>> {
    let asyncio = py.import(pyo3::intern!(py, "asyncio")).ok()?;
    let lp = asyncio
        .call_method0(pyo3::intern!(py, "_get_running_loop"))
        .ok()?;
    if lp.is_none() { None } else { Some(lp) }
}

pub(crate) enum LoopExecutionMode<'py> {
    Inline {
        active_loop: Option<Bound<'py, PyAny>>,
        drive_until_complete: bool,
    },
    CrossThread(Bound<'py, PyAny>),
}

pub(crate) fn classify_loop_mode<'py>(
    py: Python<'py>,
    loop_obj: Option<&Bound<'py, PyAny>>,
) -> PyResult<LoopExecutionMode<'py>> {
    let running = current_running_loop(py);
    match loop_obj {
        None => Ok(LoopExecutionMode::Inline {
            active_loop: running,
            drive_until_complete: false,
        }),
        Some(lp) if lp.is_none() => Ok(LoopExecutionMode::Inline {
            active_loop: running,
            drive_until_complete: false,
        }),
        Some(lp) => {
            if let Some(ref cur) = running
                && cur.is(lp)
            {
                return Ok(LoopExecutionMode::Inline {
                    active_loop: Some(lp.clone()),
                    drive_until_complete: false,
                });
            }
            let is_running = lp
                .call_method0(pyo3::intern!(py, "is_running"))?
                .is_truthy()?;
            if is_running {
                Ok(LoopExecutionMode::CrossThread(lp.clone()))
            } else {
                Ok(LoopExecutionMode::Inline {
                    active_loop: Some(lp.clone()),
                    drive_until_complete: true,
                })
            }
        }
    }
}

#[pyclass(name = "_AsgiBatchLoopCallback", frozen, immutable_type)]
struct AsgiBatchLoopCallback {
    app: Py<PyAny>,
    targets: BatchTargets,
    loop_obj: Py<PyAny>,
    root_path: String,
    lifespan_state: Option<Py<PyDict>>,
}

#[pymethods]
impl AsgiBatchLoopCallback {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let _ = drive_asgi_targets_inline(
            py,
            self.app.bind(py),
            &self.targets,
            Some(self.loop_obj.bind(py)),
            false,
            &self.root_path,
            self.lifespan_state.as_ref().map(|d| d.bind(py)),
        )?;
        Ok(())
    }
}

enum CoroStep<'py> {
    Return(Bound<'py, PyAny>),
    Error(PyErr),
    Yielded(Py<PyAny>),
}

fn step_coro_once<'py>(py: Python<'py>, coro: &Bound<'py, PyAny>) -> CoroStep<'py> {
    let mut yielded: *mut ffi::PyObject = std::ptr::null_mut();
    // SAFETY: GIL is attached (`py`); `coro.as_ptr()` and `Py_None()` stay borrowed for
    // `PyIter_Send`, which writes a fresh owned `PyObject*` into `yielded` on `PYGEN_NEXT`/`PYGEN_RETURN`.
    match unsafe { ffi::PyIter_Send(coro.as_ptr(), ffi::Py_None(), &mut yielded) } {
        ffi::PySendResult::PYGEN_RETURN => {
            let ret = if yielded.is_null() {
                py.None().into_bound(py)
            } else {
                // SAFETY: `PYGEN_RETURN` with non-null `yielded` transfers a freshly owned `PyObject*`.
                unsafe { Bound::from_owned_ptr(py, yielded) }
            };
            CoroStep::Return(ret)
        }
        ffi::PySendResult::PYGEN_ERROR => CoroStep::Error(PyErr::fetch(py)),
        ffi::PySendResult::PYGEN_NEXT => {
            // SAFETY: `PYGEN_NEXT` guarantees `yielded` is a non-null freshly owned `PyObject*`.
            CoroStep::Yielded(unsafe { Bound::from_owned_ptr(py, yielded) }.unbind())
        }
    }
}

fn resolve_inline_loop<'py>(
    py: Python<'py>,
    active_loop: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    match active_loop {
        Some(l) => Ok(l.clone()),
        None => py
            .import(pyo3::intern!(py, "asyncio"))?
            .call_method0(pyo3::intern!(py, "get_running_loop")),
    }
}

fn flush_and_gather_inline(
    py: Python<'_>,
    ready_responses: Vec<FlushedProtocolResponse>,
    spawned_tasks: &[Bound<'_, PyAny>],
    active_loop: Option<&Bound<'_, PyAny>>,
    drive_until_complete: bool,
) -> PyResult<()> {
    if !ready_responses.is_empty() {
        ResponseSubmitter::submit_batch_flushed(py, ready_responses)?;
    }

    if drive_until_complete
        && !spawned_tasks.is_empty()
        && let Some(lp) = active_loop
    {
        let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
        let gather = asyncio.getattr(pyo3::intern!(py, "gather"))?;
        let args = PyTuple::new(py, spawned_tasks)?;
        let gathered = gather.call1(args)?;
        lp.call_method1(pyo3::intern!(py, "run_until_complete"), (gathered,))?;
    }
    Ok(())
}

fn drive_asgi_targets_inline(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    targets: &BatchTargets,
    active_loop: Option<&Bound<'_, PyAny>>,
    drive_until_complete: bool,
    root_path: &str,
    lifespan_state: Option<&Bound<'_, PyDict>>,
) -> PyResult<usize> {
    if targets.is_empty() {
        return Ok(0);
    }

    let normalized_root = root_path.trim_end_matches('/');
    let shared_root: Arc<str> = Arc::from(normalized_root);
    let shared_lifespan: Option<Py<PyDict>> = lifespan_state
        .filter(|d| !d.is_empty())
        .map(|d| d.clone().unbind());
    let loop_py_opt = active_loop.map(|l| l.clone().unbind());
    let mut ready_responses: Vec<FlushedProtocolResponse> = Vec::with_capacity(targets.len());
    let mut spawned_tasks: Vec<Bound<'_, PyAny>> = Vec::new();
    let mut completed_inline = 0usize;

    targets.for_each(|snap, idx| {
        let mut scope =
            AsgiScope::new_with_shared_root(Arc::clone(snap), idx, Arc::clone(&shared_root));
        if let Some(ref ls) = shared_lifespan {
            scope.set_lifespan_state(ls.clone_ref(py));
        }
        let scope_py = Py::new(py, scope)?;
        let proto = AsgiProtocol::from_batch(
            Arc::clone(snap),
            idx,
            loop_py_opt.as_ref().map(|l| l.clone_ref(py)),
        );
        let proto_py = Py::new(py, proto)?;
        let proto_bound = proto_py.bind(py);
        let receive_fn = proto_bound.getattr(pyo3::intern!(py, "receive"))?;

        let coro = match app.call1((scope_py.bind(py), receive_fn, proto_bound)) {
            Ok(c) => c,
            Err(err) => {
                if !is_payload_too_large(py, &err) {
                    log_app_exception(
                        py,
                        "ASGI",
                        &err,
                        AppExceptionContext {
                            method: Some(snap.node(idx).method_name()),
                            path: Some(snap.path(idx)),
                            request_id: Some(snap.node(idx).correlation_id),
                        },
                    );
                }
                if let Some(err_resp) = proto_bound.get().take_error_for_batch(py, &err) {
                    ready_responses.push(err_resp);
                }
                completed_inline += 1;
                return Ok(());
            }
        };

        match step_coro_once(py, &coro) {
            CoroStep::Return(_) => {
                if let Some(resp) = proto_bound.get().take_completed_for_batch(py, true)? {
                    ready_responses.push(resp);
                }
                completed_inline += 1;
            }
            CoroStep::Error(err) => {
                if !is_payload_too_large(py, &err) {
                    log_app_exception(
                        py,
                        "ASGI",
                        &err,
                        AppExceptionContext {
                            method: Some(snap.node(idx).method_name()),
                            path: Some(snap.path(idx)),
                            request_id: Some(snap.node(idx).correlation_id),
                        },
                    );
                }
                if let Some(err_resp) = proto_bound.get().take_error_for_batch(py, &err) {
                    ready_responses.push(err_resp);
                }
                completed_inline += 1;
            }
            CoroStep::Yielded(first_yielded) => {
                if let Some(resp) = proto_bound.get().take_completed_for_batch(py, false)? {
                    ready_responses.push(resp);
                }
                let lp = resolve_inline_loop(py, active_loop)?;
                let task = spawn_stepped_coroutine(
                    py,
                    &lp,
                    coro.unbind(),
                    first_yielded,
                    ProtocolFinalizer::Asgi(proto_py),
                    "ASGI",
                )?;
                if drive_until_complete {
                    spawned_tasks.push(task);
                }
            }
        }
        Ok(())
    })?;

    flush_and_gather_inline(
        py,
        ready_responses,
        &spawned_tasks,
        active_loop,
        drive_until_complete,
    )?;

    Ok(completed_inline)
}

/// Drive a batch of ASGI 3.0 HTTP requests using C-API `PyIter_Send` single-step execution.
#[pyfunction]
#[pyo3(
    name = "drive_asgi_batch",
    signature = (app, batch, *, loop_obj=None, root_path="", lifespan_state=None, indices=None)
)]
pub fn drive_asgi_batch(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    batch: &Bound<'_, PyAny>,
    loop_obj: Option<&Bound<'_, PyAny>>,
    root_path: &str,
    lifespan_state: Option<&Bound<'_, PyDict>>,
    indices: Option<Vec<usize>>,
) -> PyResult<usize> {
    let targets = collect_batch_targets(batch, indices)?;
    if targets.is_empty() {
        return Ok(0);
    }

    match classify_loop_mode(py, loop_obj)? {
        LoopExecutionMode::Inline {
            active_loop,
            drive_until_complete,
        } => drive_asgi_targets_inline(
            py,
            app,
            &targets,
            active_loop.as_ref(),
            drive_until_complete,
            root_path,
            lifespan_state,
        ),
        LoopExecutionMode::CrossThread(lp) => {
            let cb = Py::new(
                py,
                AsgiBatchLoopCallback {
                    app: app.clone().unbind(),
                    targets,
                    loop_obj: lp.clone().unbind(),
                    root_path: root_path.to_string(),
                    lifespan_state: lifespan_state.map(|d| d.clone().unbind()),
                },
            )?;
            lp.call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cb,))?;
            Ok(0)
        }
    }
}

#[pyclass(name = "_NativeBatchLoopCallback", frozen, immutable_type)]
struct NativeBatchLoopCallback {
    items: Py<PyAny>,
    loop_obj: Py<PyAny>,
}

#[pymethods]
impl NativeBatchLoopCallback {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let _ = drive_native_items_inline(
            py,
            self.items.bind(py),
            Some(self.loop_obj.bind(py)),
            false,
        )?;
        Ok(())
    }
}

fn drive_native_items_inline(
    py: Python<'_>,
    items: &Bound<'_, PyAny>,
    active_loop: Option<&Bound<'_, PyAny>>,
    drive_until_complete: bool,
) -> PyResult<usize> {
    let cap = items.len().unwrap_or(8);
    if cap == 0 {
        return Ok(0);
    }
    let mut ready_responses: Vec<FlushedProtocolResponse> = Vec::with_capacity(cap);
    let mut spawned_tasks: Vec<Bound<'_, PyAny>> = Vec::new();
    let mut completed_inline = 0usize;

    for entry in items.try_iter()? {
        let entry = entry?;
        let tup = entry.cast::<PyTuple>()?;
        if tup.len() < 2 {
            return Err(PyTypeError::new_err(
                "drive_native_batch items must be (request_id, coro[, status_code]) tuples",
            ));
        }
        let request_id = tup.get_item(0)?.extract::<u64>()?;
        let coro = tup.get_item(1)?;
        let default_status = if tup.len() >= 3 {
            tup.get_item(2)?.extract::<u16>().unwrap_or(200)
        } else {
            200
        };

        match step_coro_once(py, &coro) {
            CoroStep::Return(ret_bound) => {
                match try_submit_native_special(py, request_id, default_status, &ret_bound) {
                    Ok(NativeSpecialOutcome::SubmittedInline) => {
                        completed_inline += 1;
                    }
                    Ok(NativeSpecialOutcome::StreamCoro(stream_coro)) => {
                        match step_coro_once(py, &stream_coro) {
                            CoroStep::Return(_) => {
                                completed_inline += 1;
                            }
                            CoroStep::Error(err) => {
                                log_app_exception(
                                    py,
                                    "NativeStream",
                                    &err,
                                    AppExceptionContext {
                                        request_id: Some(request_id),
                                        ..AppExceptionContext::default()
                                    },
                                );
                                completed_inline += 1;
                            }
                            CoroStep::Yielded(first_yielded) => {
                                let lp = resolve_inline_loop(py, active_loop)?;
                                let task = spawn_stepped_coroutine(
                                    py,
                                    &lp,
                                    stream_coro.unbind(),
                                    first_yielded,
                                    ProtocolFinalizer::StreamDone,
                                    "NativeStream",
                                )?;
                                if drive_until_complete {
                                    spawned_tasks.push(task);
                                }
                            }
                        }
                    }
                    Ok(NativeSpecialOutcome::NotSpecial) => {
                        match prepare_native_flushed_response(
                            py,
                            request_id,
                            default_status,
                            &ret_bound,
                        ) {
                            Ok(flushed) => ready_responses.push(flushed),
                            Err(err) => {
                                log_app_exception(
                                    py,
                                    "Native",
                                    &err,
                                    AppExceptionContext {
                                        request_id: Some(request_id),
                                        ..AppExceptionContext::default()
                                    },
                                );
                                ready_responses
                                    .push(prepare_native_error_response(py, request_id, &err));
                            }
                        }
                        completed_inline += 1;
                    }
                    Err(err) => {
                        log_app_exception(
                            py,
                            "Native",
                            &err,
                            AppExceptionContext {
                                request_id: Some(request_id),
                                ..AppExceptionContext::default()
                            },
                        );
                        ready_responses.push(prepare_native_error_response(py, request_id, &err));
                        completed_inline += 1;
                    }
                }
            }
            CoroStep::Error(err) => {
                log_app_exception(
                    py,
                    "Native",
                    &err,
                    AppExceptionContext {
                        request_id: Some(request_id),
                        ..AppExceptionContext::default()
                    },
                );
                ready_responses.push(prepare_native_error_response(py, request_id, &err));
                completed_inline += 1;
            }
            CoroStep::Yielded(first_yielded) => {
                let lp = resolve_inline_loop(py, active_loop)?;
                let task = spawn_stepped_coroutine(
                    py,
                    &lp,
                    coro.unbind(),
                    first_yielded,
                    ProtocolFinalizer::Native {
                        request_id,
                        default_status,
                    },
                    "Native",
                )?;
                if drive_until_complete {
                    spawned_tasks.push(task);
                }
            }
        }
    }

    flush_and_gather_inline(
        py,
        ready_responses,
        &spawned_tasks,
        active_loop,
        drive_until_complete,
    )?;

    Ok(completed_inline)
}

/// Step a batch of native `async def` handler coroutines in C via `PyIter_Send`.
#[pyfunction]
#[pyo3(name = "drive_native_batch", signature = (items, *, loop_obj=None))]
pub fn drive_native_batch(
    py: Python<'_>,
    items: &Bound<'_, PyAny>,
    loop_obj: Option<&Bound<'_, PyAny>>,
) -> PyResult<usize> {
    if items.len().unwrap_or(0) == 0 {
        return Ok(0);
    }
    match classify_loop_mode(py, loop_obj)? {
        LoopExecutionMode::Inline {
            active_loop,
            drive_until_complete,
        } => drive_native_items_inline(py, items, active_loop.as_ref(), drive_until_complete),
        LoopExecutionMode::CrossThread(lp) => {
            let cb = Py::new(
                py,
                NativeBatchLoopCallback {
                    items: items.clone().unbind(),
                    loop_obj: lp.clone().unbind(),
                },
            )?;
            lp.call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cb,))?;
            Ok(0)
        }
    }
}
