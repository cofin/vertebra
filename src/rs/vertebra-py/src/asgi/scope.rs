//! Lazy ASGI 3.0 scope with a 20-slot inline key table (`0..14` ASGI + `14..20` Litestar v2/v3).

use std::collections::HashMap;
use std::mem::MaybeUninit;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use pyo3::exceptions::{PyKeyError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use smallvec::SmallVec;

use vertebra_core::transport::{BatchSnapshot, encode_headers_compact};

use crate::headers::{
    build_pylist_exact, build_pytuple2, decode_asgi_headers, format_ip_py, path_params_dict,
    percent_decode_utf8, strip_root_path, wire_str,
};
use crate::request::Request;
use crate::request::SyntheticRequest;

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
const IDX_PATH_PARAMS: usize = 16;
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

static EMPTY_ROOT_PATH: OnceLock<Arc<str>> = OnceLock::new();
static ASGI_VERSION_DICT: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();
static DEFAULT_SERVER_TUPLE: pyo3::sync::PyOnceLock<Py<PyTuple>> = pyo3::sync::PyOnceLock::new();
static DEFAULT_CLIENT_TUPLE: pyo3::sync::PyOnceLock<Py<PyTuple>> = pyo3::sync::PyOnceLock::new();
static EMPTY_BYTES: pyo3::sync::PyOnceLock<Py<PyBytes>> = pyo3::sync::PyOnceLock::new();
static DEFAULT_KNOWN_KEYS_PY: pyo3::sync::PyOnceLock<[Py<PyString>; 14]> =
    pyo3::sync::PyOnceLock::new();
#[cfg(not(Py_3_15))]
static EXTENSION_KEYS_PY: pyo3::sync::PyOnceLock<[Py<PyString>; 5]> = pyo3::sync::PyOnceLock::new();
#[cfg(Py_3_15)]
static PLAINTEXT_EXTENSIONS: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();
#[cfg(Py_3_15)]
static TLS_EXTENSIONS: pyo3::sync::PyOnceLock<Py<PyDict>> = pyo3::sync::PyOnceLock::new();

#[inline]
pub(crate) fn empty_root_path() -> Arc<str> {
    Arc::clone(EMPTY_ROOT_PATH.get_or_init(|| Arc::from("")))
}

#[inline]
fn default_known_keys_py(py: Python<'_>) -> &[Py<PyString>; 14] {
    DEFAULT_KNOWN_KEYS_PY.get_or_init(py, || {
        std::array::from_fn(|idx| intern_known_key(py, idx).clone().unbind())
    })
}

#[inline]
pub(crate) fn default_server_tuple(py: Python<'_>) -> PyResult<Py<PyTuple>> {
    DEFAULT_SERVER_TUPLE
        .get_or_try_init(py, || -> PyResult<Py<PyTuple>> {
            let t = PyTuple::new(
                py,
                [
                    pyo3::intern!(py, "127.0.0.1").clone().into_any(),
                    8000i32.into_pyobject(py)?.into_any(),
                ],
            )?;
            mark_immortal_if_supported(t.as_any());
            Ok(t.unbind())
        })
        .map(|t| t.clone_ref(py))
}

#[inline]
fn default_client_tuple(py: Python<'_>) -> PyResult<Py<PyTuple>> {
    DEFAULT_CLIENT_TUPLE
        .get_or_try_init(py, || -> PyResult<Py<PyTuple>> {
            let t = PyTuple::new(
                py,
                [
                    pyo3::intern!(py, "127.0.0.1").clone().into_any(),
                    0i32.into_pyobject(py)?.into_any(),
                ],
            )?;
            mark_immortal_if_supported(t.as_any());
            Ok(t.unbind())
        })
        .map(|t| t.clone_ref(py))
}

#[inline]
fn empty_pybytes(py: Python<'_>) -> Py<PyBytes> {
    EMPTY_BYTES
        .get_or_init(py, || {
            let b = PyBytes::new(py, b"");
            mark_immortal_if_supported(b.as_any());
            b.unbind()
        })
        .clone_ref(py)
}

#[inline]
fn intern_or_wire_path<'py>(py: Python<'py>, s: &str) -> PyResult<Bound<'py, PyString>> {
    match s {
        "" => Ok(pyo3::intern!(py, "").clone()),
        "/" => Ok(pyo3::intern!(py, "/").clone()),
        _ => wire_str(py, s.as_bytes()),
    }
}

#[cfg(all(Py_3_14, not(Py_3_15), Py_GIL_DISABLED, unix))]
unsafe extern "C" {
    fn PyUnstable_Object_EnableDeferredRefcount(op: *mut pyo3::ffi::PyObject) -> std::ffi::c_int;
}

#[inline]
pub(crate) fn mark_immortal_if_supported(obj: &Bound<'_, PyAny>) {
    #[cfg(Py_3_15)]
    // SAFETY: Caller holds the GIL (`Bound` witness); `obj.as_ptr()` is a valid non-null `PyObject*`
    // safe to mark immortal on CPython 3.15+ via `PyUnstable_SetImmortal`.
    unsafe {
        let _ = pyo3::ffi::PyUnstable_SetImmortal(obj.as_ptr());
    }
    #[cfg(all(Py_3_14, not(Py_3_15), Py_GIL_DISABLED, unix))]
    // SAFETY: `PyUnstable_Object_EnableDeferredRefcount` is exported by CPython 3.14t and
    // `obj.as_ptr()` is a valid non-null `PyObject*` attached to Python.
    unsafe {
        let _ = PyUnstable_Object_EnableDeferredRefcount(obj.as_ptr());
    }
    #[cfg(not(any(Py_3_15, all(Py_3_14, Py_GIL_DISABLED, unix))))]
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

#[cfg(Py_3_15)]
fn build_empty_capability_entry<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    let fd = pyo3::types::PyFrozenDict::empty(py)?;
    mark_immortal_if_supported(fd.as_any());
    Ok(fd.into_any())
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
        let keys = EXTENSION_KEYS_PY.get_or_init(py, || {
            [
                pyo3::intern!(py, "http.response.pathsend").clone().unbind(),
                pyo3::intern!(py, "http.response.zerocopysend")
                    .clone()
                    .unbind(),
                pyo3::intern!(py, "http.response.trailers").clone().unbind(),
                pyo3::intern!(py, "http.response.sse").clone().unbind(),
                pyo3::intern!(py, "tls").clone().unbind(),
            ]
        });
        let count = if is_tls { 5 } else { 4 };
        // SAFETY: `py` witnesses the attached GIL. `PyDict_New` allocates fresh empty dicts or
        // returns NULL with an exception set. `Bound::from_owned_ptr_or_err` takes immediate
        // ownership so any early return decrefs cleanly. `PyDict_SetItem` borrows both pointers
        // and increments their refcounts; dropping `entry` releases our temporary reference.
        unsafe {
            let ext_ptr = ffi::PyDict_New();
            let ext = Bound::from_owned_ptr_or_err(py, ext_ptr)?.cast_into_unchecked::<PyDict>();
            for key in &keys[..count] {
                let entry_ptr = ffi::PyDict_New();
                let entry = Bound::from_owned_ptr_or_err(py, entry_ptr)?;
                if ffi::PyDict_SetItem(ext.as_ptr(), key.as_ptr(), entry.as_ptr()) < 0 {
                    return Err(PyErr::fetch(py));
                }
            }
            Ok(ext)
        }
    }
}

/// Lazy ASGI 3.0 scope with a 24-slot bitmask-tracked inline cache.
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
        let shared = if root_path.is_empty() {
            empty_root_path()
        } else {
            Arc::from(root_path)
        };
        Self::new_with_shared_root(batch, index, shared)
    }

    /// Build a fresh `AsgiScope` sharing a batch-level `Arc<str>` `root_path`.
    #[inline]
    pub(crate) fn new_with_shared_root(
        batch: Arc<BatchSnapshot>,
        index: usize,
        root_path: Arc<str>,
    ) -> Self {
        let mut deleted_known = INITIAL_UNSET_MASK;
        if !batch.path_params_raw(index).is_empty() {
            deleted_known &= !(1u32 << IDX_PATH_PARAMS);
        }
        Self {
            batch,
            index,
            root_path,
            cached: [const { MaybeUninit::uninit() }; KNOWN_KEYS.len()],
            populated_mask: 0,
            state_cache: None,
            lifespan_state: None,
            deleted_known,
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

    fn get_known_value(&mut self, py: Python<'_>, idx: usize) -> PyResult<Py<PyAny>> {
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
        Ok(val)
    }

    fn get_item_opt(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>> {
        if let Some(idx) = known_key_index(key) {
            if self.is_known_deleted(idx) {
                return Ok(None);
            }
            return self.get_known_value(py, idx).map(Some);
        }
        if let Some(ref extras) = self.extras
            && let Some(val) = extras.get(key)
        {
            return Ok(Some(val.clone_ref(py)));
        }
        Ok(None)
    }

    fn build_known(&self, py: Python<'_>, idx: usize) -> PyResult<Py<PyAny>> {
        let node = self.batch.node(self.index);
        let val: Py<PyAny> = match idx {
            0 => pyo3::intern!(py, "http").clone().into_any().unbind(),
            1 => build_asgi_version_dict(py)?.into_any().unbind(),
            2 => crate::request::intern_http_version(py, node.http_version())
                .into_any()
                .unbind(),
            3 => crate::request::intern_http_method(py, self.batch.method(self.index))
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
                intern_or_wire_path(py, decoded.as_ref())?
                    .into_any()
                    .unbind()
            }
            6 => {
                let full_path = self.batch.path(self.index);
                let stripped = strip_root_path(full_path, self.root_path.as_ref());
                if stripped.is_empty() {
                    empty_pybytes(py).into_any()
                } else {
                    PyBytes::new(py, stripped.as_bytes()).into_any().unbind()
                }
            }
            7 => match self.batch.query(self.index) {
                None | Some("") => empty_pybytes(py).into_any(),
                Some(q) => PyBytes::new(py, q.as_bytes()).into_any().unbind(),
            },
            8 => intern_or_wire_path(py, self.root_path.as_ref())?
                .into_any()
                .unbind(),
            9 => {
                let raw = self.batch.headers_raw(self.index);
                decode_asgi_headers(py, raw)?.into_any().unbind()
            }
            10 => default_server_tuple(py)?.into_any(),
            11 => match self.batch.peer_addr(self.index) {
                Some(addr) => build_pytuple2(
                    py,
                    format_ip_py(py, addr.ip())?.into_any(),
                    i32::from(addr.port()).into_pyobject(py)?.into_any(),
                )?
                .unbind(),
                None => default_client_tuple(py)?.into_any(),
            },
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
            16 => path_params_dict(py, self.batch.path_params_raw(self.index))?
                .into_any()
                .unbind(),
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
    pub fn py_new<'py>(py: Python<'py>, root_path: Option<String>) -> PyResult<Bound<'py, Self>> {
        let snapshot = SyntheticRequest::build("GET", "/", None, b"", b"", 0, 0, "1.1");
        crate::request::new_gc_tracked(py, Self::new(snapshot, 0, root_path.unwrap_or_default()))
    }

    /// Construct a standalone `AsgiScope` directly from HTTP components for unit tests and direct dispatch.
    #[staticmethod]
    #[pyo3(signature = (*, method="GET", path="/", query_string="", headers=None, root_path="", http_version="1.1", scheme="http", body=None))]
    pub fn from_parts<'py>(
        py: Python<'py>,
        method: &str,
        path: &str,
        query_string: &str,
        headers: Option<Vec<(Vec<u8>, Vec<u8>)>>,
        root_path: &str,
        http_version: &str,
        scheme: &str,
        body: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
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
        scope.set_cached(4, wire_str(py, scheme.as_bytes())?.into_any().unbind());
        scope.set_cached(
            5,
            intern_or_wire_path(py, decoded_path.as_ref())?
                .into_any()
                .unbind(),
        );
        scope.set_cached(6, PyBytes::new(py, path.as_bytes()).into_any().unbind());
        crate::request::new_gc_tracked(py, scope)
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
        match self.get_item_opt(py, key)? {
            Some(v) => Ok(v),
            None => Err(PyKeyError::new_err(key.to_string())),
        }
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
        let deleted = (self.deleted_known & ((1u32 << KNOWN_KEYS.len()) - 1)).count_ones() as usize;
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        KNOWN_KEYS.len() - deleted + extra_len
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
        match self.get_item_opt(py, key)? {
            Some(v) => Ok(v),
            None => Ok(default.unwrap_or_else(|| py.None())),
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
        match self.get_item_opt(py, key)? {
            Some(v) => {
                self.__delitem__(py, key)?;
                Ok(v)
            }
            None => match default {
                Some(d) => Ok(d),
                None => Err(PyKeyError::new_err(key.to_string())),
            },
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
                    return self.get_known_value(py, IDX_STATE);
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
        match self.get_item_opt(py, &key)? {
            Some(v) => Ok(v),
            None => {
                let val = default.unwrap_or_else(|| py.None());
                let clone = val.clone_ref(py);
                self.__setitem__(py, key, val);
                Ok(clone)
            }
        }
    }

    fn keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        if self.deleted_known == INITIAL_UNSET_MASK && self.extras.is_none() {
            let table = default_known_keys_py(py);
            // SAFETY: `py` witnesses the attached GIL. `PyList_New(14)` allocates 14 NULL slots
            // owned by `list`; each slot receives an incremented pointer from `table`.
            return unsafe {
                let list_ptr = ffi::PyList_New(14);
                let list =
                    Bound::from_owned_ptr_or_err(py, list_ptr)?.cast_into_unchecked::<PyList>();
                for (idx, key) in table.iter().enumerate() {
                    let ptr = key.as_ptr();
                    ffi::Py_INCREF(ptr);
                    ffi::PyList_SET_ITEM(list.as_ptr(), idx as ffi::Py_ssize_t, ptr);
                }
                Ok(list)
            };
        }
        let mut live_known: SmallVec<[usize; 24]> = SmallVec::new();
        for idx in 0..KNOWN_KEYS.len() {
            if !self.is_known_deleted(idx) {
                live_known.push(idx);
            }
        }
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        let total = live_known.len() + extra_len;
        let known_len = live_known.len();
        let mut extra_iter = self.extras.as_ref().map(|e| e.keys());
        build_pylist_exact(py, total, |pos| {
            if pos < known_len {
                Ok(intern_known_key(py, live_known[pos]).clone().into_any())
            } else {
                let k = extra_iter
                    .as_mut()
                    .and_then(Iterator::next)
                    .expect("extra key count matches extras.len()");
                Ok(PyString::new(py, k).into_any())
            }
        })
    }

    fn values<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut live_known: SmallVec<[usize; 24]> = SmallVec::new();
        for idx in 0..KNOWN_KEYS.len() {
            if !self.is_known_deleted(idx) {
                live_known.push(idx);
            }
        }
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        let known_len = live_known.len();
        let total = known_len + extra_len;
        let mut vals: SmallVec<[Py<PyAny>; 24]> = SmallVec::with_capacity(total);
        for &idx in &live_known {
            vals.push(self.get_known_value(py, idx)?);
        }
        if let Some(ref extras) = self.extras {
            for v in extras.values() {
                vals.push(v.clone_ref(py));
            }
        }
        let mut drain = vals.into_iter();
        build_pylist_exact(py, total, |_| {
            Ok(drain
                .next()
                .expect("value count matches total")
                .into_bound(py))
        })
    }

    fn items<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut live_known: SmallVec<[usize; 24]> = SmallVec::new();
        for idx in 0..KNOWN_KEYS.len() {
            if !self.is_known_deleted(idx) {
                live_known.push(idx);
            }
        }
        let extra_len = self.extras.as_ref().map_or(0, HashMap::len);
        let known_len = live_known.len();
        let total = known_len + extra_len;
        let mut known_vals: SmallVec<[Py<PyAny>; 24]> = SmallVec::with_capacity(known_len);
        for &idx in &live_known {
            known_vals.push(self.get_known_value(py, idx)?);
        }
        let mut known_drain = known_vals.into_iter();
        let mut extra_iter = self.extras.as_ref().map(|e| e.iter());
        let table = default_known_keys_py(py);
        build_pylist_exact(py, total, |pos| {
            if pos < known_len {
                let idx = live_known[pos];
                let key_obj = if idx < table.len() {
                    table[idx].bind(py).clone().into_any()
                } else {
                    intern_known_key(py, idx).clone().into_any()
                };
                let val_obj = known_drain
                    .next()
                    .expect("known value count matches live_known")
                    .into_bound(py);
                build_pytuple2(py, key_obj, val_obj)
            } else {
                let (k, v) = extra_iter
                    .as_mut()
                    .and_then(Iterator::next)
                    .expect("extra pair count matches extras.len()");
                build_pytuple2(py, PyString::new(py, k).into_any(), v.bind(py).clone())
            }
        })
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
        let table = default_known_keys_py(py);
        for idx in 0..KNOWN_KEYS.len() {
            if !self.is_known_deleted(idx) {
                let v = self.get_known_value(py, idx)?;
                let key_ptr = if idx < table.len() {
                    table[idx].as_ptr()
                } else {
                    intern_known_key(py, idx).as_ptr()
                };
                // SAFETY: `py` witnesses the attached GIL; `d`, `key_ptr`, and `v` are valid
                // non-null `PyObject*` pointers kept alive across `PyDict_SetItem`.
                let rc = unsafe { ffi::PyDict_SetItem(d.as_ptr(), key_ptr, v.as_ptr()) };
                if rc < 0 {
                    return Err(PyErr::fetch(py));
                }
            }
        }
        if let Some(ref extras) = self.extras {
            for (k, v) in extras {
                let key_obj = PyString::new(py, k);
                // SAFETY: `py` witnesses the attached GIL; `d`, `key_obj`, and `v` are valid
                // non-null `PyObject*` pointers kept alive across `PyDict_SetItem`.
                let rc = unsafe { ffi::PyDict_SetItem(d.as_ptr(), key_obj.as_ptr(), v.as_ptr()) };
                if rc < 0 {
                    return Err(PyErr::fetch(py));
                }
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

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        let mut mask = self.populated_mask;
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(val) = self.get_cached(idx) {
                visit.call(val)?;
            }
        }
        visit.call(&self.state_cache)?;
        visit.call(&self.lifespan_state)?;
        if let Some(ref extras) = self.extras {
            for val in extras.values() {
                visit.call(val)?;
            }
        }
        Ok(())
    }

    fn __clear__(&mut self) {
        let mut mask = self.populated_mask;
        self.populated_mask = 0;
        let state_cache = self.state_cache.take();
        let lifespan_state = self.lifespan_state.take();
        let extras = self.extras.take();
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
        drop((state_cache, lifespan_state, extras));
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

pub(crate) fn unpack_update_pair(item: &Bound<'_, PyAny>) -> PyResult<(String, Py<PyAny>)> {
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

#[cfg(test)]
mod tests {
    use vertebra_core::transport::encode_path_params;

    use super::*;

    #[test]
    fn asgi_scope_path_is_decoded_path_as_sent() {
        let cases: &[(&str, &str, &str, &[u8])] = &[
            ("//api//items/", "/api", "//items/", b"//items/"),
            ("//api//a%2Fb/", "/api", "//a/b/", b"//a%2Fb/"),
            ("/users//42/", "", "/users//42/", b"/users//42/"),
            ("/tenants//42/", "/tenants/42", "/", b"/"),
            ("/tenants/42/items/", "/tenants/42", "/items/", b"/items/"),
            ("/api/items", "/api", "/items", b"/items"),
            ("/a//bc", "/a/b", "/a//bc", b"/a//bc"),
            ("///", "", "///", b"///"),
        ];

        Python::attach(|py| {
            for &(full_path, root_path, expected_path, expected_raw_path) in cases {
                let snap = SyntheticRequest::build("GET", full_path, None, b"", b"", 1, 0, "1.1");
                let mut scope = AsgiScope::new(snap, 0, root_path.to_owned());

                let path_obj = scope
                    .get_item_opt(py, "path")
                    .expect("path lookup")
                    .expect("path present");
                let path_str = path_obj.bind(py).extract::<String>().expect("path str");
                assert_eq!(path_str, expected_path, "path mismatch for {full_path:?}");

                let raw_obj = scope
                    .get_item_opt(py, "raw_path")
                    .expect("raw_path lookup")
                    .expect("raw_path present");
                let raw_bytes = raw_obj
                    .bind(py)
                    .cast::<PyBytes>()
                    .expect("raw_path bytes")
                    .as_bytes();
                assert_eq!(
                    raw_bytes, expected_raw_path,
                    "raw_path mismatch for {full_path:?}"
                );
            }
        });
    }

    #[test]
    fn asgi_scope_exposes_custom_method_and_mount_path_params() {
        Python::attach(|py| {
            let empty_snap =
                SyntheticRequest::build("PROPFIND", "/dav", None, b"", b"", 2, 0, "1.1");
            let mut empty_scope = AsgiScope::new(empty_snap, 0, String::new());
            let method = empty_scope
                .get_item_opt(py, "method")
                .expect("method lookup")
                .expect("method present")
                .bind(py)
                .extract::<String>()
                .expect("method str");
            assert_eq!(method, "PROPFIND");
            assert!(
                empty_scope
                    .get_item_opt(py, "path_params")
                    .expect("empty path_params lookup")
                    .is_none(),
                "slot 16 must remain unset when path_params_raw is empty"
            );

            let params_raw = encode_path_params([("tenant", "acme"), ("id", "42")]);
            let param_snap = SyntheticRequest::build_with_path_params(
                "MKCOL",
                "/tenants/acme/items/42",
                None,
                b"",
                b"",
                3,
                0,
                "1.1",
                0,
                &params_raw,
                None,
            );
            let mut param_scope = AsgiScope::new(param_snap, 0, String::new());
            let custom_method = param_scope
                .get_item_opt(py, "method")
                .expect("custom method lookup")
                .expect("custom method present")
                .bind(py)
                .extract::<String>()
                .expect("custom method str");
            assert_eq!(custom_method, "MKCOL");

            let params_obj = param_scope
                .get_item_opt(py, "path_params")
                .expect("path_params lookup")
                .expect("path_params present when wire bytes are non-empty");
            let params_dict = params_obj
                .bind(py)
                .cast::<PyDict>()
                .expect("path_params dict");
            assert_eq!(
                params_dict
                    .get_item("tenant")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "acme"
            );
            assert_eq!(
                params_dict
                    .get_item("id")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "42"
            );

            params_dict.set_item("x", "1").unwrap();
            let cached_obj = param_scope
                .get_item_opt(py, "path_params")
                .expect("cached path_params lookup")
                .expect("cached path_params present");
            let cached_dict = cached_obj
                .bind(py)
                .cast::<PyDict>()
                .expect("cached path_params dict");
            assert_eq!(
                cached_dict
                    .get_item("x")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "1"
            );
        });
    }
}
