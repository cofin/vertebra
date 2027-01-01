//! Lazy WSGI environ backed by `BatchSnapshot`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use pyo3::exceptions::PyKeyError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyDict, PyList, PyString, PyTuple, PyType};
use smallvec::SmallVec;

use vertebra_core::transport::{BatchSnapshot, encode_headers_compact};

use super::input::{WsgiFileWrapper, WsgiInput};
use crate::headers::{
    build_pylist_exact, build_pytuple2, concrete_root_path, decode_latin1, format_ip_py,
    format_u64_py, is_parameterized_root, iter_raw_headers, percent_decode_bytes, strip_root_path,
    wire_latin1_str,
};
use crate::request::SyntheticRequest;

static DEFAULT_WSGI_CONFIG: OnceLock<Arc<WsgiServerConfig>> = OnceLock::new();
static WSGI_VERSION_TUPLE: pyo3::sync::PyOnceLock<Py<PyTuple>> = pyo3::sync::PyOnceLock::new();
static SYS_MODULE: pyo3::sync::PyOnceLock<Py<PyModule>> = pyo3::sync::PyOnceLock::new();
static WSGI_FILE_WRAPPER_TYPE: pyo3::sync::PyOnceLock<Py<PyType>> = pyo3::sync::PyOnceLock::new();
static STATIC_KEYS_PY: pyo3::sync::PyOnceLock<[Py<PyString>; 18]> = pyo3::sync::PyOnceLock::new();

#[inline]
pub(crate) fn default_wsgi_config() -> Arc<WsgiServerConfig> {
    Arc::clone(
        DEFAULT_WSGI_CONFIG
            .get_or_init(|| Arc::new(WsgiServerConfig::new("", "localhost", 8000, "http"))),
    )
}

#[inline]
fn static_keys_py(py: Python<'_>) -> &[Py<PyString>; 18] {
    STATIC_KEYS_PY.get_or_init(py, || {
        std::array::from_fn(|idx| intern_static_wsgi_key(py, STATIC_KEYS[idx]).unbind())
    })
}

type UniqueRawHeaders<'a> = SmallVec<[(&'a [u8], &'a [u8]); 16]>;

/// Collect raw ASCII non-underscore headers on the stack when there are at most 16 unique names.
///
/// Returns `None` when more than 16 headers exist, any header name contains non-ASCII bytes, or
/// any two names collide case-insensitively, signaling callers to fall back to `ensure_headers()`
/// for RFC comma/semicolon joining and Latin-1 name decoding parity.
#[inline]
fn scan_unique_raw_headers(raw: &[u8]) -> Option<UniqueRawHeaders<'_>> {
    let mut pairs: UniqueRawHeaders<'_> = SmallVec::new();
    for (name, value) in iter_raw_headers(raw) {
        if name.contains(&b'_') {
            continue;
        }
        if !name.is_ascii()
            || pairs.len() >= 16
            || pairs
                .iter()
                .any(|(existing, _)| existing.eq_ignore_ascii_case(name))
        {
            return None;
        }
        pairs.push((name, value));
    }
    Some(pairs)
}

/// Fixed-layout PEP 3333 WSGI keys exposed by every `WsgiEnviron`.
pub const STATIC_KEYS: &[&str] = &[
    "REQUEST_METHOD",
    "SCRIPT_NAME",
    "PATH_INFO",
    "QUERY_STRING",
    "SERVER_NAME",
    "SERVER_PORT",
    "SERVER_PROTOCOL",
    "REMOTE_ADDR",
    "REMOTE_PORT",
    "wsgi.version",
    "wsgi.url_scheme",
    "wsgi.input",
    "wsgi.input_terminated",
    "wsgi.errors",
    "wsgi.multithread",
    "wsgi.multiprocess",
    "wsgi.run_once",
    "wsgi.file_wrapper",
];

const STATIC_KEYS_MASK: u32 = (1u32 << 18) - 1;

/// Map the 18 `STATIC_KEYS` to their `0..18` index.
#[inline]
fn static_key_index(key: &str) -> Option<usize> {
    match key {
        "REQUEST_METHOD" => Some(0),
        "SCRIPT_NAME" => Some(1),
        "PATH_INFO" => Some(2),
        "QUERY_STRING" => Some(3),
        "SERVER_NAME" => Some(4),
        "SERVER_PORT" => Some(5),
        "SERVER_PROTOCOL" => Some(6),
        "REMOTE_ADDR" => Some(7),
        "REMOTE_PORT" => Some(8),
        "wsgi.version" => Some(9),
        "wsgi.url_scheme" => Some(10),
        "wsgi.input" => Some(11),
        "wsgi.input_terminated" => Some(12),
        "wsgi.errors" => Some(13),
        "wsgi.multithread" => Some(14),
        "wsgi.multiprocess" => Some(15),
        "wsgi.run_once" => Some(16),
        "wsgi.file_wrapper" => Some(17),
        _ => None,
    }
}

/// Map the 20 fixed WSGI keys (18 `STATIC_KEYS` + `CONTENT_TYPE` + `CONTENT_LENGTH`) to a `u32` bit.
#[inline]
fn fixed_key_bit(key: &str) -> Option<u32> {
    if let Some(idx) = static_key_index(key) {
        return Some(1u32 << idx);
    }
    match key {
        "CONTENT_TYPE" => Some(1u32 << 18),
        "CONTENT_LENGTH" => Some(1u32 << 19),
        _ => None,
    }
}

#[inline]
fn format_cgi_header_key_stack(name: &[u8], buf: &mut [u8; 64]) -> Option<usize> {
    let total = 5usize.checked_add(name.len())?;
    if total > buf.len() {
        return None;
    }
    buf[..5].copy_from_slice(b"HTTP_");
    for (dst, &src) in buf[5..total].iter_mut().zip(name.iter()) {
        *dst = if src == b'-' {
            b'_'
        } else {
            src.to_ascii_uppercase()
        };
    }
    Some(total)
}

#[inline]
fn format_header_from_cgi_stack(rest: &[u8], buf: &mut [u8; 64]) -> Option<usize> {
    if rest.len() > buf.len() {
        return None;
    }
    for (dst, &src) in buf[..rest.len()].iter_mut().zip(rest.iter()) {
        *dst = if src == b'_' {
            b'-'
        } else {
            src.to_ascii_lowercase()
        };
    }
    Some(rest.len())
}

#[inline]
pub fn intern_static_wsgi_key<'py>(py: Python<'py>, key: &str) -> Bound<'py, PyString> {
    match key {
        "REQUEST_METHOD" => pyo3::intern!(py, "REQUEST_METHOD").clone(),
        "SCRIPT_NAME" => pyo3::intern!(py, "SCRIPT_NAME").clone(),
        "PATH_INFO" => pyo3::intern!(py, "PATH_INFO").clone(),
        "QUERY_STRING" => pyo3::intern!(py, "QUERY_STRING").clone(),
        "SERVER_NAME" => pyo3::intern!(py, "SERVER_NAME").clone(),
        "SERVER_PORT" => pyo3::intern!(py, "SERVER_PORT").clone(),
        "SERVER_PROTOCOL" => pyo3::intern!(py, "SERVER_PROTOCOL").clone(),
        "REMOTE_ADDR" => pyo3::intern!(py, "REMOTE_ADDR").clone(),
        "REMOTE_PORT" => pyo3::intern!(py, "REMOTE_PORT").clone(),
        "wsgi.version" => pyo3::intern!(py, "wsgi.version").clone(),
        "wsgi.url_scheme" => pyo3::intern!(py, "wsgi.url_scheme").clone(),
        "wsgi.input" => pyo3::intern!(py, "wsgi.input").clone(),
        "wsgi.input_terminated" => pyo3::intern!(py, "wsgi.input_terminated").clone(),
        "wsgi.errors" => pyo3::intern!(py, "wsgi.errors").clone(),
        "wsgi.multithread" => pyo3::intern!(py, "wsgi.multithread").clone(),
        "wsgi.multiprocess" => pyo3::intern!(py, "wsgi.multiprocess").clone(),
        "wsgi.run_once" => pyo3::intern!(py, "wsgi.run_once").clone(),
        "wsgi.file_wrapper" => pyo3::intern!(py, "wsgi.file_wrapper").clone(),
        "CONTENT_TYPE" => pyo3::intern!(py, "CONTENT_TYPE").clone(),
        "CONTENT_LENGTH" => pyo3::intern!(py, "CONTENT_LENGTH").clone(),
        "HTTP_HOST" => pyo3::intern!(py, "HTTP_HOST").clone(),
        "HTTP_ACCEPT" => pyo3::intern!(py, "HTTP_ACCEPT").clone(),
        "HTTP_ACCEPT_ENCODING" => pyo3::intern!(py, "HTTP_ACCEPT_ENCODING").clone(),
        "HTTP_ACCEPT_LANGUAGE" => pyo3::intern!(py, "HTTP_ACCEPT_LANGUAGE").clone(),
        "HTTP_USER_AGENT" => pyo3::intern!(py, "HTTP_USER_AGENT").clone(),
        "HTTP_AUTHORIZATION" => pyo3::intern!(py, "HTTP_AUTHORIZATION").clone(),
        "HTTP_COOKIE" => pyo3::intern!(py, "HTTP_COOKIE").clone(),
        "HTTP_CONNECTION" => pyo3::intern!(py, "HTTP_CONNECTION").clone(),
        "HTTP_ORIGIN" => pyo3::intern!(py, "HTTP_ORIGIN").clone(),
        "HTTP_REFERER" => pyo3::intern!(py, "HTTP_REFERER").clone(),
        "HTTP_CACHE_CONTROL" => pyo3::intern!(py, "HTTP_CACHE_CONTROL").clone(),
        "HTTP_IF_NONE_MATCH" => pyo3::intern!(py, "HTTP_IF_NONE_MATCH").clone(),
        "HTTP_IF_MODIFIED_SINCE" => pyo3::intern!(py, "HTTP_IF_MODIFIED_SINCE").clone(),
        "HTTP_X_FORWARDED_FOR" => pyo3::intern!(py, "HTTP_X_FORWARDED_FOR").clone(),
        "HTTP_X_FORWARDED_PROTO" => pyo3::intern!(py, "HTTP_X_FORWARDED_PROTO").clone(),
        "HTTP_X_FORWARDED_HOST" => pyo3::intern!(py, "HTTP_X_FORWARDED_HOST").clone(),
        "HTTP_X_REQUEST_ID" => pyo3::intern!(py, "HTTP_X_REQUEST_ID").clone(),
        "HTTP_UPGRADE" => pyo3::intern!(py, "HTTP_UPGRADE").clone(),
        "HTTP_SEC_WEBSOCKET_KEY" => pyo3::intern!(py, "HTTP_SEC_WEBSOCKET_KEY").clone(),
        "HTTP_SEC_WEBSOCKET_VERSION" => pyo3::intern!(py, "HTTP_SEC_WEBSOCKET_VERSION").clone(),
        "HTTP_RANGE" => pyo3::intern!(py, "HTTP_RANGE").clone(),
        "HTTP_ETAG" => pyo3::intern!(py, "HTTP_ETAG").clone(),
        "HTTP_PRAGMA" => pyo3::intern!(py, "HTTP_PRAGMA").clone(),
        "HTTP_TE" => pyo3::intern!(py, "HTTP_TE").clone(),
        _ => PyString::new(py, key),
    }
}

/// Batch-shared PEP 3333 WSGI server metadata with lazily cached Python strings.
pub struct WsgiServerConfig {
    pub root_path: String,
    parameterized_root: bool,
    pub server_name: String,
    pub server_port: u16,
    pub server_port_str: String,
    pub url_scheme: String,
    server_name_py: pyo3::sync::PyOnceLock<Py<PyString>>,
    server_port_py: pyo3::sync::PyOnceLock<Py<PyString>>,
}

impl std::fmt::Debug for WsgiServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsgiServerConfig")
            .field("root_path", &self.root_path)
            .field("server_name", &self.server_name)
            .field("server_port", &self.server_port)
            .field("server_port_str", &self.server_port_str)
            .field("url_scheme", &self.url_scheme)
            .finish()
    }
}

impl Clone for WsgiServerConfig {
    fn clone(&self) -> Self {
        Self {
            root_path: self.root_path.clone(),
            parameterized_root: self.parameterized_root,
            server_name: self.server_name.clone(),
            server_port: self.server_port,
            server_port_str: self.server_port_str.clone(),
            url_scheme: self.url_scheme.clone(),
            server_name_py: pyo3::sync::PyOnceLock::new(),
            server_port_py: pyo3::sync::PyOnceLock::new(),
        }
    }
}

impl PartialEq for WsgiServerConfig {
    fn eq(&self, other: &Self) -> bool {
        self.root_path == other.root_path
            && self.server_name == other.server_name
            && self.server_port == other.server_port
            && self.server_port_str == other.server_port_str
            && self.url_scheme == other.url_scheme
    }
}

impl Eq for WsgiServerConfig {}

impl WsgiServerConfig {
    pub fn new(
        root_path: impl Into<String>,
        server_name: impl Into<String>,
        server_port: u16,
        url_scheme: impl Into<String>,
    ) -> Self {
        let mut normalized_root = root_path.into();
        while normalized_root.ends_with('/') {
            normalized_root.pop();
        }
        Self {
            parameterized_root: is_parameterized_root(&normalized_root),
            root_path: normalized_root,
            server_name: server_name.into(),
            server_port,
            server_port_str: server_port.to_string(),
            url_scheme: url_scheme.into(),
            server_name_py: pyo3::sync::PyOnceLock::new(),
            server_port_py: pyo3::sync::PyOnceLock::new(),
        }
    }

    #[inline]
    fn cached_server_name(&self, py: Python<'_>) -> Py<PyString> {
        self.server_name_py
            .get_or_init(py, || PyString::new(py, &self.server_name).unbind())
            .clone_ref(py)
    }

    #[inline]
    fn cached_server_port(&self, py: Python<'_>) -> Py<PyString> {
        self.server_port_py
            .get_or_init(py, || {
                format_u64_py(py, u64::from(self.server_port))
                    .unwrap_or_else(|_| PyString::new(py, &self.server_port_str))
                    .unbind()
            })
            .clone_ref(py)
    }
}

/// Lazy WSGI environ with interned PEP 3333 keys.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(mapping, name = "WsgiEnviron", freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(mapping, name = "WsgiEnviron", immutable_type)
)]
pub struct WsgiEnviron {
    batch: Arc<BatchSnapshot>,
    index: usize,
    config: Arc<WsgiServerConfig>,
    wsgi_input: Option<Py<PyAny>>,
    cached: Option<HashMap<String, Py<PyAny>>>,
    extras: Option<HashMap<String, Py<PyAny>>>,
    deleted_static: u32,
    deleted: Option<HashSet<String>>,
    header_cache: Option<HashMap<String, String>>,
}

impl WsgiEnviron {
    pub fn with_config(
        batch: Arc<BatchSnapshot>,
        index: usize,
        config: Arc<WsgiServerConfig>,
    ) -> Self {
        Self {
            batch,
            index,
            config,
            wsgi_input: None,
            cached: None,
            extras: None,
            deleted_static: 0,
            deleted: None,
            header_cache: None,
        }
    }

    pub fn new(
        batch: Arc<BatchSnapshot>,
        index: usize,
        server_name: String,
        server_port: u16,
        url_scheme: String,
    ) -> Self {
        Self::with_config(
            batch,
            index,
            Arc::new(WsgiServerConfig::new(
                String::new(),
                server_name,
                server_port,
                url_scheme,
            )),
        )
    }

    pub fn with_root_path(
        batch: Arc<BatchSnapshot>,
        index: usize,
        root_path: String,
        server_name: String,
        server_port: u16,
        url_scheme: String,
    ) -> Self {
        Self::with_config(
            batch,
            index,
            Arc::new(WsgiServerConfig::new(
                root_path,
                server_name,
                server_port,
                url_scheme,
            )),
        )
    }

    #[inline]
    fn is_deleted(&self, key: &str) -> bool {
        if let Some(bit) = fixed_key_bit(key) {
            return (self.deleted_static & bit) != 0;
        }
        self.deleted
            .as_ref()
            .is_some_and(|deleted| deleted.contains(key))
    }

    fn ensure_headers(&mut self) -> &HashMap<String, String> {
        if self.header_cache.is_none() {
            let raw = self.batch.headers_raw(self.index);
            let mut map = HashMap::new();
            for (name, value) in iter_raw_headers(raw) {
                if name.contains(&b'_') {
                    continue;
                }
                let name_lower = decode_latin1(name).to_ascii_lowercase();
                let sep = if name_lower == "cookie" { "; " } else { ", " };
                let val_str = decode_latin1(value).into_owned();
                map.entry(name_lower)
                    .and_modify(|existing: &mut String| {
                        existing.push_str(sep);
                        existing.push_str(&val_str);
                    })
                    .or_insert(val_str);
            }
            self.header_cache = Some(map);
        }
        self.header_cache.as_ref().unwrap()
    }

    #[inline]
    fn build_static_key_by_index(&mut self, py: Python<'_>, idx: usize) -> PyResult<Py<PyAny>> {
        let obj: Py<PyAny> = match idx {
            0 => crate::request::intern_http_method(py, self.batch.method(self.index))
                .into_any()
                .unbind(),
            1 => {
                if self.config.root_path.is_empty() {
                    pyo3::intern!(py, "").clone().into_any().unbind()
                } else if self.config.parameterized_root {
                    let root =
                        concrete_root_path(self.batch.path(self.index), &self.config.root_path);
                    wire_latin1_str(py, root.as_bytes())?.into_any().unbind()
                } else {
                    wire_latin1_str(py, self.config.root_path.as_bytes())?
                        .into_any()
                        .unbind()
                }
            }
            2 => {
                let raw_path = self.batch.path(self.index);
                let stripped = strip_root_path(raw_path, &self.config.root_path);
                let decoded = percent_decode_bytes(stripped.as_bytes());
                wire_latin1_str(py, &decoded)?.into_any().unbind()
            }
            3 => match self.batch.query(self.index) {
                Some(q) if !q.is_empty() => wire_latin1_str(py, q.as_bytes())?.into_any().unbind(),
                _ => pyo3::intern!(py, "").clone().into_any().unbind(),
            },
            4 => self.config.cached_server_name(py).into_any(),
            5 => self.config.cached_server_port(py).into_any(),
            6 => {
                let ver = self.batch.node(self.index).http_version();
                if ver.starts_with("HTTP/") {
                    crate::request::intern_http_version(py, ver)
                        .into_any()
                        .unbind()
                } else if ver == "1.1" {
                    pyo3::intern!(py, "HTTP/1.1").clone().into_any().unbind()
                } else if ver == "1.0" {
                    pyo3::intern!(py, "HTTP/1.0").clone().into_any().unbind()
                } else if ver == "2" || ver == "2.0" {
                    pyo3::intern!(py, "HTTP/2").clone().into_any().unbind()
                } else if ver == "3" || ver == "3.0" {
                    pyo3::intern!(py, "HTTP/3").clone().into_any().unbind()
                } else {
                    PyString::new(py, &format!("HTTP/{ver}"))
                        .into_any()
                        .unbind()
                }
            }
            7 => match self.batch.peer_addr(self.index) {
                Some(addr) => format_ip_py(py, addr.ip())?.into_any().unbind(),
                None => pyo3::intern!(py, "127.0.0.1").clone().into_any().unbind(),
            },
            8 => match self.batch.peer_addr(self.index) {
                Some(addr) if addr.port() != 0 => format_u64_py(py, u64::from(addr.port()))?
                    .into_any()
                    .unbind(),
                _ => pyo3::intern!(py, "0").clone().into_any().unbind(),
            },
            9 => {
                let tup = WSGI_VERSION_TUPLE.get_or_try_init(py, || {
                    let t = PyTuple::new(py, [1i32.into_pyobject(py)?, 0i32.into_pyobject(py)?])?;
                    crate::asgi::mark_immortal_if_supported(t.as_any());
                    Ok::<Py<PyTuple>, PyErr>(t.unbind())
                })?;
                tup.clone_ref(py).into_any()
            }
            10 => {
                if self.config.url_scheme == "http" && self.batch.node(self.index).is_tls() {
                    pyo3::intern!(py, "https").clone().into_any().unbind()
                } else if self.config.url_scheme == "http" {
                    pyo3::intern!(py, "http").clone().into_any().unbind()
                } else if self.config.url_scheme == "https" {
                    pyo3::intern!(py, "https").clone().into_any().unbind()
                } else {
                    PyString::new(py, &self.config.url_scheme)
                        .into_any()
                        .unbind()
                }
            }
            11 => {
                if let Some(ref inp) = self.wsgi_input {
                    return Ok(inp.clone_ref(py));
                }
                let inp = Py::new(
                    py,
                    WsgiInput::from_snapshot(Arc::clone(&self.batch), self.index),
                )?
                .into_any();
                let clone = inp.clone_ref(py);
                self.wsgi_input = Some(inp);
                clone
            }
            12 | 14 => true.into_pyobject(py)?.to_owned().into_any().unbind(),
            13 => {
                let sys_mod = SYS_MODULE.get_or_try_init(py, || {
                    Ok::<Py<PyModule>, PyErr>(py.import(pyo3::intern!(py, "sys"))?.unbind())
                })?;
                sys_mod
                    .bind(py)
                    .getattr(pyo3::intern!(py, "stderr"))?
                    .unbind()
            }
            15 | 16 => false.into_pyobject(py)?.to_owned().into_any().unbind(),
            17 => WSGI_FILE_WRAPPER_TYPE
                .get_or_init(py, || PyType::new::<WsgiFileWrapper>(py).unbind())
                .clone_ref(py)
                .into_any(),
            _ => unreachable!("static key index out of bounds"),
        };
        Ok(obj)
    }

    #[inline]
    fn build_static_key(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>> {
        let Some(idx) = static_key_index(key) else {
            return Ok(None);
        };
        self.build_static_key_by_index(py, idx).map(Some)
    }

    #[inline]
    fn matches_cgi_header(raw_name: &[u8], cgi_rest: &[u8]) -> bool {
        if raw_name.len() != cgi_rest.len() {
            return false;
        }
        raw_name.iter().zip(cgi_rest.iter()).all(|(&nb, &kb)| {
            (nb == b'-' && kb == b'_') || (nb != b'_' && nb.to_ascii_uppercase() == kb)
        })
    }

    fn scan_header_in_place(&self, cgi_key: &str) -> Option<String> {
        let raw = self.batch.headers_raw(self.index);
        let (sep, rest): (&str, Option<&[u8]>) = match cgi_key {
            "CONTENT_TYPE" | "CONTENT_LENGTH" => (", ", None),
            _ if cgi_key.starts_with("HTTP_") => {
                let rest = &cgi_key.as_bytes()[5..];
                (if rest == b"COOKIE" { "; " } else { ", " }, Some(rest))
            }
            _ => return None,
        };
        let mut combined: Option<String> = None;
        for (name, value) in iter_raw_headers(raw) {
            let matched = match rest {
                Some(r) => Self::matches_cgi_header(name, r),
                None if cgi_key == "CONTENT_TYPE" => name.eq_ignore_ascii_case(b"content-type"),
                None => name.eq_ignore_ascii_case(b"content-length"),
            };
            if matched {
                let val_str = decode_latin1(value);
                if let Some(ref mut existing) = combined {
                    existing.push_str(sep);
                    existing.push_str(&val_str);
                } else {
                    combined = Some(val_str.into_owned());
                }
            }
        }
        combined
    }

    #[inline]
    fn has_header_in_place(&self, cgi_key: &str) -> bool {
        let raw = self.batch.headers_raw(self.index);
        match cgi_key {
            "CONTENT_TYPE" => {
                iter_raw_headers(raw).any(|(n, _)| n.eq_ignore_ascii_case(b"content-type"))
            }
            "CONTENT_LENGTH" => {
                iter_raw_headers(raw).any(|(n, _)| n.eq_ignore_ascii_case(b"content-length"))
                    || !self.batch.body(self.index).is_empty()
            }
            _ if cgi_key.starts_with("HTTP_") => {
                let rest = &cgi_key.as_bytes()[5..];
                iter_raw_headers(raw).any(|(n, _)| Self::matches_cgi_header(n, rest))
            }
            _ => false,
        }
    }

    fn build_header_key(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>> {
        if let Some(ref cache) = self.header_cache {
            let obj: Py<PyAny> = match key {
                "CONTENT_TYPE" => match cache.get("content-type") {
                    Some(val) => PyString::new(py, val).into_any().unbind(),
                    None => return Ok(None),
                },
                "CONTENT_LENGTH" => match cache.get("content-length") {
                    Some(val) => PyString::new(py, val).into_any().unbind(),
                    None => {
                        let body_len = self.batch.body(self.index).len();
                        if body_len > 0 {
                            format_u64_py(py, body_len as u64)?.into_any().unbind()
                        } else {
                            return Ok(None);
                        }
                    }
                },
                _ if key.starts_with("HTTP_") => {
                    let mut stack = [0u8; 64];
                    let val_opt = if let Some(len) =
                        format_header_from_cgi_stack(&key.as_bytes()[5..], &mut stack)
                        && let Ok(name) = std::str::from_utf8(&stack[..len])
                    {
                        cache.get(name)
                    } else {
                        let header_name = key[5..].to_ascii_lowercase().replace('_', "-");
                        cache.get(&header_name)
                    };
                    match val_opt {
                        Some(val) => PyString::new(py, val).into_any().unbind(),
                        None => return Ok(None),
                    }
                }
                _ => return Ok(None),
            };
            return Ok(Some(obj));
        }
        match key {
            "CONTENT_TYPE" => match self.scan_header_in_place(key) {
                Some(val) => Ok(Some(PyString::new(py, &val).into_any().unbind())),
                None => Ok(None),
            },
            "CONTENT_LENGTH" => match self.scan_header_in_place(key) {
                Some(val) => Ok(Some(PyString::new(py, &val).into_any().unbind())),
                None => {
                    let body_len = self.batch.body(self.index).len();
                    if body_len > 0 {
                        Ok(Some(
                            format_u64_py(py, body_len as u64)?.into_any().unbind(),
                        ))
                    } else {
                        Ok(None)
                    }
                }
            },
            _ if key.starts_with("HTTP_") => match self.scan_header_in_place(key) {
                Some(val) => Ok(Some(PyString::new(py, &val).into_any().unbind())),
                None => Ok(None),
            },
            _ => Ok(None),
        }
    }

    fn collect_keys(&mut self) -> Vec<String> {
        let _ = self.ensure_headers();
        let headers = self.header_cache.as_ref().unwrap();
        let has_body = !self.batch.body(self.index).is_empty();
        let extras_len = self.extras.as_ref().map_or(0, HashMap::len);
        let mut keys: Vec<String> =
            Vec::with_capacity(STATIC_KEYS.len() + extras_len + headers.len() + 1);
        for k in STATIC_KEYS {
            if !self.is_deleted(k) {
                keys.push((*k).to_string());
            }
        }
        if headers.contains_key("content-type") && !self.is_deleted("CONTENT_TYPE") {
            keys.push("CONTENT_TYPE".to_string());
        }
        if (headers.contains_key("content-length") || has_body)
            && !self.is_deleted("CONTENT_LENGTH")
        {
            keys.push("CONTENT_LENGTH".to_string());
        }
        for name in headers.keys() {
            if name == "content-type" || name == "content-length" {
                continue;
            }
            let cgi = format!("HTTP_{}", name.to_ascii_uppercase().replace('-', "_"));
            if !self.is_deleted(&cgi) {
                keys.push(cgi);
            }
        }
        if let Some(ref extras) = self.extras {
            let base_len = keys.len();
            if extras.len() <= 8 {
                for k in extras.keys() {
                    if !self.is_deleted(k) && !keys[..base_len].iter().any(|existing| existing == k)
                    {
                        keys.push(k.clone());
                    }
                }
            } else {
                let mut seen: HashSet<String> = HashSet::with_capacity(base_len);
                for existing in &keys[..base_len] {
                    seen.insert(existing.clone());
                }
                for k in extras.keys() {
                    if !self.is_deleted(k) && !seen.contains(k) {
                        keys.push(k.clone());
                    }
                }
            }
        }
        keys
    }

    fn get_item_opt(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>> {
        if self.is_deleted(key) {
            return Ok(None);
        }
        if let Some(ref extras) = self.extras
            && let Some(v) = extras.get(key)
        {
            return Ok(Some(v.clone_ref(py)));
        }
        if let Some(v) = self.build_static_key(py, key)? {
            return Ok(Some(v));
        }
        if let Some(ref cached) = self.cached
            && let Some(v) = cached.get(key)
        {
            return Ok(Some(v.clone_ref(py)));
        }
        if let Some(v) = self.build_header_key(py, key)? {
            let clone = v.clone_ref(py);
            self.cached
                .get_or_insert_with(HashMap::new)
                .insert(key.to_string(), v);
            return Ok(Some(clone));
        }
        Ok(None)
    }

    fn for_each_live_entry<'py, F>(&mut self, py: Python<'py>, mut emit: F) -> PyResult<()>
    where
        F: FnMut(Bound<'py, PyString>, Py<PyAny>) -> PyResult<()>,
    {
        let static_keys = static_keys_py(py);
        for (idx, &k) in STATIC_KEYS.iter().enumerate() {
            if (self.deleted_static & (1u32 << idx)) != 0 {
                continue;
            }
            let val = if let Some(v) = self.extras.as_ref().and_then(|e| e.get(k)) {
                v.clone_ref(py)
            } else {
                self.build_static_key_by_index(py, idx)?
            };
            emit(static_keys[idx].bind(py).clone(), val)?;
        }

        if self.header_cache.is_none()
            && let Some(raw_pairs) = scan_unique_raw_headers(self.batch.headers_raw(self.index))
        {
            let has_body = !self.batch.body(self.index).is_empty();
            let mut content_type_val: Option<&[u8]> = None;
            let mut content_length_val: Option<&[u8]> = None;
            for &(name, val) in &raw_pairs {
                if name.eq_ignore_ascii_case(b"content-type") {
                    content_type_val = Some(val);
                } else if name.eq_ignore_ascii_case(b"content-length") {
                    content_length_val = Some(val);
                }
            }

            let has_content_type = content_type_val.is_some();
            if let Some(raw_val) = content_type_val
                && (self.deleted_static & (1u32 << 18)) == 0
            {
                let val = if let Some(v) = self.extras.as_ref().and_then(|e| e.get("CONTENT_TYPE"))
                {
                    v.clone_ref(py)
                } else if let Some(v) = self.cached.as_ref().and_then(|c| c.get("CONTENT_TYPE")) {
                    v.clone_ref(py)
                } else {
                    wire_latin1_str(py, raw_val)?.into_any().unbind()
                };
                emit(pyo3::intern!(py, "CONTENT_TYPE").clone(), val)?;
            }

            let has_content_length = content_length_val.is_some() || has_body;
            if has_content_length && (self.deleted_static & (1u32 << 19)) == 0 {
                let val = if let Some(v) =
                    self.extras.as_ref().and_then(|e| e.get("CONTENT_LENGTH"))
                {
                    v.clone_ref(py)
                } else if let Some(v) = self.cached.as_ref().and_then(|c| c.get("CONTENT_LENGTH")) {
                    v.clone_ref(py)
                } else if let Some(raw_val) = content_length_val {
                    wire_latin1_str(py, raw_val)?.into_any().unbind()
                } else {
                    format_u64_py(py, self.batch.body(self.index).len() as u64)?
                        .into_any()
                        .unbind()
                };
                emit(pyo3::intern!(py, "CONTENT_LENGTH").clone(), val)?;
            }

            let mut cgi_stack = [0u8; 64];
            let mut cgi_heap = String::new();
            for &(name, raw_val) in &raw_pairs {
                if name.eq_ignore_ascii_case(b"content-type")
                    || name.eq_ignore_ascii_case(b"content-length")
                {
                    continue;
                }
                let cgi_key: &str = if let Some(len) =
                    format_cgi_header_key_stack(name, &mut cgi_stack)
                    && let Ok(s) = std::str::from_utf8(&cgi_stack[..len])
                {
                    s
                } else {
                    cgi_heap.clear();
                    cgi_heap.push_str("HTTP_");
                    for ch in decode_latin1(name).chars() {
                        if ch == '-' {
                            cgi_heap.push('_');
                        } else {
                            cgi_heap.push(ch.to_ascii_uppercase());
                        }
                    }
                    cgi_heap.as_str()
                };
                if self
                    .deleted
                    .as_ref()
                    .is_some_and(|deleted| deleted.contains(cgi_key))
                {
                    continue;
                }
                let val = if let Some(v) = self.extras.as_ref().and_then(|e| e.get(cgi_key)) {
                    v.clone_ref(py)
                } else if let Some(v) = self.cached.as_ref().and_then(|c| c.get(cgi_key)) {
                    v.clone_ref(py)
                } else {
                    wire_latin1_str(py, raw_val)?.into_any().unbind()
                };
                emit(intern_static_wsgi_key(py, cgi_key), val)?;
            }

            if let Some(ref extras) = self.extras {
                for (k, v) in extras {
                    if self.is_deleted(k)
                        || static_key_index(k).is_some()
                        || (k == "CONTENT_TYPE" && has_content_type)
                        || (k == "CONTENT_LENGTH" && has_content_length)
                    {
                        continue;
                    }
                    if let Some(rest) = k.strip_prefix("HTTP_")
                        && rest.bytes().all(|b| !b.is_ascii_lowercase() && b != b'-')
                    {
                        let rest_bytes = rest.as_bytes();
                        if !rest_bytes.eq_ignore_ascii_case(b"CONTENT_TYPE")
                            && !rest_bytes.eq_ignore_ascii_case(b"CONTENT_LENGTH")
                            && raw_pairs
                                .iter()
                                .any(|(name, _)| Self::matches_cgi_header(name, rest_bytes))
                        {
                            continue;
                        }
                    }
                    emit(intern_static_wsgi_key(py, k), v.clone_ref(py))?;
                }
            }
            return Ok(());
        }

        let _ = self.ensure_headers();
        let Some(ref headers) = self.header_cache else {
            return Ok(());
        };
        let has_body = !self.batch.body(self.index).is_empty();
        let has_content_type = if let Some(raw_val) = headers.get("content-type") {
            if !self.is_deleted("CONTENT_TYPE") {
                let val = if let Some(v) = self.extras.as_ref().and_then(|e| e.get("CONTENT_TYPE"))
                {
                    v.clone_ref(py)
                } else if let Some(v) = self.cached.as_ref().and_then(|c| c.get("CONTENT_TYPE")) {
                    v.clone_ref(py)
                } else {
                    PyString::new(py, raw_val).into_any().unbind()
                };
                emit(intern_static_wsgi_key(py, "CONTENT_TYPE"), val)?;
            }
            true
        } else {
            false
        };

        let cl_header = headers.get("content-length");
        let has_content_length = cl_header.is_some() || has_body;
        if has_content_length && !self.is_deleted("CONTENT_LENGTH") {
            let val = if let Some(v) = self.extras.as_ref().and_then(|e| e.get("CONTENT_LENGTH")) {
                v.clone_ref(py)
            } else if let Some(v) = self.cached.as_ref().and_then(|c| c.get("CONTENT_LENGTH")) {
                v.clone_ref(py)
            } else if let Some(raw_val) = cl_header {
                PyString::new(py, raw_val).into_any().unbind()
            } else {
                format_u64_py(py, self.batch.body(self.index).len() as u64)?
                    .into_any()
                    .unbind()
            };
            emit(intern_static_wsgi_key(py, "CONTENT_LENGTH"), val)?;
        }

        let mut cgi_stack = [0u8; 64];
        let mut cgi_heap = String::new();
        for (name, raw_val) in headers {
            if name == "content-type" || name == "content-length" {
                continue;
            }
            let cgi_key: &str = if let Some(len) =
                format_cgi_header_key_stack(name.as_bytes(), &mut cgi_stack)
                && let Ok(s) = std::str::from_utf8(&cgi_stack[..len])
            {
                s
            } else {
                cgi_heap.clear();
                cgi_heap.push_str("HTTP_");
                for ch in name.chars() {
                    if ch == '-' {
                        cgi_heap.push('_');
                    } else {
                        cgi_heap.push(ch.to_ascii_uppercase());
                    }
                }
                cgi_heap.as_str()
            };
            if self.is_deleted(cgi_key) {
                continue;
            }
            let val = if let Some(v) = self.extras.as_ref().and_then(|e| e.get(cgi_key)) {
                v.clone_ref(py)
            } else if let Some(v) = self.cached.as_ref().and_then(|c| c.get(cgi_key)) {
                v.clone_ref(py)
            } else {
                PyString::new(py, raw_val).into_any().unbind()
            };
            emit(intern_static_wsgi_key(py, cgi_key), val)?;
        }

        if let Some(ref extras) = self.extras {
            for (k, v) in extras {
                if self.is_deleted(k)
                    || STATIC_KEYS.contains(&k.as_str())
                    || (k == "CONTENT_TYPE" && has_content_type)
                    || (k == "CONTENT_LENGTH" && has_content_length)
                {
                    continue;
                }
                if let Some(rest) = k.strip_prefix("HTTP_")
                    && rest.bytes().all(|b| !b.is_ascii_lowercase() && b != b'-')
                {
                    let lower_name: &str = if let Some(len) =
                        format_header_from_cgi_stack(rest.as_bytes(), &mut cgi_stack)
                        && let Ok(s) = std::str::from_utf8(&cgi_stack[..len])
                    {
                        s
                    } else {
                        cgi_heap.clear();
                        for ch in rest.chars() {
                            if ch == '_' {
                                cgi_heap.push('-');
                            } else {
                                cgi_heap.push(ch.to_ascii_lowercase());
                            }
                        }
                        cgi_heap.as_str()
                    };
                    if lower_name != "content-type"
                        && lower_name != "content-length"
                        && headers.contains_key(lower_name)
                    {
                        continue;
                    }
                }
                emit(intern_static_wsgi_key(py, k), v.clone_ref(py))?;
            }
        }
        Ok(())
    }
}

#[pymethods]
impl WsgiEnviron {
    #[staticmethod]
    #[pyo3(signature = (*, method="GET", path="/", query_string="", headers=None, body=None, server_name="localhost", server_port=8000, url_scheme="http"))]
    pub fn from_parts<'py>(
        py: Python<'py>,
        method: &str,
        path: &str,
        query_string: &str,
        headers: Option<Vec<(Vec<u8>, Vec<u8>)>>,
        body: Option<&[u8]>,
        server_name: &str,
        server_port: u16,
        url_scheme: &str,
    ) -> PyResult<Bound<'py, Self>> {
        let headers_vec = headers.unwrap_or_default();
        let raw_headers = encode_headers_compact(&headers_vec);
        let snapshot = SyntheticRequest::build(
            method,
            path,
            if query_string.is_empty() {
                None
            } else {
                Some(query_string)
            },
            &raw_headers,
            body.unwrap_or(b""),
            0,
            0,
            "1.1",
        );
        crate::request::new_gc_tracked(
            py,
            Self::new(
                snapshot,
                0,
                server_name.to_string(),
                server_port,
                url_scheme.to_string(),
            ),
        )
    }

    pub fn __getitem__(&mut self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        match self.get_item_opt(py, key)? {
            Some(v) => Ok(v),
            None => Err(PyKeyError::new_err(key.to_string())),
        }
    }

    pub fn __setitem__(&mut self, key: &str, value: Py<PyAny>) {
        if let Some(bit) = fixed_key_bit(key) {
            self.deleted_static &= !bit;
        } else if let Some(ref mut deleted) = self.deleted {
            deleted.remove(key);
        }
        let extras = self.extras.get_or_insert_with(HashMap::new);
        if let Some(slot) = extras.get_mut(key) {
            *slot = value;
        } else {
            extras.insert(key.to_owned(), value);
        }
    }

    pub fn __delitem__(&mut self, key: &str) -> PyResult<()> {
        let in_extras = self
            .extras
            .as_mut()
            .is_some_and(|extras| extras.remove(key).is_some());
        if key == "wsgi.input" {
            self.wsgi_input = None;
        }
        if let Some(ref mut cached) = self.cached {
            cached.remove(key);
        }
        if let Some(bit) = fixed_key_bit(key) {
            self.deleted_static |= bit;
            return Ok(());
        }
        if in_extras || key.starts_with("HTTP_") {
            self.deleted
                .get_or_insert_with(HashSet::new)
                .insert(key.to_string());
            return Ok(());
        }
        Err(PyKeyError::new_err(key.to_string()))
    }

    pub fn __contains__(&mut self, key: &str) -> bool {
        if self.is_deleted(key) {
            return false;
        }
        if self
            .extras
            .as_ref()
            .is_some_and(|extras| extras.contains_key(key))
            || STATIC_KEYS.contains(&key)
        {
            return true;
        }
        if key == "CONTENT_TYPE" || key == "CONTENT_LENGTH" || key.starts_with("HTTP_") {
            if let Some(ref cache) = self.header_cache {
                if key == "CONTENT_TYPE" {
                    return cache.contains_key("content-type");
                }
                if key == "CONTENT_LENGTH" {
                    return cache.contains_key("content-length")
                        || !self.batch.body(self.index).is_empty();
                }
                let mut stack = [0u8; 64];
                if let Some(len) = format_header_from_cgi_stack(&key.as_bytes()[5..], &mut stack)
                    && let Ok(name) = std::str::from_utf8(&stack[..len])
                {
                    return cache.contains_key(name);
                }
                let header_name = key[5..].to_ascii_lowercase().replace('_', "-");
                return cache.contains_key(&header_name);
            }
            return self.has_header_in_place(key);
        }
        false
    }

    /// Return the underlying zero-copy `Request` backing this `WsgiEnviron`.
    pub fn request(&self) -> crate::request::Request {
        crate::request::Request::new(Arc::clone(&self.batch), self.index)
    }

    pub fn __len__(&mut self) -> usize {
        let mut count = ((!self.deleted_static) & STATIC_KEYS_MASK).count_ones() as usize;
        let _ = self.ensure_headers();
        let headers = self.header_cache.as_ref().unwrap();
        let has_body = !self.batch.body(self.index).is_empty();
        let has_content_type = headers.contains_key("content-type");
        if has_content_type && !self.is_deleted("CONTENT_TYPE") {
            count += 1;
        }
        let has_content_length = headers.contains_key("content-length") || has_body;
        if has_content_length && !self.is_deleted("CONTENT_LENGTH") {
            count += 1;
        }
        let mut cgi_stack = [0u8; 64];
        let mut cgi_heap = String::new();
        for name in headers.keys() {
            if name == "content-type" || name == "content-length" {
                continue;
            }
            let cgi_key: &str = if let Some(len) =
                format_cgi_header_key_stack(name.as_bytes(), &mut cgi_stack)
                && let Ok(s) = std::str::from_utf8(&cgi_stack[..len])
            {
                s
            } else {
                cgi_heap.clear();
                cgi_heap.push_str("HTTP_");
                for ch in name.chars() {
                    if ch == '-' {
                        cgi_heap.push('_');
                    } else {
                        cgi_heap.push(ch.to_ascii_uppercase());
                    }
                }
                cgi_heap.as_str()
            };
            if !self.is_deleted(cgi_key) {
                count += 1;
            }
        }
        if let Some(ref extras) = self.extras {
            for k in extras.keys() {
                if self.is_deleted(k)
                    || STATIC_KEYS.contains(&k.as_str())
                    || (k == "CONTENT_TYPE" && has_content_type)
                    || (k == "CONTENT_LENGTH" && has_content_length)
                {
                    continue;
                }
                if let Some(rest) = k.strip_prefix("HTTP_")
                    && rest.bytes().all(|b| !b.is_ascii_lowercase() && b != b'-')
                {
                    let lower_name: &str = if let Some(len) =
                        format_header_from_cgi_stack(rest.as_bytes(), &mut cgi_stack)
                        && let Ok(s) = std::str::from_utf8(&cgi_stack[..len])
                    {
                        s
                    } else {
                        cgi_heap.clear();
                        for ch in rest.chars() {
                            if ch == '_' {
                                cgi_heap.push('-');
                            } else {
                                cgi_heap.push(ch.to_ascii_lowercase());
                            }
                        }
                        cgi_heap.as_str()
                    };
                    if lower_name != "content-type"
                        && lower_name != "content-length"
                        && headers.contains_key(lower_name)
                    {
                        continue;
                    }
                }
                count += 1;
            }
        }
        count
    }

    pub fn __iter__(
        mut slf: PyRefMut<'_, Self>,
        py: Python<'_>,
    ) -> PyResult<Py<WsgiEnvironIterator>> {
        let keys = slf.collect_keys();
        Py::new(py, WsgiEnvironIterator { keys, pos: 0 })
    }

    #[pyo3(signature = (key, default=None))]
    pub fn get(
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

    #[pyo3(signature = (key, default=None))]
    pub fn pop(
        &mut self,
        py: Python<'_>,
        key: &str,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match self.get_item_opt(py, key)? {
            Some(v) => {
                self.__delitem__(key)?;
                Ok(v)
            }
            None => match default {
                Some(def) => Ok(def),
                None => Err(PyKeyError::new_err(key.to_string())),
            },
        }
    }

    #[pyo3(signature = (key, default=None))]
    pub fn setdefault(
        &mut self,
        py: Python<'_>,
        key: &str,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        match self.get_item_opt(py, key)? {
            Some(v) => Ok(v),
            None => {
                let val = default.unwrap_or_else(|| py.None());
                let clone = val.clone_ref(py);
                self.__setitem__(key, val);
                Ok(clone)
            }
        }
    }

    pub fn keys<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let keys = self.collect_keys();
        let len = keys.len();
        let mut iter = keys.into_iter();
        build_pylist_exact(py, len, |_| {
            let k = iter.next().expect("key count matches len");
            Ok(intern_static_wsgi_key(py, &k).into_any())
        })
    }

    pub fn values<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut items: SmallVec<[Bound<'py, PyAny>; 32]> = SmallVec::new();
        self.for_each_live_entry(py, |_k, v| {
            items.push(v.into_bound(py));
            Ok(())
        })?;
        let len = items.len();
        let mut iter = items.into_iter();
        build_pylist_exact(py, len, |_| {
            Ok(iter.next().expect("value count matches len"))
        })
    }

    pub fn items<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut tuples: SmallVec<[Bound<'py, PyAny>; 32]> = SmallVec::new();
        self.for_each_live_entry(py, |k, v| {
            tuples.push(build_pytuple2(py, k.into_any(), v.into_bound(py))?);
            Ok(())
        })?;
        let len = tuples.len();
        let mut iter = tuples.into_iter();
        build_pylist_exact(py, len, |_| {
            Ok(iter.next().expect("tuple count matches len"))
        })
    }

    pub fn update(&mut self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<()> {
        if let Ok(dict) = other.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                let key: String = k.extract()?;
                self.__setitem__(&key, v.unbind());
            }
        } else if other.hasattr(pyo3::intern!(py, "keys"))? {
            let keys = other.call_method0(pyo3::intern!(py, "keys"))?;
            for k in keys.try_iter()? {
                let k = k?;
                let v = other.get_item(&k)?;
                let key: String = k.extract()?;
                self.__setitem__(&key, v.unbind());
            }
        } else if other.hasattr(pyo3::intern!(py, "items"))? {
            let items = other.call_method0(pyo3::intern!(py, "items"))?;
            for item in items.try_iter()? {
                let (key, val) = crate::asgi::scope::unpack_update_pair(&item?)?;
                self.__setitem__(&key, val);
            }
        } else {
            for item in other.try_iter()? {
                let (key, val) = crate::asgi::scope::unpack_update_pair(&item?)?;
                self.__setitem__(&key, val);
            }
        }
        Ok(())
    }

    pub fn copy<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        self.for_each_live_entry(py, |k, v| {
            // SAFETY: `py` witnesses the attached GIL; `d`, `k`, and `v` are valid non-null
            // `PyObject*` pointers kept alive across `PyDict_SetItem`.
            let rc = unsafe { ffi::PyDict_SetItem(d.as_ptr(), k.as_ptr(), v.as_ptr()) };
            if rc < 0 {
                return Err(PyErr::fetch(py));
            }
            Ok(())
        })?;
        Ok(d)
    }

    pub fn clear(&mut self) {
        let keys = self.collect_keys();
        for k in keys {
            let _ = self.__delitem__(&k);
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "WsgiEnviron(method={:?}, path={:?})",
            self.batch.method(self.index),
            self.batch.path(self.index)
        )
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.wsgi_input)?;
        if let Some(ref cached) = self.cached {
            for val in cached.values() {
                visit.call(val)?;
            }
        }
        if let Some(ref extras) = self.extras {
            for val in extras.values() {
                visit.call(val)?;
            }
        }
        Ok(())
    }

    fn __clear__(&mut self) {
        let wsgi_input = self.wsgi_input.take();
        let cached = self.cached.take();
        let extras = self.extras.take();
        drop((wsgi_input, cached, extras));
    }
}

/// Iterator over the environ's live keys.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "WsgiEnvironIterator", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "WsgiEnvironIterator", immutable_type))]
pub struct WsgiEnvironIterator {
    keys: Vec<String>,
    pos: usize,
}

#[pymethods]
impl WsgiEnvironIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> Option<Bound<'py, PyString>> {
        if self.pos < self.keys.len() {
            let k = &self.keys[self.pos];
            self.pos += 1;
            Some(intern_static_wsgi_key(py, k))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wsgi_server_config_normalizes_root_path() {
        assert_eq!(
            WsgiServerConfig::new("/", "localhost", 8000, "http").root_path,
            ""
        );
        assert_eq!(
            WsgiServerConfig::new("/v1/", "localhost", 8000, "http").root_path,
            "/v1"
        );
        assert_eq!(
            WsgiServerConfig::new("/v1///", "localhost", 8000, "http").root_path,
            "/v1"
        );
        assert_eq!(
            WsgiServerConfig::new("", "localhost", 8000, "http").root_path,
            ""
        );
    }

    #[test]
    fn wsgi_environ_with_config_shares_arc_without_cloning_strings() {
        let snap = SyntheticRequest::build("GET", "/v1/items", None, b"", b"", 0, 1, "1.1");
        let cfg = Arc::new(WsgiServerConfig::new("/v1/", "api.local", 8443, "https"));
        let env1 = WsgiEnviron::with_config(Arc::clone(&snap), 0, Arc::clone(&cfg));
        let env2 = WsgiEnviron::with_config(Arc::clone(&snap), 0, Arc::clone(&cfg));
        assert_eq!(Arc::strong_count(&cfg), 3);
        assert!(Arc::ptr_eq(&env1.config, &env2.config));
        assert_eq!(env1.config.root_path, "/v1");
        assert_eq!(env1.config.server_name, "api.local");
        assert_eq!(env1.config.server_port, 8443);
        assert_eq!(env1.config.url_scheme, "https");
    }

    #[test]
    fn wsgi_environ_compat_constructors_preserve_metadata() {
        let snap = SyntheticRequest::build("GET", "/legacy/orders", None, b"", b"", 0, 2, "1.1");
        let env_new = WsgiEnviron::new(
            Arc::clone(&snap),
            0,
            "example.com".to_string(),
            8080,
            "https".to_string(),
        );
        assert_eq!(env_new.config.root_path, "");
        assert_eq!(env_new.config.server_name, "example.com");
        assert_eq!(env_new.config.server_port, 8080);
        assert_eq!(env_new.config.url_scheme, "https");

        let env_root = WsgiEnviron::with_root_path(
            snap,
            0,
            "/legacy/".to_string(),
            "internal".to_string(),
            9000,
            "http".to_string(),
        );
        assert_eq!(env_root.config.root_path, "/legacy");
        assert_eq!(env_root.config.server_name, "internal");
        assert_eq!(env_root.config.server_port, 9000);
        assert_eq!(env_root.config.url_scheme, "http");
    }

    #[test]
    fn wsgi_environ_preserves_custom_method() {
        Python::attach(|py| {
            let snap = SyntheticRequest::build("PROPFIND", "/dav/doc", None, b"", b"", 1, 1, "1.1");
            let mut env =
                WsgiEnviron::new(snap, 0, "localhost".to_string(), 8000, "http".to_string());
            let method = env
                .__getitem__(py, "REQUEST_METHOD")
                .expect("REQUEST_METHOD")
                .extract::<String>(py)
                .expect("string");
            assert_eq!(method, "PROPFIND");
            assert!(env.__repr__().contains("PROPFIND"));
        });
    }

    #[test]
    fn wsgi_environ_bitmask_deletions_len_parity_and_update_pairs() {
        Python::attach(|py| {
            let headers = encode_headers_compact(&[
                (b"Host".to_vec(), b"example.com".to_vec()),
                (b"Content-Type".to_vec(), b"application/json".to_vec()),
                (b"X-Trace-Id".to_vec(), b"abc".to_vec()),
            ]);
            let snap = SyntheticRequest::build(
                "POST",
                "/items",
                Some("a=1"),
                &headers,
                b"hi",
                1,
                1,
                "1.1",
            );
            let mut env =
                WsgiEnviron::new(snap, 0, "localhost".to_string(), 8000, "http".to_string());
            let initial_len = env.__len__();
            assert_eq!(initial_len, env.collect_keys().len());
            assert_eq!(
                env.__getitem__(py, "CONTENT_LENGTH")
                    .unwrap()
                    .extract::<String>(py)
                    .unwrap(),
                "2"
            );

            env.__delitem__("REQUEST_METHOD").unwrap();
            env.__delitem__("CONTENT_TYPE").unwrap();
            env.__delitem__("CONTENT_LENGTH").unwrap();
            assert!(env.deleted.is_none());
            assert_ne!(env.deleted_static, 0);
            assert!(!env.__contains__("REQUEST_METHOD"));
            assert!(!env.__contains__("CONTENT_TYPE"));
            assert!(!env.__contains__("CONTENT_LENGTH"));
            assert_eq!(env.__len__(), initial_len - 3);
            assert_eq!(env.__len__(), env.collect_keys().len());

            env.__setitem__(
                "REQUEST_METHOD",
                PyString::new(py, "PUT").into_any().unbind(),
            );
            assert!(env.__contains__("REQUEST_METHOD"));
            assert_eq!(env.__len__(), initial_len - 2);

            let pairs = PyList::new(
                py,
                [
                    PyList::new(py, ["CUSTOM_A", "1"]).unwrap().into_any(),
                    PyTuple::new(py, ["HTTP_X_TRACE_ID", "override"])
                        .unwrap()
                        .into_any(),
                ],
            )
            .unwrap();
            env.update(py, pairs.as_any()).unwrap();
            let extra = PyDict::new(py);
            extra.set_item("CUSTOM_B", "2").unwrap();
            env.update(py, extra.as_any()).unwrap();
            assert_eq!(
                env.__getitem__(py, "CUSTOM_A")
                    .unwrap()
                    .extract::<String>(py)
                    .unwrap(),
                "1"
            );
            assert_eq!(
                env.__getitem__(py, "CUSTOM_B")
                    .unwrap()
                    .extract::<String>(py)
                    .unwrap(),
                "2"
            );
            assert_eq!(
                env.__getitem__(py, "HTTP_X_TRACE_ID")
                    .unwrap()
                    .extract::<String>(py)
                    .unwrap(),
                "override"
            );
            assert_eq!(env.__len__(), env.collect_keys().len());
        });
    }
}
