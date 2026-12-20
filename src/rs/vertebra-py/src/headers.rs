//! Lazy headers proxy for `Request`.

use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::Arc;

use bytes::Bytes;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

use vertebra_core::transport::BatchSnapshot;
pub(crate) use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};

/// Return the lowercase `str` for a header name, interned when it is a common header.
#[inline]
fn intern_or_alloc_header_key<'py>(py: Python<'py>, name: &[u8]) -> PyResult<Bound<'py, PyString>> {
    if let Some(interned) = interned_header_name(py, name) {
        return Ok(interned);
    }
    if !name.iter().any(u8::is_ascii_uppercase) {
        return wire_str(py, name);
    }
    if name.len() <= 32 {
        let mut stack = [0u8; 32];
        for (dst, &src) in stack[..name.len()].iter_mut().zip(name.iter()) {
            *dst = src.to_ascii_lowercase();
        }
        let lower = &stack[..name.len()];
        if let Some(interned) = interned_header_name(py, lower) {
            return Ok(interned);
        }
        return wire_str(py, lower);
    }
    let lower = name.to_ascii_lowercase();
    if let Some(interned) = interned_header_name(py, &lower) {
        return Ok(interned);
    }
    wire_str(py, &lower)
}

/// Return the interned Python string for a common lowercase header name, matched exactly.
#[inline]
fn interned_header_name<'py>(py: Python<'py>, name: &[u8]) -> Option<Bound<'py, PyString>> {
    let interned = match name {
        b"host" => pyo3::intern!(py, "host"),
        b"accept" => pyo3::intern!(py, "accept"),
        b"user-agent" => pyo3::intern!(py, "user-agent"),
        b"content-type" => pyo3::intern!(py, "content-type"),
        b"content-length" => pyo3::intern!(py, "content-length"),
        b"authorization" => pyo3::intern!(py, "authorization"),
        b"accept-encoding" => pyo3::intern!(py, "accept-encoding"),
        b"connection" => pyo3::intern!(py, "connection"),
        b"upgrade" => pyo3::intern!(py, "upgrade"),
        b"cookie" => pyo3::intern!(py, "cookie"),
        b"origin" => pyo3::intern!(py, "origin"),
        b"traceparent" => pyo3::intern!(py, "traceparent"),
        b"x-forwarded-for" => pyo3::intern!(py, "x-forwarded-for"),
        b"x-forwarded-proto" => pyo3::intern!(py, "x-forwarded-proto"),
        b"a2a-version" => pyo3::intern!(py, "a2a-version"),
        b"a2a-extensions" => pyo3::intern!(py, "a2a-extensions"),
        b"mcp-session-id" => pyo3::intern!(py, "mcp-session-id"),
        b"mcp-protocol-version" => pyo3::intern!(py, "mcp-protocol-version"),
        _ => return None,
    };
    Some(interned.clone())
}

/// Create a `str` from header or path bytes, copying ASCII directly into a compact string.
///
/// Non-ASCII bytes go through UTF-8 decoding with replacement characters.
#[inline]
pub(crate) fn wire_str<'py>(py: Python<'py>, bytes: &[u8]) -> PyResult<Bound<'py, PyString>> {
    if !bytes.is_ascii() {
        return Ok(PyString::new(py, &String::from_utf8_lossy(bytes)));
    }
    // SAFETY: `py` proves this thread is attached. `PyUnicode_New(len, 127)` returns a new, uninitialized
    // compact ASCII string of exactly `len` one-byte code units, or NULL with an exception set.
    // Every byte copied in is ASCII, so the string satisfies its declared maximum character.
    unsafe {
        let ptr = ffi::PyUnicode_New(bytes.len() as ffi::Py_ssize_t, 127);
        let string = Bound::from_owned_ptr_or_err(py, ptr)?;
        if !bytes.is_empty() {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                ffi::PyUnicode_1BYTE_DATA(ptr),
                bytes.len(),
            );
        }
        Ok(string.cast_into_unchecked::<PyString>())
    }
}

/// Most distinct path parameter names kept as shared `str` objects.
const PATH_PARAM_NAME_LIMIT: usize = 256;

/// A path parameter name and the `str` every request shares for it.
type SharedName = (Box<[u8]>, Py<PyString>);

/// Thread-local cache of path parameter names and their shared `str` objects.
///
/// Drops cached `Py<PyString>` entries only when the Python runtime is still attachable;
/// if interpreter shutdown has already completed, entries are forgotten safely.
struct TlsParamNames(RefCell<Vec<SharedName>>);

impl Drop for TlsParamNames {
    fn drop(&mut self) {
        let entries = std::mem::take(self.0.get_mut());
        if entries.is_empty() {
            return;
        }
        let mut entries = Some(entries);
        let attached = Python::try_attach(|_| {
            drop(entries.take());
        });
        if attached.is_none() {
            std::mem::forget(entries);
        }
    }
}

thread_local! {
    /// Path parameter names seen on this thread, each with its shared `str`.
    ///
    /// Names come from route templates, so the set is small and fixed after startup.
    static PATH_PARAM_NAMES: TlsParamNames = const { TlsParamNames(RefCell::new(Vec::new())) };
}

/// Return the thread-local shared `str` for a path parameter name, creating it on first sight.
fn path_param_name<'py>(py: Python<'py>, name: &[u8]) -> PyResult<Bound<'py, PyString>> {
    let found = PATH_PARAM_NAMES.with(|cache| {
        cache
            .0
            .borrow()
            .iter()
            .find(|(known, _)| known.as_ref() == name)
            .map(|(_, shared)| shared.bind(py).clone())
    });
    if let Some(shared) = found {
        return Ok(shared);
    }
    let created = wire_str(py, name)?;
    PATH_PARAM_NAMES.with(|cache| {
        if let Ok(mut names) = cache.0.try_borrow_mut()
            && names.len() < PATH_PARAM_NAME_LIMIT
            && !names.iter().any(|(known, _)| known.as_ref() == name)
        {
            names.push((name.into(), created.clone().unbind()));
        }
    });
    Ok(created)
}

/// Build the `dict` of router-matched path parameters with shared name strings.
pub(crate) fn path_params_dict<'py>(py: Python<'py>, raw: &[u8]) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    for (name, value) in iter_raw_headers(raw) {
        dict.set_item(path_param_name(py, name)?, wire_str(py, value)?)?;
    }
    Ok(dict)
}

/// Build a `dict` from compact `[name_len][name][value_len][value]` pairs.
///
/// Common lowercase header names map to interned keys; other names and every value become new
/// `str` objects. Later duplicates replace earlier ones.
pub(crate) fn compact_pairs_dict<'py>(py: Python<'py>, raw: &[u8]) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    for (name, value) in iter_raw_headers(raw) {
        let key = match interned_header_name(py, name) {
            Some(key) => key,
            None => wire_str(py, name)?,
        };
        dict.set_item(key, wire_str(py, value)?)?;
    }
    Ok(dict)
}

pub(crate) fn is_parameterized_root(root: &str) -> bool {
    root.contains('{')
}

/// Resolve an ingress-matched template without normalizing the unconsumed suffix.
pub(crate) fn concrete_root_path<'a>(path: &'a str, template: &'a str) -> Cow<'a, str> {
    if template.is_empty() || template == "/" {
        return Cow::Borrowed("");
    }
    match match_root_segments(path, template) {
        Some(rest) => {
            vertebra_core::router::normalize_request_path(&path[..path.len() - rest.len()])
        }
        None => Cow::Borrowed(""),
    }
}

/// Match the normalized mount segments, preserving every byte after the last one.
#[inline]
pub(crate) fn strip_root_path<'a>(path: &'a str, root_path: &str) -> &'a str {
    if root_path.is_empty() || root_path == "/" {
        return path;
    }
    match match_root_segments(path, root_path) {
        Some("") => "/",
        Some(rest) => rest,
        None => path,
    }
}

fn match_root_segments<'a>(path: &'a str, root: &str) -> Option<&'a str> {
    let mut rest = path;
    for segment in root.split('/').filter(|s| !s.is_empty()) {
        let current = rest.trim_start_matches('/');
        if segment.starts_with('{') && segment.ends_with('}') {
            if current.is_empty() {
                return None;
            }
            rest = &current[current.find('/').unwrap_or(current.len())..];
        } else {
            rest = current.strip_prefix(segment)?;
            if !rest.is_empty() && !rest.starts_with('/') {
                return None;
            }
        }
    }
    Some(rest)
}

#[inline]
fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Percent-decode raw URI bytes, borrowing without allocation when no `%` is present.
///
/// Incomplete or non-hex `%` sequences are preserved verbatim.
#[inline]
pub(crate) fn percent_decode_bytes(input: &[u8]) -> Cow<'_, [u8]> {
    let Some(first_pct) = input.iter().position(|&b| b == b'%') else {
        return Cow::Borrowed(input);
    };
    let mut out = Vec::with_capacity(input.len());
    out.extend_from_slice(&input[..first_pct]);
    let mut i = first_pct;
    while i < input.len() {
        if input[i] == b'%'
            && i + 2 < input.len()
            && let (Some(hi), Some(lo)) = (
                decode_hex_nibble(input[i + 1]),
                decode_hex_nibble(input[i + 2]),
            )
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(input[i]);
        i += 1;
    }
    Cow::Owned(out)
}

/// Percent-decode a UTF-8 path string without allocating when no `%` is present.
///
/// Incomplete or non-hex `%` sequences are preserved verbatim; invalid UTF-8 byte runs
/// are replaced with U+FFFD.
#[inline]
pub(crate) fn percent_decode_utf8(input: &str) -> Cow<'_, str> {
    match percent_decode_bytes(input.as_bytes()) {
        Cow::Borrowed(_) => Cow::Borrowed(input),
        Cow::Owned(bytes) => match String::from_utf8(bytes) {
            Ok(decoded) => Cow::Owned(decoded),
            Err(err) => Cow::Owned(String::from_utf8_lossy(err.as_bytes()).into_owned()),
        },
    }
}

/// Decode raw HTTP bytes using ISO-8859-1 (latin-1), borrowing without allocation when ASCII.
#[inline]
pub(crate) fn decode_latin1(bytes: &[u8]) -> Cow<'_, str> {
    if bytes.is_ascii() {
        // SAFETY: Every byte is `<= 0x7F`, so `bytes` is valid UTF-8.
        return Cow::Borrowed(unsafe { std::str::from_utf8_unchecked(bytes) });
    }
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(b as char);
    }
    Cow::Owned(out)
}

/// Create a compact 1-byte `str` from ISO-8859-1 (latin-1) bytes without UTF-8 transcoding.
#[inline]
pub(crate) fn wire_latin1_str<'py>(
    py: Python<'py>,
    bytes: &[u8],
) -> PyResult<Bound<'py, PyString>> {
    let max_char = if bytes.is_ascii() { 127 } else { 255 };
    // SAFETY: `py` proves this thread is attached. `PyUnicode_New(len, max_char)` returns a new compact
    // 1-byte string (`kind = 1BYTE`) for `max_char <= 255`, or NULL with an exception set.
    // Every byte is `<= max_char` (ASCII `<= 127`, latin-1 `<= 255`).
    unsafe {
        let ptr = ffi::PyUnicode_New(bytes.len() as ffi::Py_ssize_t, max_char);
        let string = Bound::from_owned_ptr_or_err(py, ptr)?;
        if !bytes.is_empty() {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                ffi::PyUnicode_1BYTE_DATA(ptr),
                bytes.len(),
            );
        }
        Ok(string.cast_into_unchecked::<PyString>())
    }
}

const COMMON_HEADER_BYTES: [&[u8]; 26] = [
    b"host",
    b"accept",
    b"accept-encoding",
    b"accept-language",
    b"user-agent",
    b"content-type",
    b"content-length",
    b"authorization",
    b"cookie",
    b"connection",
    b"origin",
    b"referer",
    b"cache-control",
    b"if-none-match",
    b"if-modified-since",
    b"x-forwarded-for",
    b"x-forwarded-proto",
    b"x-forwarded-host",
    b"x-request-id",
    b"upgrade",
    b"sec-websocket-key",
    b"sec-websocket-version",
    b"range",
    b"etag",
    b"pragma",
    b"te",
];

static INTERNED_HEADER_BYTES: PyOnceLock<[Py<PyBytes>; COMMON_HEADER_BYTES.len()]> =
    PyOnceLock::new();

#[inline]
fn interned_header_bytes_index(name: &[u8]) -> Option<usize> {
    match name {
        b"host" => Some(0),
        b"accept" => Some(1),
        b"accept-encoding" => Some(2),
        b"accept-language" => Some(3),
        b"user-agent" => Some(4),
        b"content-type" => Some(5),
        b"content-length" => Some(6),
        b"authorization" => Some(7),
        b"cookie" => Some(8),
        b"connection" => Some(9),
        b"origin" => Some(10),
        b"referer" => Some(11),
        b"cache-control" => Some(12),
        b"if-none-match" => Some(13),
        b"if-modified-since" => Some(14),
        b"x-forwarded-for" => Some(15),
        b"x-forwarded-proto" => Some(16),
        b"x-forwarded-host" => Some(17),
        b"x-request-id" => Some(18),
        b"upgrade" => Some(19),
        b"sec-websocket-key" => Some(20),
        b"sec-websocket-version" => Some(21),
        b"range" => Some(22),
        b"etag" => Some(23),
        b"pragma" => Some(24),
        b"te" => Some(25),
        _ => None,
    }
}

#[inline]
fn interned_header_bytes_table(py: Python<'_>) -> &[Py<PyBytes>; COMMON_HEADER_BYTES.len()] {
    INTERNED_HEADER_BYTES.get_or_init(py, || {
        std::array::from_fn(|idx| {
            let b = PyBytes::new(py, COMMON_HEADER_BYTES[idx]);
            crate::asgi::mark_immortal_if_supported(b.as_any());
            b.unbind()
        })
    })
}

#[inline]
fn intern_or_alloc_header_bytes<'py>(
    py: Python<'py>,
    table: &[Py<PyBytes>; COMMON_HEADER_BYTES.len()],
    name: &[u8],
) -> PyResult<Bound<'py, PyBytes>> {
    if let Some(idx) = interned_header_bytes_index(name) {
        return Ok(table[idx].bind(py).clone());
    }
    if name.iter().any(u8::is_ascii_uppercase) {
        if name.len() <= 32 {
            let mut stack = [0u8; 32];
            for (dst, &src) in stack[..name.len()].iter_mut().zip(name.iter()) {
                *dst = src.to_ascii_lowercase();
            }
            let lower = &stack[..name.len()];
            if let Some(idx) = interned_header_bytes_index(lower) {
                return Ok(table[idx].bind(py).clone());
            }
            return Ok(PyBytes::new(py, lower));
        }
        return PyBytes::new_with(py, name.len(), |buf| {
            for (dst, &src) in buf.iter_mut().zip(name.iter()) {
                *dst = src.to_ascii_lowercase();
            }
            Ok(())
        });
    }
    Ok(PyBytes::new(py, name))
}

/// Allocate a Python list of exact length `len` and populate each slot via `PyList_SET_ITEM`.
fn build_pylist_exact<'py, F>(
    py: Python<'py>,
    len: usize,
    mut populate: F,
) -> PyResult<Bound<'py, PyList>>
where
    F: FnMut(usize) -> PyResult<Bound<'py, PyAny>>,
{
    let list_len = ffi::Py_ssize_t::try_from(len).map_err(|_| {
        pyo3::exceptions::PyOverflowError::new_err("list length exceeds Py_ssize_t")
    })?;
    // SAFETY: `py` proves the Python runtime is attached. `PyList_New(list_len)` allocates a
    // `PyList` with `list_len` NULL-initialized item pointers or returns NULL with an exception
    // set. `Bound::from_owned_ptr_or_err` checks for NULL and owns the list immediately, so an
    // early `Err` drops the list cleanly (CPython's `list_dealloc` skips NULL slots). Each
    // `idx < len` writes a freshly owned pointer stolen by `PyList_SET_ITEM`.
    unsafe {
        let list_ptr = ffi::PyList_New(list_len);
        let list = Bound::from_owned_ptr_or_err(py, list_ptr)?.cast_into_unchecked::<PyList>();
        for idx in 0..len {
            let item = populate(idx)?;
            ffi::PyList_SET_ITEM(list.as_ptr(), idx as ffi::Py_ssize_t, item.into_ptr());
        }
        Ok(list)
    }
}

/// Decode raw compact headers directly into an ASGI-compliant list of `(bytes, bytes)` tuples
/// with lowercased header names, reusing interned `bytes` objects for common header names.
pub(crate) fn decode_asgi_headers<'py>(
    py: Python<'py>,
    data: &[u8],
) -> PyResult<Bound<'py, PyList>> {
    let table = interned_header_bytes_table(py);
    let len = iter_raw_headers(data).count();
    let mut iter = iter_raw_headers(data);
    build_pylist_exact(py, len, |_| {
        let (name, value) = iter.next().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("header iterator ended early")
        })?;
        let name_py = intern_or_alloc_header_bytes(py, table, name)?;
        let t = PyTuple::new(py, [name_py.into_any(), PyBytes::new(py, value).into_any()])?;
        Ok(t.into_any())
    })
}

/// Storage backing for [`Headers`] and [`HeadersIterator`].
#[derive(Clone)]
pub(crate) enum HeadersBacking {
    Owned(Bytes),
    Snapshot {
        batch: Arc<BatchSnapshot>,
        index: usize,
    },
}

impl HeadersBacking {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Owned(raw) => raw.as_ref(),
            Self::Snapshot { batch, index } => batch.headers_raw(*index),
        }
    }
}

/// Lazy zero-copy HTTP headers view.
///
/// `Request.headers` borrows compact header bytes from the [`BatchSnapshot`]. Keeping the
/// view or a [`HeadersIterator`] alive retains the entire batch, including its shared-memory
/// slot. Use `headers.items()` or `headers.as_dict()` for a copy that can outlive the request.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "Headers",
        frozen,
        freelist = 128,
        immutable_type,
        from_py_object
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "Headers", frozen, immutable_type, from_py_object)
)]
#[derive(Clone)]
pub struct Headers {
    pub(crate) backing: HeadersBacking,
}

impl Headers {
    pub fn new(raw: Bytes) -> Self {
        Self {
            backing: HeadersBacking::Owned(raw),
        }
    }

    /// Create a zero-copy `Headers` view borrowing request `index` from `batch`.
    ///
    /// Keeps `batch` alive until the returned `Headers` (and any iterators cloned from it) drop.
    pub fn from_snapshot(batch: Arc<BatchSnapshot>, index: usize) -> Self {
        Self {
            backing: HeadersBacking::Snapshot { batch, index },
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.backing.as_slice()
    }

    #[inline]
    fn find_raw(&self, key: &str) -> Option<&[u8]> {
        let key_bytes = key.as_bytes();
        iter_raw_headers(self.as_slice())
            .find(|(name, _)| name.eq_ignore_ascii_case(key_bytes))
            .map(|(_, value)| value)
    }

    #[inline]
    fn find_last_raw(&self, key: &str) -> Option<&[u8]> {
        let key_bytes = key.as_bytes();
        let mut last = None;
        for (name, value) in iter_raw_headers(self.as_slice()) {
            if name.eq_ignore_ascii_case(key_bytes) {
                last = Some(value);
            }
        }
        last
    }
}

#[pymethods]
impl Headers {
    /// Construct a `Headers` instance from `(name, value)` string tuples using compact binary encoding.
    #[staticmethod]
    pub fn from_pairs(pairs: Vec<(String, String)>) -> Self {
        let raw_pairs: Vec<(Vec<u8>, Vec<u8>)> = pairs
            .into_iter()
            .map(|(k, v)| (k.into_bytes(), v.into_bytes()))
            .collect();
        Self::new(Bytes::from(encode_headers_compact(&raw_pairs)))
    }

    fn __getitem__<'py>(&self, py: Python<'py>, key: &str) -> PyResult<Bound<'py, PyString>> {
        match self.find_raw(key) {
            Some(val) => wire_str(py, val),
            None => Err(pyo3::exceptions::PyKeyError::new_err(key.to_string())),
        }
    }

    fn __contains__(&self, key: &str) -> bool {
        self.find_raw(key).is_some()
    }

    fn __len__(&self) -> usize {
        iter_raw_headers(self.as_slice()).count()
    }

    #[pyo3(signature = (key, default=None))]
    fn get(&self, py: Python<'_>, key: &str, default: Option<Py<PyAny>>) -> PyResult<Py<PyAny>> {
        match self.find_raw(key) {
            Some(val) => Ok(wire_str(py, val)?.into_any().unbind()),
            None => Ok(default.unwrap_or_else(|| py.None())),
        }
    }

    /// Return all values matching `key` as a list of strings.
    pub fn get_all<'py>(&self, py: Python<'py>, key: &str) -> PyResult<Bound<'py, PyList>> {
        let key_bytes = key.as_bytes();
        let raw = self.as_slice();
        let len = iter_raw_headers(raw)
            .filter(|(name, _)| name.eq_ignore_ascii_case(key_bytes))
            .count();
        let mut iter =
            iter_raw_headers(raw).filter(|(name, _)| name.eq_ignore_ascii_case(key_bytes));
        build_pylist_exact(py, len, |_| {
            let (_, value) = iter.next().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("header iterator ended early")
            })?;
            Ok(wire_str(py, value)?.into_any())
        })
    }

    /// Return the last value matching `key` case-insensitively without allocating a list.
    #[pyo3(signature = (key))]
    pub fn get_last<'py>(
        &self,
        py: Python<'py>,
        key: &str,
    ) -> PyResult<Option<Bound<'py, PyString>>> {
        self.find_last_raw(key)
            .map(|val| wire_str(py, val))
            .transpose()
    }

    fn keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let raw = self.as_slice();
        let len = iter_raw_headers(raw).count();
        let mut iter = iter_raw_headers(raw);
        build_pylist_exact(py, len, |_| {
            let (name, _) = iter.next().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("header iterator ended early")
            })?;
            Ok(intern_or_alloc_header_key(py, name)?.into_any())
        })
    }

    fn values<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let raw = self.as_slice();
        let len = iter_raw_headers(raw).count();
        let mut iter = iter_raw_headers(raw);
        build_pylist_exact(py, len, |_| {
            let (_, value) = iter.next().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("header iterator ended early")
            })?;
            Ok(wire_str(py, value)?.into_any())
        })
    }

    fn items<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let raw = self.as_slice();
        let len = iter_raw_headers(raw).count();
        let mut iter = iter_raw_headers(raw);
        build_pylist_exact(py, len, |_| {
            let (name, value) = iter.next().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("header iterator ended early")
            })?;
            let key_py = intern_or_alloc_header_key(py, name)?;
            let val_py = wire_str(py, value)?;
            let t = PyTuple::new(py, [key_py.into_any(), val_py.into_any()])?;
            Ok(t.into_any())
        })
    }

    /// Optimized path for ASGI: returns headers as a list of (bytes, bytes)
    /// where keys are lowercased.
    pub fn asgi_items<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        decode_asgi_headers(py, self.as_slice())
    }

    fn as_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        compact_pairs_dict(py, self.as_slice())
    }

    fn __iter__(&self) -> HeadersIterator {
        HeadersIterator {
            backing: self.backing.clone(),
            pos: 0,
        }
    }

    fn __repr__(&self) -> String {
        format!("Headers(raw_len={})", self.as_slice().len())
    }
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "HeadersIterator", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "HeadersIterator", immutable_type))]
pub struct HeadersIterator {
    backing: HeadersBacking,
    pos: usize,
}

#[pymethods]
impl HeadersIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyString>>> {
        let raw = self.backing.as_slice();
        if self.pos >= raw.len() {
            return Ok(None);
        }
        let name_len = raw[self.pos] as usize;
        let name_start = self.pos + 1;
        let name_end = name_start + name_len;
        if name_end + 2 > raw.len() {
            self.pos = raw.len();
            return Ok(None);
        }
        let value_len = u16::from_le_bytes([raw[name_end], raw[name_end + 1]]) as usize;
        let next_pos = name_end + 2 + value_len;
        if next_pos > raw.len() {
            self.pos = raw.len();
            return Ok(None);
        }
        let name_py = intern_or_alloc_header_key(py, &raw[name_start..name_end])?;
        self.pos = next_pos;
        Ok(Some(name_py))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_root_path_checks_segment_boundaries() {
        assert_eq!(strip_root_path("/api", "/api"), "/");
        assert_eq!(strip_root_path("/api/", "/api"), "/");
        assert_eq!(strip_root_path("/api/foo", "/api"), "/foo");
        assert_eq!(strip_root_path("/api/foo", "/api/"), "/foo");
        assert_eq!(strip_root_path("/api2/foo", "/api"), "/api2/foo");
        assert_eq!(strip_root_path("/other", "/api"), "/other");
        assert_eq!(strip_root_path("/foo", "/"), "/foo");
        assert_eq!(strip_root_path("/foo", ""), "/foo");
    }

    #[test]
    fn percent_decode_borrows_plain_and_preserves_invalid_escapes() {
        let plain = percent_decode_utf8("/users/42");
        assert!(matches!(plain, Cow::Borrowed("/users/42")));
        assert_eq!(percent_decode_utf8("/hello%20world"), "/hello world");
        assert_eq!(percent_decode_utf8("/caf%C3%A9"), "/café");
        assert_eq!(percent_decode_utf8("/bad%2G%2"), "/bad%2G%2");
        assert_eq!(percent_decode_utf8("/trail%"), "/trail%");
        assert_eq!(
            percent_decode_bytes(b"/caf%C3%A9").as_ref(),
            b"/caf\xc3\xa9"
        );
    }

    #[test]
    fn decode_latin1_borrows_ascii_and_maps_bytes_directly() {
        assert!(matches!(decode_latin1(b"plain"), Cow::Borrowed("plain")));
        assert_eq!(decode_latin1(b"caf\xe9").as_ref(), "café");
        assert_eq!(decode_latin1(b"\xc3\xa9").as_ref(), "\u{00c3}\u{00a9}");
    }

    #[test]
    fn headers_from_snapshot_borrows_zero_copy_and_survives_parent_drop() {
        let raw_encoded = encode_headers_compact(&[
            (b"Content-Type".to_vec(), b"application/json".to_vec()),
            (
                b"X-Very-Long-Mixed-Case-Custom-Header-Name-Over-32".to_vec(),
                b"val".to_vec(),
            ),
        ]);
        let snapshot = crate::synthetic::SyntheticRequest::build(
            "GET",
            "/items",
            None,
            &raw_encoded,
            b"",
            1,
            0,
            "1.1",
        );
        let expected_ptr = snapshot.headers_raw(0).as_ptr();
        let headers = Headers::from_snapshot(Arc::clone(&snapshot), 0);
        assert!(std::ptr::eq(headers.as_slice().as_ptr(), expected_ptr));
        assert_eq!(
            headers.find_raw("content-type"),
            Some(&b"application/json"[..])
        );
        assert_eq!(headers.find_raw("x-missing"), None);

        drop(snapshot);
        assert_eq!(headers.as_slice(), raw_encoded.as_slice());
        assert_eq!(
            headers.find_raw("x-very-long-mixed-case-custom-header-name-over-32"),
            Some(&b"val"[..])
        );
    }

    #[test]
    fn build_pylist_exact_unwinds_cleanly_on_mid_iteration_error() {
        Python::attach(|py| {
            let err = build_pylist_exact(py, 5, |idx| {
                if idx == 2 {
                    return Err(pyo3::exceptions::PyValueError::new_err("boom at 2"));
                }
                Ok(wire_str(py, b"ok")?.into_any())
            })
            .expect_err("mid-list error should propagate");
            assert!(err.is_instance_of::<pyo3::exceptions::PyValueError>(py));

            let ok_list = build_pylist_exact(py, 3, |idx| {
                let label = format!("item-{idx}");
                Ok(wire_str(py, label.as_bytes())?.into_any())
            })
            .expect("build_pylist_exact should succeed");
            assert_eq!(
                ok_list.extract::<Vec<String>>().unwrap(),
                vec!["item-0", "item-1", "item-2"]
            );
        });
    }

    #[test]
    fn intern_or_alloc_header_key_handles_short_long_and_non_ascii_names() {
        Python::attach(|py| {
            let host_lower = intern_or_alloc_header_key(py, b"host").unwrap();
            let host_mixed = intern_or_alloc_header_key(py, b"Host").unwrap();
            assert!(host_lower.is(&host_mixed));

            let short_mixed = intern_or_alloc_header_key(py, b"X-Custom-Short").unwrap();
            assert_eq!(short_mixed.to_str().unwrap(), "x-custom-short");

            let long_mixed =
                intern_or_alloc_header_key(py, b"X-Mixed-Case-Header-Name-Longer-Than-32-Bytes")
                    .unwrap();
            assert_eq!(
                long_mixed.to_str().unwrap(),
                "x-mixed-case-header-name-longer-than-32-bytes"
            );

            let invalid_utf8 = intern_or_alloc_header_key(py, b"X-Bad-\xff-Key").unwrap();
            assert_eq!(invalid_utf8.to_str().unwrap(), "x-bad-\u{fffd}-key");
        });
    }

    #[test]
    fn headers_get_last_returns_final_case_insensitive_value_or_none() {
        Python::attach(|py| {
            let headers = Headers::from_pairs(vec![
                ("X-Forwarded-For".to_string(), "10.0.0.1".to_string()),
                ("Content-Type".to_string(), "text/plain".to_string()),
                ("x-forwarded-for".to_string(), "10.0.0.2".to_string()),
                ("X-FORWARDED-FOR".to_string(), "10.0.0.3".to_string()),
            ]);
            let last = headers.get_last(py, "x-forwarded-for").unwrap().unwrap();
            assert_eq!(last.to_str().unwrap(), "10.0.0.3");
            let single = headers.get_last(py, "CONTENT-TYPE").unwrap().unwrap();
            assert_eq!(single.to_str().unwrap(), "text/plain");
            assert!(headers.get_last(py, "x-missing").unwrap().is_none());
        });
    }

    #[test]
    fn path_param_name_tls_reuses_strings_and_drops_cleanly_on_thread_exit() {
        Python::attach(|py| {
            let first = path_param_name(py, b"user_id").unwrap();
            let second = path_param_name(py, b"user_id").unwrap();
            assert!(first.is(&second));
            assert_eq!(first.to_str().unwrap(), "user_id");

            let raw = vertebra_core::transport::encode_path_params([("org", "acme"), ("id", "42")]);
            py.detach(|| {
                let handles: Vec<_> = (0..4)
                    .map(|tid| {
                        let raw = raw.clone();
                        std::thread::spawn(move || {
                            Python::attach(|py| {
                                let d1 = path_params_dict(py, &raw).unwrap();
                                let d2 = path_params_dict(py, &raw).unwrap();
                                assert_eq!(
                                    d1.get_item("org")
                                        .unwrap()
                                        .unwrap()
                                        .extract::<String>()
                                        .unwrap(),
                                    "acme"
                                );
                                assert_eq!(
                                    d2.get_item("id")
                                        .unwrap()
                                        .unwrap()
                                        .extract::<String>()
                                        .unwrap(),
                                    "42"
                                );
                                let k = format!("param_{tid}");
                                let s1 = path_param_name(py, k.as_bytes()).unwrap();
                                let s2 = path_param_name(py, k.as_bytes()).unwrap();
                                assert!(s1.is(&s2));
                            });
                        })
                    })
                    .collect();
                for h in handles {
                    h.join().expect("worker thread exited cleanly");
                }
            });
        });
    }
}
