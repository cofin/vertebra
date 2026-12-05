//! Lazy headers proxy for `Request`.

use std::borrow::Cow;

use bytes::Bytes;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

pub(crate) use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};

/// Return the lowercase `str` for a header name, interned when it is a common header.
#[inline]
fn intern_or_alloc_header_key<'py>(py: Python<'py>, name: &[u8]) -> Bound<'py, PyString> {
    if let Some(interned) = interned_header_name(py, name) {
        return interned;
    }
    if !name.iter().any(u8::is_ascii_uppercase) {
        return PyString::new(py, &String::from_utf8_lossy(name));
    }
    let lower = name.to_ascii_lowercase();
    interned_header_name(py, &lower)
        .unwrap_or_else(|| PyString::new(py, &String::from_utf8_lossy(&lower)))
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
    // SAFETY: `py` proves the GIL is held. `PyUnicode_New(len, 127)` returns a new, uninitialized
    // compact ASCII string of exactly `len` one-byte code units, or NULL with an exception set.
    // Every byte copied in is ASCII, so the string satisfies its declared maximum character.
    unsafe {
        let ptr = ffi::PyUnicode_New(bytes.len() as ffi::Py_ssize_t, 127);
        let string = Bound::from_owned_ptr_or_err(py, ptr)?;
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), ffi::PyUnicode_1BYTE_DATA(ptr), bytes.len());
        Ok(string.cast_into_unchecked::<PyString>())
    }
}

/// Most distinct path parameter names kept as shared `str` objects.
const PATH_PARAM_NAME_LIMIT: usize = 256;

/// A path parameter name and the `str` every request shares for it.
type SharedName = (Box<[u8]>, Py<PyString>);

/// Path parameter names seen so far, each with its shared `str`.
///
/// Names come from route templates, so the set is small and fixed after startup.
static PATH_PARAM_NAMES: std::sync::Mutex<Vec<SharedName>> = std::sync::Mutex::new(Vec::new());

/// Return the shared `str` for a path parameter name, creating it on first sight.
///
/// The lock is never held across a Python allocation, so a thread waiting on it cannot stall
/// a free-threaded stop-the-world pause.
fn path_param_name<'py>(py: Python<'py>, name: &[u8]) -> PyResult<Bound<'py, PyString>> {
    if let Ok(names) = PATH_PARAM_NAMES.lock()
        && let Some((_, shared)) = names.iter().find(|(known, _)| known.as_ref() == name)
    {
        return Ok(shared.bind(py).clone());
    }
    let created = wire_str(py, name)?;
    if let Ok(mut names) = PATH_PARAM_NAMES.lock()
        && names.len() < PATH_PARAM_NAME_LIMIT
        && !names.iter().any(|(known, _)| known.as_ref() == name)
    {
        names.push((name.into(), created.clone().unbind()));
    }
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

/// Strip a mount prefix from `path` only on a path segment boundary.
///
/// Matches when `path == normalized_root` (returning `"/"`) or when `path` begins with
/// `normalized_root` followed immediately by `'/'`.
#[inline]
pub(crate) fn strip_root_path<'a>(path: &'a str, root_path: &str) -> &'a str {
    let normalized = root_path.trim_end_matches('/');
    if normalized.is_empty() {
        return path;
    }
    if let Some(rem) = path.strip_prefix(normalized) {
        if rem.is_empty() {
            return "/";
        }
        if rem.starts_with('/') {
            return rem;
        }
    }
    path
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
    // SAFETY: `py` proves the GIL is held. `PyUnicode_New(len, max_char)` returns a new compact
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

/// Decode raw compact headers directly into an ASGI-compliant list of `(bytes, bytes)` tuples
/// with lowercased header names, reusing interned `bytes` objects for common header names.
pub(crate) fn decode_asgi_headers<'py>(
    py: Python<'py>,
    data: &[u8],
) -> PyResult<Bound<'py, PyList>> {
    let table = interned_header_bytes_table(py);
    let mut tuples: Vec<Bound<'py, PyAny>> = Vec::with_capacity(8);
    for (name, value) in iter_raw_headers(data) {
        let name_py = intern_or_alloc_header_bytes(py, table, name)?;
        let t = PyTuple::new(py, [name_py.into_any(), PyBytes::new(py, value).into_any()])?;
        tuples.push(t.into_any());
    }
    PyList::new(py, &tuples)
}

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
    pub(crate) raw: Bytes,
}

impl Headers {
    pub fn new(raw: Bytes) -> Self {
        Self { raw }
    }

    pub fn raw_bytes(&self) -> &Bytes {
        &self.raw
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
        Self {
            raw: Bytes::from(encode_headers_compact(&raw_pairs)),
        }
    }

    fn __getitem__<'py>(&self, py: Python<'py>, key: &str) -> PyResult<Bound<'py, PyString>> {
        let key_bytes = key.as_bytes();
        for (name, value) in iter_raw_headers(&self.raw) {
            if name.eq_ignore_ascii_case(key_bytes) {
                let val_str = String::from_utf8_lossy(value);
                return Ok(PyString::new(py, &val_str));
            }
        }
        Err(pyo3::exceptions::PyKeyError::new_err(key.to_string()))
    }

    fn __contains__(&self, key: &str) -> bool {
        let key_bytes = key.as_bytes();
        iter_raw_headers(&self.raw).any(|(name, _)| name.eq_ignore_ascii_case(key_bytes))
    }

    fn __len__(&self) -> usize {
        iter_raw_headers(&self.raw).count()
    }

    #[pyo3(signature = (key, default=None))]
    fn get(&self, py: Python<'_>, key: &str, default: Option<Py<PyAny>>) -> Py<PyAny> {
        match self.__getitem__(py, key) {
            Ok(v) => v.unbind().into(),
            Err(_) => default.unwrap_or_else(|| py.None()),
        }
    }

    /// Return all values matching `key` as a list of strings.
    pub fn get_all(&self, key: &str) -> Vec<String> {
        let key_bytes = key.as_bytes();
        let mut out = Vec::new();
        for (name, value) in iter_raw_headers(&self.raw) {
            if name.eq_ignore_ascii_case(key_bytes) {
                out.push(String::from_utf8_lossy(value).into_owned());
            }
        }
        out
    }

    fn keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut names: Vec<Bound<'py, PyAny>> = Vec::new();
        for (name, _) in iter_raw_headers(&self.raw) {
            names.push(intern_or_alloc_header_key(py, name).into_any());
        }
        PyList::new(py, &names)
    }

    fn values<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut vals: Vec<Bound<'py, PyAny>> = Vec::new();
        for (_, value) in iter_raw_headers(&self.raw) {
            let val_str = String::from_utf8_lossy(value);
            vals.push(PyString::new(py, &val_str).into_any());
        }
        PyList::new(py, &vals)
    }

    fn items<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut tuples: Vec<Bound<'py, PyAny>> = Vec::with_capacity(8);
        for (name, value) in iter_raw_headers(&self.raw) {
            let val_str = String::from_utf8_lossy(value);
            let t = PyTuple::new(
                py,
                [
                    intern_or_alloc_header_key(py, name).into_any(),
                    PyString::new(py, &val_str).into_any(),
                ],
            )?;
            tuples.push(t.into_any());
        }
        PyList::new(py, &tuples)
    }

    /// Optimized path for ASGI: returns headers as a list of (bytes, bytes)
    /// where keys are lowercased.
    pub fn asgi_items<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        decode_asgi_headers(py, &self.raw)
    }

    fn as_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        compact_pairs_dict(py, &self.raw)
    }

    fn __iter__(&self) -> HeadersIterator {
        HeadersIterator {
            raw: self.raw.clone(),
            pos: 0,
        }
    }

    fn __repr__(&self) -> String {
        format!("Headers(raw_len={})", self.raw.len())
    }
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "HeadersIterator", freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "HeadersIterator", immutable_type))]
pub struct HeadersIterator {
    raw: Bytes,
    pos: usize,
}

#[pymethods]
impl HeadersIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self) -> Option<String> {
        if self.pos >= self.raw.len() {
            return None;
        }
        let name_len = self.raw[self.pos] as usize;
        self.pos += 1;
        if self.pos + name_len > self.raw.len() {
            return None;
        }
        let name =
            String::from_utf8_lossy(&self.raw[self.pos..self.pos + name_len]).to_ascii_lowercase();
        self.pos += name_len;

        if self.pos + 2 > self.raw.len() {
            return None;
        }
        let value_len = u16::from_le_bytes([self.raw[self.pos], self.raw[self.pos + 1]]) as usize;
        self.pos += 2 + value_len;

        Some(name)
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
}
