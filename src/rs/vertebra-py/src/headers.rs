//! Lazy headers proxy for `Request`.

use bytes::Bytes;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

pub(crate) use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};

#[inline]
fn intern_or_alloc_header_key<'py>(py: Python<'py>, name: &[u8]) -> Bound<'py, PyString> {
    if name.eq_ignore_ascii_case(b"content-type") {
        return pyo3::intern!(py, "content-type").clone();
    }
    if name.eq_ignore_ascii_case(b"content-length") {
        return pyo3::intern!(py, "content-length").clone();
    }
    if name.eq_ignore_ascii_case(b"authorization") {
        return pyo3::intern!(py, "authorization").clone();
    }
    if name.eq_ignore_ascii_case(b"accept") {
        return pyo3::intern!(py, "accept").clone();
    }
    if name.eq_ignore_ascii_case(b"host") {
        return pyo3::intern!(py, "host").clone();
    }
    if name.eq_ignore_ascii_case(b"user-agent") {
        return pyo3::intern!(py, "user-agent").clone();
    }
    if name.eq_ignore_ascii_case(b"cookie") {
        return pyo3::intern!(py, "cookie").clone();
    }
    if name.eq_ignore_ascii_case(b"upgrade") {
        return pyo3::intern!(py, "upgrade").clone();
    }
    if name.eq_ignore_ascii_case(b"connection") {
        return pyo3::intern!(py, "connection").clone();
    }
    let name_str = String::from_utf8_lossy(name).to_ascii_lowercase();
    PyString::new(py, &name_str)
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

unsafe extern "C" {
    /// CPython's sized dictionary constructor (`Include/cpython/dictobject.h`), exported on 3.12+.
    fn _PyDict_NewPresized(minused: ffi::Py_ssize_t) -> *mut ffi::PyObject;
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

/// Entries a fresh `dict` holds before its first resize.
const DICT_INITIAL_USABLE: usize = 5;

/// Build a `dict` from compact `[name_len][name][value_len][value]` pairs.
///
/// Above five pairs the dict is sized up front so it never resizes. Common lowercase header
/// names map to interned keys; other names and every value become new `str` objects. Later
/// duplicates replace earlier ones.
pub(crate) fn compact_pairs_dict<'py>(py: Python<'py>, raw: &[u8]) -> PyResult<Bound<'py, PyDict>> {
    let count = iter_raw_headers(raw).take(DICT_INITIAL_USABLE + 1).count();
    let dict = if count > DICT_INITIAL_USABLE {
        let count = iter_raw_headers(raw).count();
        // SAFETY: `py` proves the GIL is held; `_PyDict_NewPresized` returns a new reference to an
        // empty dict or NULL with an exception set, which `from_owned_ptr_or_err` turns into `PyErr`.
        unsafe {
            Bound::from_owned_ptr_or_err(py, _PyDict_NewPresized(count as ffi::Py_ssize_t))?
                .cast_into_unchecked::<PyDict>()
        }
    } else {
        PyDict::new(py)
    };
    for (name, value) in iter_raw_headers(raw) {
        let key = match interned_header_name(py, name) {
            Some(key) => key,
            None => wire_str(py, name)?,
        };
        dict.set_item(key, wire_str(py, value)?)?;
    }
    Ok(dict)
}

/// Decode raw compact headers directly into an ASGI-compliant list of `(bytes, bytes)` tuples
/// with lowercased header names, avoiding intermediate `Bytes` or `String` allocations.
pub(crate) fn decode_asgi_headers<'py>(
    py: Python<'py>,
    data: &[u8],
) -> PyResult<Bound<'py, PyList>> {
    let mut tuples: Vec<Bound<'py, PyAny>> = Vec::with_capacity(8);
    for (name, value) in iter_raw_headers(data) {
        let name_py = if name.iter().any(|b| b.is_ascii_uppercase()) {
            PyBytes::new_with(py, name.len(), |buf| {
                for (dst, &src) in buf.iter_mut().zip(name.iter()) {
                    *dst = src.to_ascii_lowercase();
                }
                Ok(())
            })?
        } else {
            PyBytes::new(py, name)
        };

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
