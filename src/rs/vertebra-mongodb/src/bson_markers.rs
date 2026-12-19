//! Frozen free-threaded PyO3 wrappers for BSON binary, timestamp, regex, code, symbol, and marker types.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use pyo3::basic::CompareOp;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes};

use crate::error::MongoError;

fn hash_with_tag<T: Hash>(tag: u8, value: &T) -> isize {
    let mut hasher = DefaultHasher::new();
    tag.hash(&mut hasher);
    value.hash(&mut hasher);
    hasher.finish() as isize
}

fn eq_only_richcmp<T>(
    py: Python<'_>,
    op: CompareOp,
    other: &Bound<'_, PyAny>,
    cmp: impl FnOnce(&T) -> bool,
) -> Py<PyAny>
where
    T: pyo3::PyClass,
{
    match op {
        CompareOp::Eq => {
            if let Ok(other_ref) = other.extract::<PyRef<'_, T>>() {
                PyBool::new(py, cmp(&other_ref))
                    .to_owned()
                    .into_any()
                    .unbind()
            } else {
                py.NotImplemented()
            }
        }
        CompareOp::Ne => {
            if let Ok(other_ref) = other.extract::<PyRef<'_, T>>() {
                PyBool::new(py, !cmp(&other_ref))
                    .to_owned()
                    .into_any()
                    .unbind()
            } else {
                py.NotImplemented()
            }
        }
        _ => py.NotImplemented(),
    }
}

pub(crate) fn sort_regex_options(options: &str) -> String {
    let mut chars: Vec<char> = options.chars().collect();
    chars.sort_unstable();
    chars.into_iter().collect()
}

/// Immutable BSON binary payload with explicit subtype byte.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BsonBinary {
    data: Vec<u8>,
    subtype: u8,
}

impl BsonBinary {
    pub(crate) fn from_parts(data: Vec<u8>, subtype: u8) -> Self {
        Self { data, subtype }
    }

    pub(crate) fn data_bytes(&self) -> &[u8] {
        &self.data
    }

    pub(crate) const fn subtype_byte(&self) -> u8 {
        self.subtype
    }
}

#[pymethods]
impl BsonBinary {
    #[new]
    #[pyo3(signature = (data, subtype = 0))]
    pub fn new(data: Vec<u8>, subtype: u8) -> Self {
        Self { data, subtype }
    }

    #[getter]
    pub fn data<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.data)
    }

    #[getter]
    pub fn subtype(&self) -> u8 {
        self.subtype
    }

    pub fn __bytes__<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.data)
    }

    pub fn __len__(&self) -> usize {
        self.data.len()
    }

    pub fn __repr__(&self) -> String {
        format!(
            "BsonBinary(len={}, subtype={})",
            self.data.len(),
            self.subtype
        )
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| {
            self.subtype == o.subtype && self.data == o.data
        })
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x05, &(self.subtype, &self.data))
    }
}

/// Immutable BSON replication timestamp `(time, increment)`.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BsonTimestamp {
    time: u32,
    increment: u32,
}

impl BsonTimestamp {
    pub(crate) const fn from_inner(ts: bson::Timestamp) -> Self {
        Self {
            time: ts.time,
            increment: ts.increment,
        }
    }

    pub(crate) const fn inner(&self) -> bson::Timestamp {
        bson::Timestamp {
            time: self.time,
            increment: self.increment,
        }
    }
}

#[pymethods]
impl BsonTimestamp {
    #[new]
    pub fn new(time: u32, increment: u32) -> Self {
        Self { time, increment }
    }

    #[getter]
    pub fn time(&self) -> u32 {
        self.time
    }

    #[getter]
    pub fn increment(&self) -> u32 {
        self.increment
    }

    pub fn __repr__(&self) -> String {
        format!("BsonTimestamp({}, {})", self.time, self.increment)
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| {
            self.time == o.time && self.increment == o.increment
        })
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x11, &(self.time, self.increment))
    }
}

/// Immutable BSON regular expression with canonically sorted option flags.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BsonRegex {
    pattern: String,
    options: String,
}

impl BsonRegex {
    pub(crate) fn from_parts(pattern: String, options: String) -> Self {
        Self {
            pattern,
            options: sort_regex_options(&options),
        }
    }

    pub(crate) fn pattern_str(&self) -> &str {
        &self.pattern
    }

    pub(crate) fn options_str(&self) -> &str {
        &self.options
    }
}

#[pymethods]
impl BsonRegex {
    #[new]
    #[pyo3(signature = (pattern, options = String::new()))]
    pub fn new(py: Python<'_>, pattern: String, options: String) -> PyResult<Self> {
        if pattern.contains('\0') {
            return Err(
                MongoError::data("BSON regex pattern must not contain NUL bytes").to_py_err(py),
            );
        }
        if options.contains('\0') {
            return Err(
                MongoError::data("BSON regex options must not contain NUL bytes").to_py_err(py),
            );
        }
        Ok(Self {
            pattern,
            options: sort_regex_options(&options),
        })
    }

    #[getter]
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    #[getter]
    pub fn options(&self) -> &str {
        &self.options
    }

    pub fn __repr__(&self) -> String {
        format!("BsonRegex({:?}, {:?})", self.pattern, self.options)
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| {
            self.pattern == o.pattern && self.options == o.options
        })
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x0B, &(&self.pattern, &self.options))
    }
}

/// Immutable BSON JavaScript code wrapper with optional validated raw BSON scope document bytes.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BsonJavaScript {
    code: String,
    scope_bson: Option<Vec<u8>>,
}

impl BsonJavaScript {
    pub(crate) fn from_parts(code: String, scope_bson: Option<Vec<u8>>) -> Self {
        Self { code, scope_bson }
    }

    pub(crate) fn code_str(&self) -> &str {
        &self.code
    }

    pub(crate) fn scope_bytes(&self) -> Option<&[u8]> {
        self.scope_bson.as_deref()
    }
}

#[pymethods]
impl BsonJavaScript {
    #[new]
    #[pyo3(signature = (code, scope_bson = None))]
    pub fn new(py: Python<'_>, code: String, scope_bson: Option<Vec<u8>>) -> PyResult<Self> {
        let validated_scope = match scope_bson {
            Some(bytes) => {
                let raw_buf = bson::RawDocumentBuf::from_bytes(bytes).map_err(|e| {
                    MongoError::data(format!("invalid BSON scope document: {e}")).to_py_err(py)
                })?;
                for entry in raw_buf.iter() {
                    entry.map_err(|e| {
                        MongoError::data(format!("corrupt BSON scope document: {e}")).to_py_err(py)
                    })?;
                }
                Some(raw_buf.into_bytes())
            }
            None => None,
        };
        Ok(Self {
            code,
            scope_bson: validated_scope,
        })
    }

    #[getter]
    pub fn code(&self) -> &str {
        &self.code
    }

    #[getter]
    pub fn has_scope(&self) -> bool {
        self.scope_bson.is_some()
    }

    pub fn __repr__(&self) -> String {
        if self.scope_bson.is_some() {
            format!("BsonJavaScript({:?}, has_scope=True)", self.code)
        } else {
            format!("BsonJavaScript({:?})", self.code)
        }
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| {
            self.code == o.code && self.scope_bson == o.scope_bson
        })
    }
}

/// Immutable BSON symbol wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BsonSymbol {
    value: String,
}

impl BsonSymbol {
    pub(crate) fn value_str(&self) -> &str {
        &self.value
    }
}

#[pymethods]
impl BsonSymbol {
    #[new]
    pub fn new(value: String) -> Self {
        Self { value }
    }

    #[getter]
    pub fn value(&self) -> &str {
        &self.value
    }

    pub fn __str__(&self) -> &str {
        &self.value
    }

    pub fn __repr__(&self) -> String {
        format!("BsonSymbol({:?})", self.value)
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| self.value == o.value)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x0E, &self.value)
    }
}

/// Immutable BSON MinKey sentinel wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MinKey;

#[pymethods]
impl MinKey {
    #[new]
    pub fn new() -> Self {
        Self
    }

    pub fn __repr__(&self) -> &'static str {
        "MinKey()"
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |_| true)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0xFF, &0u8)
    }
}

/// Immutable BSON MaxKey sentinel wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MaxKey;

#[pymethods]
impl MaxKey {
    #[new]
    pub fn new() -> Self {
        Self
    }

    pub fn __repr__(&self) -> &'static str {
        "MaxKey()"
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |_| true)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x7F, &0u8)
    }
}

/// Immutable BSON Undefined sentinel wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BsonUndefined;

#[pymethods]
impl BsonUndefined {
    #[new]
    pub fn new() -> Self {
        Self
    }

    pub fn __repr__(&self) -> &'static str {
        "BsonUndefined()"
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |_| true)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x06, &0u8)
    }
}

/// Register the eight BSON marker and auxiliary wrapper classes on `vertebra.db.adapters.mongodb._native`.
pub fn register_bson_markers(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<BsonBinary>()?;
    m.add_class::<BsonTimestamp>()?;
    m.add_class::<BsonRegex>()?;
    m.add_class::<BsonJavaScript>()?;
    m.add_class::<BsonSymbol>()?;
    m.add_class::<MinKey>()?;
    m.add_class::<MaxKey>()?;
    m.add_class::<BsonUndefined>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_db::py_errors::resolve_db_exceptions;

    #[test]
    fn test_binary_subtypes_and_len() {
        Python::attach(|py| {
            for subtype in [0u8, 4u8, 128u8] {
                let bin = BsonBinary::new(vec![1, 2, 3, 4], subtype);
                assert_eq!(bin.subtype(), subtype);
                assert_eq!(bin.__len__(), 4);
                assert_eq!(bin.data(py).as_bytes(), &[1, 2, 3, 4]);
                assert_eq!(bin.__bytes__(py).as_bytes(), &[1, 2, 3, 4]);
            }
            let a = Py::new(py, BsonBinary::new(vec![9, 8], 4))
                .unwrap()
                .into_bound(py);
            let b = Py::new(py, BsonBinary::new(vec![9, 8], 4))
                .unwrap()
                .into_bound(py);
            let c = Py::new(py, BsonBinary::new(vec![9, 8], 0))
                .unwrap()
                .into_bound(py);
            assert!(a.eq(&b).unwrap());
            assert_eq!(a.hash().unwrap(), b.hash().unwrap());
            assert!(a.ne(&c).unwrap());
        });
    }

    #[test]
    fn test_timestamp_regex_symbol_equality_and_hash() {
        Python::attach(|py| {
            let t1 = Py::new(py, BsonTimestamp::new(100, 2))
                .unwrap()
                .into_bound(py);
            let t2 = Py::new(py, BsonTimestamp::new(100, 2))
                .unwrap()
                .into_bound(py);
            let t3 = Py::new(py, BsonTimestamp::new(100, 3))
                .unwrap()
                .into_bound(py);
            assert!(t1.eq(&t2).unwrap());
            assert_eq!(t1.hash().unwrap(), t2.hash().unwrap());
            assert!(t1.ne(&t3).unwrap());

            let r1 = Py::new(
                py,
                BsonRegex::new(py, "^abc".to_string(), "mi".to_string()).unwrap(),
            )
            .unwrap()
            .into_bound(py);
            let r2 = Py::new(
                py,
                BsonRegex::new(py, "^abc".to_string(), "im".to_string()).unwrap(),
            )
            .unwrap()
            .into_bound(py);
            assert_eq!(r1.borrow().options(), "im");
            assert!(r1.eq(&r2).unwrap());
            assert_eq!(r1.hash().unwrap(), r2.hash().unwrap());

            let s1 = Py::new(py, BsonSymbol::new("sym".to_string()))
                .unwrap()
                .into_bound(py);
            let s2 = Py::new(py, BsonSymbol::new("sym".to_string()))
                .unwrap()
                .into_bound(py);
            assert!(s1.eq(&s2).unwrap());
            assert_eq!(s1.hash().unwrap(), s2.hash().unwrap());
            assert_eq!(s1.borrow().__str__(), "sym");
        });
    }

    #[test]
    fn test_javascript_scope_validation() {
        Python::attach(|py| {
            let no_scope = BsonJavaScript::new(py, "function() {}".to_string(), None)
                .expect("js without scope");
            assert!(!no_scope.has_scope());
            assert!(no_scope.scope_bytes().is_none());

            let valid_scope = b"\x05\x00\x00\x00\x00".to_vec();
            let with_scope = BsonJavaScript::new(
                py,
                "function() { return x; }".to_string(),
                Some(valid_scope.clone()),
            )
            .expect("js with valid scope");
            assert!(with_scope.has_scope());
            assert_eq!(with_scope.scope_bytes(), Some(valid_scope.as_slice()));

            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let err = BsonJavaScript::new(py, "code".to_string(), Some(vec![0x10, 0x00]))
                .expect_err("truncated scope must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
        });
    }

    #[test]
    fn test_marker_equality() {
        Python::attach(|py| {
            let min1 = Py::new(py, MinKey::new()).unwrap().into_bound(py);
            let min2 = Py::new(py, MinKey::new()).unwrap().into_bound(py);
            let max1 = Py::new(py, MaxKey::new()).unwrap().into_bound(py);
            let max2 = Py::new(py, MaxKey::new()).unwrap().into_bound(py);
            let undef1 = Py::new(py, BsonUndefined::new()).unwrap().into_bound(py);
            let undef2 = Py::new(py, BsonUndefined::new()).unwrap().into_bound(py);

            assert!(min1.eq(&min2).unwrap());
            assert_eq!(min1.hash().unwrap(), min2.hash().unwrap());
            assert!(min1.ne(&max1).unwrap());
            assert!(!min1.eq(&max1).unwrap());
            assert!(max1.eq(&max2).unwrap());
            assert_eq!(max1.hash().unwrap(), max2.hash().unwrap());
            assert!(undef1.eq(&undef2).unwrap());
            assert_eq!(undef1.hash().unwrap(), undef2.hash().unwrap());
            assert!(undef1.ne(&min1).unwrap());
        });
    }
}
