//! Frozen free-threaded PyO3 wrappers for BSON scalar types (`ObjectId`, `Decimal128`, `Int64`, `Int32`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use pyo3::basic::CompareOp;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyBytes, PyType};

use crate::error::MongoError;

static DECIMAL_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();

pub(crate) fn decimal_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = DECIMAL_TYPE.get_or_try_init(py, || {
        let dec_mod = py.import("decimal")?;
        let cls = dec_mod.getattr("Decimal")?.cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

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

/// Immutable BSON 12-byte ObjectId wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectId {
    inner: bson::oid::ObjectId,
}

impl ObjectId {
    pub(crate) const fn from_inner(inner: bson::oid::ObjectId) -> Self {
        Self { inner }
    }

    pub(crate) const fn inner(&self) -> bson::oid::ObjectId {
        self.inner
    }
}

#[pymethods]
impl ObjectId {
    #[new]
    #[pyo3(signature = (value = None))]
    pub fn new(py: Python<'_>, value: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let Some(val) = value else {
            return Ok(Self {
                inner: bson::oid::ObjectId::new(),
            });
        };
        if let Ok(existing) = val.extract::<PyRef<'_, Self>>() {
            return Ok(Self {
                inner: existing.inner,
            });
        }
        if let Ok(hex_str) = val.extract::<&str>() {
            let inner = bson::oid::ObjectId::parse_str(hex_str).map_err(|e| {
                MongoError::data(format!("invalid ObjectId hex: {e}")).to_py_err(py)
            })?;
            return Ok(Self { inner });
        }
        if let Ok(raw_bytes) = val.extract::<&[u8]>() {
            let arr: [u8; 12] = raw_bytes.try_into().map_err(|_| {
                MongoError::data(format!(
                    "ObjectId bytes must have length 12, got {}",
                    raw_bytes.len()
                ))
                .to_py_err(py)
            })?;
            return Ok(Self {
                inner: bson::oid::ObjectId::from_bytes(arr),
            });
        }
        Err(
            MongoError::data("ObjectId expects None, 24-char hex str, or 12-byte bytes")
                .to_py_err(py),
        )
    }

    #[getter]
    pub fn hex(&self) -> String {
        self.inner.to_hex()
    }

    #[getter]
    pub fn binary<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.bytes())
    }

    /// Return the 4-byte Unix timestamp in seconds embedded in the ObjectId.
    pub fn generation_timestamp(&self) -> i64 {
        let bytes = self.inner.bytes();
        i64::from(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub fn __str__(&self) -> String {
        self.inner.to_hex()
    }

    pub fn __repr__(&self) -> String {
        format!("ObjectId('{}')", self.inner.to_hex())
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| self.inner == o.inner)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x07, &self.inner.bytes())
    }
}

/// Immutable BSON IEEE 754-2008 128-bit decimal floating-point wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decimal128 {
    inner: bson::Decimal128,
}

impl Decimal128 {
    pub(crate) const fn from_inner(inner: bson::Decimal128) -> Self {
        Self { inner }
    }

    pub(crate) const fn inner(&self) -> bson::Decimal128 {
        self.inner
    }
}

#[pymethods]
impl Decimal128 {
    #[new]
    pub fn new(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(existing) = value.extract::<PyRef<'_, Self>>() {
            return Ok(Self {
                inner: existing.inner,
            });
        }
        if let Ok(text) = value.extract::<&str>() {
            let inner = bson::Decimal128::from_str(text).map_err(|e| {
                MongoError::data(format!("invalid Decimal128 string: {e}")).to_py_err(py)
            })?;
            return Ok(Self { inner });
        }
        if let Ok(raw_bytes) = value.extract::<&[u8]>() {
            let arr: [u8; 16] = raw_bytes.try_into().map_err(|_| {
                MongoError::data(format!(
                    "Decimal128 bytes must have length 16, got {}",
                    raw_bytes.len()
                ))
                .to_py_err(py)
            })?;
            return Ok(Self {
                inner: bson::Decimal128::from_bytes(arr),
            });
        }
        let dec_cls = decimal_type(py)?;
        if value.is_instance(dec_cls)? {
            let text_obj = value.str()?;
            let text = text_obj.to_str()?;
            let inner = bson::Decimal128::from_str(text).map_err(|e| {
                MongoError::data(format!("invalid Decimal128 value: {e}")).to_py_err(py)
            })?;
            return Ok(Self { inner });
        }
        Err(
            MongoError::data("Decimal128 expects str, decimal.Decimal, or 16-byte bytes")
                .to_py_err(py),
        )
    }

    #[getter]
    pub fn bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.bytes())
    }

    /// Convert to a Python `decimal.Decimal` preserving string representation and scale.
    pub fn to_decimal<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let dec_cls = decimal_type(py)?;
        dec_cls.call1((self.inner.to_string(),))
    }

    pub fn __str__(&self) -> String {
        self.inner.to_string()
    }

    pub fn __repr__(&self) -> String {
        format!("Decimal128('{}')", self.inner)
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| self.inner == o.inner)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x13, &self.inner.bytes())
    }
}

/// Immutable BSON 64-bit signed integer wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Int64 {
    inner: i64,
}

impl Int64 {
    pub(crate) const fn from_inner(inner: i64) -> Self {
        Self { inner }
    }

    pub(crate) const fn inner(&self) -> i64 {
        self.inner
    }
}

#[pymethods]
impl Int64 {
    #[new]
    pub fn new(value: i64) -> Self {
        Self { inner: value }
    }

    #[getter]
    pub fn value(&self) -> i64 {
        self.inner
    }

    pub fn __int__(&self) -> i64 {
        self.inner
    }

    pub fn __str__(&self) -> String {
        self.inner.to_string()
    }

    pub fn __repr__(&self) -> String {
        format!("Int64({})", self.inner)
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| self.inner == o.inner)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x12, &self.inner)
    }
}

/// Immutable BSON 32-bit signed integer wrapper.
#[pyclass(
    module = "vertebra.db.adapters.mongodb._native",
    frozen,
    immutable_type
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Int32 {
    inner: i32,
}

impl Int32 {
    pub(crate) const fn from_inner(inner: i32) -> Self {
        Self { inner }
    }

    pub(crate) const fn inner(&self) -> i32 {
        self.inner
    }
}

#[pymethods]
impl Int32 {
    #[new]
    pub fn new(value: i32) -> Self {
        Self { inner: value }
    }

    #[getter]
    pub fn value(&self) -> i32 {
        self.inner
    }

    pub fn __int__(&self) -> i32 {
        self.inner
    }

    pub fn __str__(&self) -> String {
        self.inner.to_string()
    }

    pub fn __repr__(&self) -> String {
        format!("Int32({})", self.inner)
    }

    pub fn __richcmp__(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        op: CompareOp,
    ) -> Py<PyAny> {
        eq_only_richcmp::<Self>(py, op, other, |o| self.inner == o.inner)
    }

    pub fn __hash__(&self) -> isize {
        hash_with_tag(0x10, &self.inner)
    }
}

/// Register the four BSON scalar wrapper classes on `vertebra.db.adapters.mongodb._native`.
pub fn register_bson_types(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<ObjectId>()?;
    m.add_class::<Decimal128>()?;
    m.add_class::<Int64>()?;
    m.add_class::<Int32>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::PyString;
    use vertebra_db::py_errors::resolve_db_exceptions;

    #[test]
    fn test_object_id_generation_hex_bytes_and_invalid() {
        Python::attach(|py| {
            let generated = ObjectId::new(py, None).expect("generate ObjectId");
            assert_eq!(generated.hex().len(), 24);
            assert!(generated.generation_timestamp() > 1_500_000_000);

            let hex_val = PyString::new(py, &generated.hex());
            let from_hex = ObjectId::new(py, Some(hex_val.as_any())).expect("parse hex");
            assert_eq!(from_hex.inner(), generated.inner());

            let raw = generated.binary(py);
            assert_eq!(raw.as_bytes().len(), 12);
            let from_bytes = ObjectId::new(py, Some(raw.as_any())).expect("parse bytes");
            assert_eq!(from_bytes.inner(), generated.inner());

            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let bad_hex = PyString::new(py, "not-a-valid-objectid");
            let err = ObjectId::new(py, Some(bad_hex.as_any())).expect_err("bad hex must fail");
            assert!(err.is_instance(py, types.data.bind(py)));

            let short_bytes = PyBytes::new(py, &[1u8; 11]);
            let err =
                ObjectId::new(py, Some(short_bytes.as_any())).expect_err("11 bytes must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
        });
    }

    #[test]
    fn test_decimal128_roundtrip_and_to_decimal() {
        Python::attach(|py| {
            let input = PyString::new(py, "123.4500");
            let d1 = Decimal128::new(py, input.as_any()).expect("parse decimal str");
            assert_eq!(d1.__str__(), "123.4500");

            let raw = d1.bytes(py);
            assert_eq!(raw.as_bytes().len(), 16);
            let d2 = Decimal128::new(py, raw.as_any()).expect("parse 16 bytes");
            assert_eq!(d1.inner(), d2.inner());
            assert_eq!(d1.__hash__(), d2.__hash__());

            let py_dec = d1.to_decimal(py).expect("to_decimal");
            assert_eq!(py_dec.str().unwrap().to_str().unwrap(), "123.4500");
            let d3 = Decimal128::new(py, &py_dec).expect("from python Decimal");
            assert_eq!(d1.inner(), d3.inner());

            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let short = PyBytes::new(py, &[0u8; 15]);
            let err = Decimal128::new(py, short.as_any()).expect_err("15 bytes must fail");
            assert!(err.is_instance(py, types.data.bind(py)));

            let bad_str = PyString::new(py, "not-a-decimal");
            let err = Decimal128::new(py, bad_str.as_any()).expect_err("bad str must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
        });
    }

    #[test]
    fn test_int32_int64_type_distinction_and_hash() {
        Python::attach(|py| {
            let i32_a = Py::new(py, Int32::new(42)).unwrap().into_bound(py);
            let i32_b = Py::new(py, Int32::new(42)).unwrap().into_bound(py);
            let i64_a = Py::new(py, Int64::new(42)).unwrap().into_bound(py);
            let i64_b = Py::new(py, Int64::new(42)).unwrap().into_bound(py);

            assert!(i32_a.eq(&i32_b).unwrap());
            assert!(!i32_a.ne(&i32_b).unwrap());
            assert!(i64_a.eq(&i64_b).unwrap());
            assert!(!i32_a.eq(&i64_a).unwrap());
            assert!(i32_a.ne(&i64_a).unwrap());
            assert_eq!(i32_a.hash().unwrap(), i32_b.hash().unwrap());
            assert_eq!(i64_a.hash().unwrap(), i64_b.hash().unwrap());
            assert_eq!(i32_a.borrow().__int__(), 42);
            assert_eq!(i64_a.borrow().__int__(), 42);
        });
    }
}
