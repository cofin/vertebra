//! Python-to-BSON direct raw buffer encoding, tree-walk `bson_size`, and `$type` alias lookup.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::str::FromStr;

use chrono::NaiveDate;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDateAccess, PyDateTime, PyDict, PyFloat, PyInt, PyList,
    PyString, PyTimeAccess, PyTuple, PyType, PyTzInfo, PyTzInfoAccess,
};

use crate::bson_markers::{
    BsonBinary, BsonJavaScript, BsonRegex, BsonSymbol, BsonTimestamp, BsonUndefined, MaxKey, MinKey,
};
use crate::bson_types::{Decimal128, Int32, Int64, ObjectId, decimal_type};
use crate::error::MongoError;

/// Maximum BSON document wire size enforced by MongoDB (16 MiB).
pub const MAX_BSON_OBJECT_SIZE: usize = 16 * 1024 * 1024;

/// Maximum nesting depth for embedded documents and arrays.
pub const MAX_BSON_NESTING_DEPTH: usize = 128;

static UUID_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static RE_PATTERN_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static MAPPING_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();

pub(crate) fn uuid_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = UUID_TYPE.get_or_try_init(py, || {
        let cls = py.import("uuid")?.getattr("UUID")?.cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

fn re_pattern_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = RE_PATTERN_TYPE.get_or_try_init(py, || {
        let cls = py.import("re")?.getattr("Pattern")?.cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

fn mapping_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = MAPPING_TYPE.get_or_try_init(py, || {
        let cls = py
            .import("collections.abc")?
            .getattr("Mapping")?
            .cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

fn is_mapping(obj: &Bound<'_, PyAny>) -> Result<bool, MongoError> {
    if obj.is_instance_of::<PyDict>() {
        return Ok(true);
    }
    let mapping_cls = mapping_type(obj.py()).map_err(|e| MongoError::data(e.to_string()))?;
    obj.is_instance(mapping_cls)
        .map_err(|e| MongoError::data(e.to_string()))
}

fn extract_key_str<'a>(key: &'a Bound<'_, PyAny>) -> Result<&'a str, MongoError> {
    let py_str = key
        .cast::<PyString>()
        .map_err(|_| MongoError::data("BSON document keys must be str"))?;
    let s = py_str
        .to_str()
        .map_err(|e| MongoError::data(format!("BSON key is not valid UTF-8: {e}")))?;
    if s.contains('\0') {
        return Err(MongoError::data(
            "BSON document key must not contain NUL bytes",
        ));
    }
    Ok(s)
}

fn py_datetime_to_bson(dt: &Bound<'_, PyDateTime>) -> Result<bson::DateTime, MongoError> {
    let py = dt.py();
    let utc_dt = if let Some(tz) = dt.get_tzinfo() {
        let utc = PyTzInfo::utc(py).map_err(|e| MongoError::data(e.to_string()))?;
        if tz.is(utc) {
            dt.clone()
        } else {
            dt.call_method1(intern!(py, "astimezone"), (utc,))
                .and_then(|obj| obj.cast_into::<PyDateTime>().map_err(PyErr::from))
                .map_err(|e| MongoError::data(format!("failed to convert datetime to UTC: {e}")))?
        }
    } else {
        dt.clone()
    };

    let naive = NaiveDate::from_ymd_opt(
        utc_dt.get_year(),
        u32::from(utc_dt.get_month()),
        u32::from(utc_dt.get_day()),
    )
    .and_then(|d| {
        d.and_hms_micro_opt(
            u32::from(utc_dt.get_hour()),
            u32::from(utc_dt.get_minute()),
            u32::from(utc_dt.get_second()),
            utc_dt.get_microsecond(),
        )
    })
    .ok_or_else(|| MongoError::data("datetime out of representable range"))?;
    Ok(bson::DateTime::from_millis(
        naive.and_utc().timestamp_millis(),
    ))
}

fn with_re_pattern_parts<R>(
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&str, &str) -> Result<R, MongoError>,
) -> Result<R, MongoError> {
    let py = obj.py();
    let pat_obj = obj
        .getattr(intern!(py, "pattern"))
        .map_err(|e| MongoError::data(format!("failed to read re.Pattern.pattern: {e}")))?;
    let pat_py = pat_obj
        .cast::<PyString>()
        .map_err(|_| MongoError::data("BSON regex requires str re.Pattern, not bytes"))?;
    let pattern = pat_py
        .to_str()
        .map_err(|e| MongoError::data(format!("invalid UTF-8 regex pattern: {e}")))?;
    if pattern.contains('\0') {
        return Err(MongoError::data(
            "BSON regex pattern must not contain NUL bytes",
        ));
    }
    let flags: u32 = obj
        .getattr(intern!(py, "flags"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("failed to read re.Pattern.flags: {e}")))?;
    let mut opt_buf = [0u8; 6];
    let mut opt_len = 0usize;
    for (mask, ch) in [
        (2u32, b'i'),
        (4, b'l'),
        (8, b'm'),
        (16, b's'),
        (32, b'u'),
        (64, b'x'),
    ] {
        if flags & mask != 0 {
            opt_buf[opt_len] = ch;
            opt_len += 1;
        }
    }
    let options = std::str::from_utf8(&opt_buf[..opt_len])
        .map_err(|e| MongoError::data(format!("invalid UTF-8 regex options: {e}")))?;
    f(pattern, options)
}

fn with_uuid_bytes<R>(
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> Result<R, MongoError>,
) -> Result<R, MongoError> {
    let py = obj.py();
    let bytes_obj = obj
        .getattr(intern!(py, "bytes"))
        .map_err(|e| MongoError::data(format!("failed to read UUID.bytes: {e}")))?;
    if let Ok(py_bytes) = bytes_obj.cast::<PyBytes>() {
        return f(py_bytes.as_bytes());
    }
    let raw_bytes: Vec<u8> = bytes_obj
        .extract()
        .map_err(|e| MongoError::data(format!("failed to read UUID.bytes: {e}")))?;
    f(&raw_bytes)
}

pub(crate) fn check_depth(depth: usize) -> Result<(), MongoError> {
    if depth > MAX_BSON_NESTING_DEPTH {
        return Err(MongoError::data(format!(
            "BSON nesting depth exceeds maximum of {MAX_BSON_NESTING_DEPTH}"
        )));
    }
    Ok(())
}

/// Check scopes before materializing them or passing the raw bytes to Python.
pub(crate) fn validate_raw_depth(
    value: bson::RawBsonRef<'_>,
    depth: usize,
) -> Result<(), MongoError> {
    check_depth(depth)?;
    match value {
        bson::RawBsonRef::Document(doc) => {
            for entry in doc {
                let (_, value) = entry.map_err(MongoError::from)?;
                validate_raw_depth(value, depth + 1)?;
            }
        }
        bson::RawBsonRef::Array(array) => {
            for entry in array {
                validate_raw_depth(entry.map_err(MongoError::from)?, depth + 1)?;
            }
        }
        bson::RawBsonRef::JavaScriptCodeWithScope(js) => {
            validate_raw_depth(bson::RawBsonRef::Document(js.scope), depth + 1)?;
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn checked_scope(bytes: &[u8], depth: usize) -> Result<&bson::RawDocument, MongoError> {
    let scope = bson::RawDocument::from_bytes(bytes).map_err(MongoError::from)?;
    validate_raw_depth(bson::RawBsonRef::Document(scope), depth)?;
    Ok(scope)
}

fn checked_add_size(a: usize, b: usize) -> Result<usize, MongoError> {
    let sum = a
        .checked_add(b)
        .ok_or_else(|| MongoError::data("BSON size calculation overflowed"))?;
    if sum > MAX_BSON_OBJECT_SIZE {
        return Err(MongoError::data(format!(
            "BSON document exceeds maximum size of {MAX_BSON_OBJECT_SIZE} bytes"
        )));
    }
    Ok(sum)
}

fn decimal_digits(index: usize) -> usize {
    if index < 10 {
        1
    } else if index < 100 {
        2
    } else {
        (index.ilog10() as usize) + 1
    }
}

fn format_usize_key(mut n: usize, buf: &mut [u8; 20]) -> &[u8] {
    let mut pos = buf.len();
    if n == 0 {
        pos -= 1;
        buf[pos] = b'0';
    } else {
        while n > 0 {
            pos -= 1;
            buf[pos] = b'0' + (n % 10) as u8;
            n /= 10;
        }
    }
    &buf[pos..]
}

fn for_each_mapping_entry<F>(obj: &Bound<'_, PyAny>, mut f: F) -> Result<(), MongoError>
where
    F: FnMut(&str, &Bound<'_, PyAny>) -> Result<(), MongoError>,
{
    if let Ok(dict) = obj.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            f(extract_key_str(&k)?, &v)?;
        }
        return Ok(());
    }
    if is_mapping(obj)? {
        let py = obj.py();
        let items = obj
            .call_method0(intern!(py, "items"))
            .map_err(|e| MongoError::data(format!("failed to iterate mapping items: {e}")))?;
        let iter = items
            .try_iter()
            .map_err(|e| MongoError::data(format!("mapping items() is not iterable: {e}")))?;
        let mut seen = HashSet::new();
        for pair_res in iter {
            let pair = pair_res.map_err(|e| MongoError::data(e.to_string()))?;
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair
                .extract()
                .map_err(|e| MongoError::data(format!("invalid mapping item pair: {e}")))?;
            let key = extract_key_str(&k)?;
            if !seen.insert(key.to_string()) {
                return Err(MongoError::data(format!(
                    "BSON document contains duplicate key: {key:?}"
                )));
            }
            f(key, &v)?;
        }
        return Ok(());
    }
    Err(MongoError::data("BSON document must be a mapping"))
}

enum BsonScalar {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Double(f64),
    ObjectId(bson::oid::ObjectId),
    Decimal128(bson::Decimal128),
    Timestamp(bson::Timestamp),
    DateTime(bson::DateTime),
    MinKey,
    MaxKey,
    Undefined,
}

impl BsonScalar {
    const fn wire_len(&self) -> usize {
        match self {
            Self::Null | Self::MinKey | Self::MaxKey | Self::Undefined => 0,
            Self::Bool(_) => 1,
            Self::Int32(_) => 4,
            Self::Int64(_) | Self::Double(_) | Self::Timestamp(_) | Self::DateTime(_) => 8,
            Self::ObjectId(_) => 12,
            Self::Decimal128(_) => 16,
        }
    }
}

#[derive(Clone, Copy)]
enum BsonStrKind {
    String,
    JavaScript,
    Symbol,
}

impl BsonStrKind {
    const fn tag(self) -> u8 {
        match self {
            Self::String => 0x02,
            Self::JavaScript => 0x0D,
            Self::Symbol => 0x0E,
        }
    }
}

trait PyBsonSink: Sized {
    type Out;

    fn write_scalar(self, scalar: BsonScalar) -> Result<Self::Out, MongoError>;
    fn write_str(self, kind: BsonStrKind, s: &str) -> Result<Self::Out, MongoError>;
    fn write_binary(self, subtype: u8, bytes: &[u8]) -> Result<Self::Out, MongoError>;
    fn write_bytearray(self, ba: &Bound<'_, PyByteArray>) -> Result<Self::Out, MongoError>;
    fn write_uuid(self, obj: &Bound<'_, PyAny>, is_exact: bool) -> Result<Self::Out, MongoError>;
    fn write_regex(self, pattern: &str, options: &str) -> Result<Self::Out, MongoError>;
    fn write_js_scope(
        self,
        code: &str,
        scope_bytes: &[u8],
        depth: usize,
    ) -> Result<Self::Out, MongoError>;
    fn write_document(self, obj: &Bound<'_, PyAny>, depth: usize) -> Result<Self::Out, MongoError>;
    fn write_array<'py, I>(self, iter: I, depth: usize) -> Result<Self::Out, MongoError>
    where
        I: Iterator<Item = Bound<'py, PyAny>>;
}

fn visit_py_value<S: PyBsonSink>(
    obj: &Bound<'_, PyAny>,
    depth: usize,
    sink: S,
) -> Result<S::Out, MongoError> {
    check_depth(depth)?;

    if obj.is_none() {
        return sink.write_scalar(BsonScalar::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        let b = obj
            .extract::<bool>()
            .map_err(|e| MongoError::data(e.to_string()))?;
        return sink.write_scalar(BsonScalar::Bool(b));
    }
    if obj.is_instance_of::<PyInt>() {
        let val = obj
            .extract::<i64>()
            .map_err(|_| MongoError::data("integer exceeds 64-bit signed BSON integer range"))?;
        return match i32::try_from(val) {
            Ok(i) => sink.write_scalar(BsonScalar::Int32(i)),
            Err(_) => sink.write_scalar(BsonScalar::Int64(val)),
        };
    }
    if obj.is_instance_of::<PyFloat>() {
        let f = obj
            .extract::<f64>()
            .map_err(|e| MongoError::data(e.to_string()))?;
        return sink.write_scalar(BsonScalar::Double(f));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s
            .to_str()
            .map_err(|e| MongoError::data(format!("string is not valid UTF-8: {e}")))?;
        return sink.write_str(BsonStrKind::String, text);
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return sink.write_binary(0, b.as_bytes());
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        return sink.write_bytearray(ba);
    }
    if obj.is_instance_of::<PyDict>() {
        return sink.write_document(obj, depth);
    }
    if let Ok(list) = obj.cast::<PyList>() {
        return sink.write_array(list.iter(), depth);
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        return sink.write_array(tuple.iter(), depth);
    }

    let sink = match visit_extended_py_value(obj, depth, sink)? {
        ControlFlow::Break(out) => return Ok(out),
        ControlFlow::Continue(sink) => sink,
    };

    if is_mapping(obj)? {
        return sink.write_document(obj, depth);
    }

    let type_name = obj
        .get_type()
        .name()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| "<unknown>".to_string());
    Err(MongoError::data(format!(
        "unsupported BSON value type: {type_name}"
    )))
}

// Keep extended scalar-conversion temporaries out of the recursive `visit_py_value` frame
// so 128-deep nested custom mappings do not multiply stack usage.
#[inline(never)]
fn visit_extended_py_value<S: PyBsonSink>(
    obj: &Bound<'_, PyAny>,
    depth: usize,
    sink: S,
) -> Result<ControlFlow<S::Out, S>, MongoError> {
    if let Ok(oid) = obj.extract::<PyRef<'_, ObjectId>>() {
        return sink
            .write_scalar(BsonScalar::ObjectId(oid.inner()))
            .map(ControlFlow::Break);
    }
    if let Ok(dec) = obj.extract::<PyRef<'_, Decimal128>>() {
        return sink
            .write_scalar(BsonScalar::Decimal128(dec.inner()))
            .map(ControlFlow::Break);
    }
    if let Ok(i) = obj.extract::<PyRef<'_, Int64>>() {
        return sink
            .write_scalar(BsonScalar::Int64(i.inner()))
            .map(ControlFlow::Break);
    }
    if let Ok(i) = obj.extract::<PyRef<'_, Int32>>() {
        return sink
            .write_scalar(BsonScalar::Int32(i.inner()))
            .map(ControlFlow::Break);
    }
    if let Ok(bin) = obj.extract::<PyRef<'_, BsonBinary>>() {
        return sink
            .write_binary(bin.subtype_byte(), bin.data_bytes())
            .map(ControlFlow::Break);
    }
    if let Ok(ts) = obj.extract::<PyRef<'_, BsonTimestamp>>() {
        return sink
            .write_scalar(BsonScalar::Timestamp(ts.inner()))
            .map(ControlFlow::Break);
    }
    if let Ok(re) = obj.extract::<PyRef<'_, BsonRegex>>() {
        return sink
            .write_regex(re.pattern_str(), re.options_str())
            .map(ControlFlow::Break);
    }
    if let Ok(js) = obj.extract::<PyRef<'_, BsonJavaScript>>() {
        return match js.scope_bytes() {
            Some(scope_bytes) => sink.write_js_scope(js.code_str(), scope_bytes, depth),
            None => sink.write_str(BsonStrKind::JavaScript, js.code_str()),
        }
        .map(ControlFlow::Break);
    }
    if let Ok(sym) = obj.extract::<PyRef<'_, BsonSymbol>>() {
        return sink
            .write_str(BsonStrKind::Symbol, sym.value_str())
            .map(ControlFlow::Break);
    }
    if obj.is_instance_of::<MinKey>() {
        return sink
            .write_scalar(BsonScalar::MinKey)
            .map(ControlFlow::Break);
    }
    if obj.is_instance_of::<MaxKey>() {
        return sink
            .write_scalar(BsonScalar::MaxKey)
            .map(ControlFlow::Break);
    }
    if obj.is_instance_of::<BsonUndefined>() {
        return sink
            .write_scalar(BsonScalar::Undefined)
            .map(ControlFlow::Break);
    }
    if let Ok(dt) = obj.cast::<PyDateTime>() {
        return sink
            .write_scalar(BsonScalar::DateTime(py_datetime_to_bson(dt)?))
            .map(ControlFlow::Break);
    }

    let py = obj.py();
    let uuid_cls = uuid_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(uuid_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let is_exact = obj.get_type().is(uuid_cls);
        return sink.write_uuid(obj, is_exact).map(ControlFlow::Break);
    }

    let dec_cls = decimal_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(dec_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let text_obj = obj.str().map_err(|e| MongoError::data(e.to_string()))?;
        let text = text_obj
            .to_str()
            .map_err(|e| MongoError::data(e.to_string()))?;
        let dec128 = bson::Decimal128::from_str(text)
            .map_err(|e| MongoError::data(format!("invalid Decimal128 value: {e}")))?;
        return sink
            .write_scalar(BsonScalar::Decimal128(dec128))
            .map(ControlFlow::Break);
    }

    let pat_cls = re_pattern_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(pat_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        return with_re_pattern_parts(obj, |pattern, options| sink.write_regex(pattern, options))
            .map(ControlFlow::Break);
    }

    Ok(ControlFlow::Continue(sink))
}

fn check_buf_capacity(buf: &[u8], add: usize) -> Result<(), MongoError> {
    checked_add_size(buf.len(), add)?;
    Ok(())
}

fn write_elem_header(buf: &mut Vec<u8>, tag: u8, key: &[u8]) {
    buf.push(tag);
    buf.extend_from_slice(key);
    buf.push(0);
}

fn write_raw_document(
    buf: &mut Vec<u8>,
    obj: &Bound<'_, PyAny>,
    depth: usize,
) -> Result<(), MongoError> {
    check_depth(depth)?;
    let doc_start = buf.len();
    check_buf_capacity(buf, 5)?;
    buf.extend_from_slice(&[0u8; 4]);
    for_each_mapping_entry(obj, |key, val| {
        visit_py_value(
            val,
            depth + 1,
            RawElemSink {
                buf,
                key: key.as_bytes(),
            },
        )
    })?;
    check_buf_capacity(buf, 1)?;
    buf.push(0);
    let doc_len = buf.len() - doc_start;
    buf[doc_start..doc_start + 4].copy_from_slice(&(doc_len as i32).to_le_bytes());
    Ok(())
}

struct RawElemSink<'a> {
    buf: &'a mut Vec<u8>,
    key: &'a [u8],
}

impl RawElemSink<'_> {
    fn write_fixed(self, tag: u8, payload: &[u8]) -> Result<(), MongoError> {
        let header = checked_add_size(self.key.len(), 2)?;
        check_buf_capacity(self.buf, checked_add_size(header, payload.len())?)?;
        write_elem_header(self.buf, tag, self.key);
        self.buf.extend_from_slice(payload);
        Ok(())
    }
}

impl PyBsonSink for RawElemSink<'_> {
    type Out = ();

    fn write_scalar(self, scalar: BsonScalar) -> Result<(), MongoError> {
        match scalar {
            BsonScalar::Null => self.write_fixed(0x0A, &[]),
            BsonScalar::Bool(b) => self.write_fixed(0x08, &[u8::from(b)]),
            BsonScalar::Int32(i) => self.write_fixed(0x10, &i.to_le_bytes()),
            BsonScalar::Int64(i) => self.write_fixed(0x12, &i.to_le_bytes()),
            BsonScalar::Double(f) => self.write_fixed(0x01, &f.to_le_bytes()),
            BsonScalar::ObjectId(oid) => self.write_fixed(0x07, &oid.bytes()),
            BsonScalar::Decimal128(dec) => self.write_fixed(0x13, &dec.bytes()),
            BsonScalar::Timestamp(ts) => {
                let mut bytes = [0u8; 8];
                bytes[..4].copy_from_slice(&ts.increment.to_le_bytes());
                bytes[4..].copy_from_slice(&ts.time.to_le_bytes());
                self.write_fixed(0x11, &bytes)
            }
            BsonScalar::DateTime(dt) => {
                self.write_fixed(0x09, &dt.timestamp_millis().to_le_bytes())
            }
            BsonScalar::MinKey => self.write_fixed(0xFF, &[]),
            BsonScalar::MaxKey => self.write_fixed(0x7F, &[]),
            BsonScalar::Undefined => self.write_fixed(0x06, &[]),
        }
    }

    fn write_str(self, kind: BsonStrKind, s: &str) -> Result<(), MongoError> {
        let str_len = checked_add_size(s.len(), 1)?;
        let header = checked_add_size(self.key.len(), 6)?;
        check_buf_capacity(self.buf, checked_add_size(header, str_len)?)?;
        write_elem_header(self.buf, kind.tag(), self.key);
        self.buf.extend_from_slice(&(str_len as i32).to_le_bytes());
        self.buf.extend_from_slice(s.as_bytes());
        self.buf.push(0);
        Ok(())
    }

    fn write_binary(self, subtype: u8, bytes: &[u8]) -> Result<(), MongoError> {
        let overhead = if subtype == 2 { 9 } else { 5 };
        let header = checked_add_size(self.key.len(), 2 + overhead)?;
        check_buf_capacity(self.buf, checked_add_size(header, bytes.len())?)?;
        write_elem_header(self.buf, 0x05, self.key);
        if subtype == 2 {
            self.buf
                .extend_from_slice(&((bytes.len() + 4) as i32).to_le_bytes());
            self.buf.push(2);
            self.buf
                .extend_from_slice(&(bytes.len() as i32).to_le_bytes());
        } else {
            self.buf
                .extend_from_slice(&(bytes.len() as i32).to_le_bytes());
            self.buf.push(subtype);
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    fn write_bytearray(self, ba: &Bound<'_, PyByteArray>) -> Result<(), MongoError> {
        let header = checked_add_size(self.key.len(), 7)?;
        check_buf_capacity(self.buf, checked_add_size(header, ba.len())?)?;
        let bytes = ba.to_vec();
        self.write_binary(0, &bytes)
    }

    fn write_uuid(self, obj: &Bound<'_, PyAny>, _is_exact: bool) -> Result<(), MongoError> {
        with_uuid_bytes(obj, |bytes| self.write_binary(4, bytes))
    }

    fn write_regex(self, pattern: &str, options: &str) -> Result<(), MongoError> {
        let header = checked_add_size(self.key.len(), 2)?;
        let body = checked_add_size(
            checked_add_size(pattern.len(), 1)?,
            checked_add_size(options.len(), 1)?,
        )?;
        check_buf_capacity(self.buf, checked_add_size(header, body)?)?;
        write_elem_header(self.buf, 0x0B, self.key);
        self.buf.extend_from_slice(pattern.as_bytes());
        self.buf.push(0);
        self.buf.extend_from_slice(options.as_bytes());
        self.buf.push(0);
        Ok(())
    }

    fn write_js_scope(
        self,
        code: &str,
        scope_bytes: &[u8],
        depth: usize,
    ) -> Result<(), MongoError> {
        checked_scope(scope_bytes, depth + 1)?;
        let code_len = checked_add_size(code.len(), 1)?;
        let total_len = checked_add_size(checked_add_size(8, code_len)?, scope_bytes.len())?;
        let header = checked_add_size(self.key.len(), 2)?;
        check_buf_capacity(self.buf, checked_add_size(header, total_len)?)?;
        write_elem_header(self.buf, 0x0F, self.key);
        self.buf
            .extend_from_slice(&(total_len as i32).to_le_bytes());
        self.buf.extend_from_slice(&(code_len as i32).to_le_bytes());
        self.buf.extend_from_slice(code.as_bytes());
        self.buf.push(0);
        self.buf.extend_from_slice(scope_bytes);
        Ok(())
    }

    fn write_document(self, obj: &Bound<'_, PyAny>, depth: usize) -> Result<(), MongoError> {
        check_buf_capacity(self.buf, checked_add_size(self.key.len(), 2)?)?;
        write_elem_header(self.buf, 0x03, self.key);
        write_raw_document(self.buf, obj, depth)
    }

    fn write_array<'py, I>(self, iter: I, depth: usize) -> Result<(), MongoError>
    where
        I: Iterator<Item = Bound<'py, PyAny>>,
    {
        check_buf_capacity(self.buf, checked_add_size(self.key.len(), 7)?)?;
        write_elem_header(self.buf, 0x04, self.key);
        let arr_start = self.buf.len();
        self.buf.extend_from_slice(&[0u8; 4]);
        let mut key_buf = [0u8; 20];
        for (idx, item) in iter.enumerate() {
            let idx_key = format_usize_key(idx, &mut key_buf);
            visit_py_value(
                &item,
                depth + 1,
                RawElemSink {
                    buf: self.buf,
                    key: idx_key,
                },
            )?;
        }
        check_buf_capacity(self.buf, 1)?;
        self.buf.push(0);
        let arr_len = self.buf.len() - arr_start;
        self.buf[arr_start..arr_start + 4].copy_from_slice(&(arr_len as i32).to_le_bytes());
        Ok(())
    }
}

struct SizeSink;

impl PyBsonSink for SizeSink {
    type Out = usize;

    fn write_scalar(self, scalar: BsonScalar) -> Result<usize, MongoError> {
        Ok(scalar.wire_len())
    }

    fn write_str(self, _kind: BsonStrKind, s: &str) -> Result<usize, MongoError> {
        checked_add_size(s.len(), 5)
    }

    fn write_binary(self, subtype: u8, bytes: &[u8]) -> Result<usize, MongoError> {
        checked_add_size(bytes.len(), if subtype == 2 { 9 } else { 5 })
    }

    fn write_bytearray(self, ba: &Bound<'_, PyByteArray>) -> Result<usize, MongoError> {
        checked_add_size(ba.len(), 5)
    }

    fn write_uuid(self, obj: &Bound<'_, PyAny>, is_exact: bool) -> Result<usize, MongoError> {
        if is_exact {
            return Ok(4 + 1 + 16);
        }
        with_uuid_bytes(obj, |bytes| checked_add_size(bytes.len(), 5))
    }

    fn write_regex(self, pattern: &str, options: &str) -> Result<usize, MongoError> {
        checked_add_size(
            checked_add_size(pattern.len(), 1)?,
            checked_add_size(options.len(), 1)?,
        )
    }

    fn write_js_scope(
        self,
        code: &str,
        scope_bytes: &[u8],
        depth: usize,
    ) -> Result<usize, MongoError> {
        checked_scope(scope_bytes, depth + 1)?;
        let code_wire = checked_add_size(code.len(), 5)?;
        checked_add_size(checked_add_size(4, code_wire)?, scope_bytes.len())
    }

    fn write_document(self, obj: &Bound<'_, PyAny>, depth: usize) -> Result<usize, MongoError> {
        py_bson_document_size(obj, depth)
    }

    fn write_array<'py, I>(self, iter: I, depth: usize) -> Result<usize, MongoError>
    where
        I: Iterator<Item = Bound<'py, PyAny>>,
    {
        let mut total: usize = 5;
        for (idx, item) in iter.enumerate() {
            let val_size = py_bson_value_size(&item, depth + 1)?;
            let elem_overhead = checked_add_size(decimal_digits(idx), 2)?;
            total = checked_add_size(total, checked_add_size(elem_overhead, val_size)?)?;
        }
        Ok(total)
    }
}

struct BsonSink<'a> {
    total_bytes: &'a mut usize,
}

impl BsonSink<'_> {
    fn account(&mut self, add: usize) -> Result<(), MongoError> {
        *self.total_bytes = checked_add_size(*self.total_bytes, add)?;
        Ok(())
    }
}

fn py_mapping_to_document_at_depth(
    obj: &Bound<'_, PyAny>,
    depth: usize,
    total_bytes: &mut usize,
) -> Result<bson::Document, MongoError> {
    check_depth(depth)?;
    *total_bytes = checked_add_size(*total_bytes, 5)?;
    let mut doc = bson::Document::new();
    for_each_mapping_entry(obj, |key, val| {
        *total_bytes = checked_add_size(*total_bytes, checked_add_size(key.len(), 2)?)?;
        let bson_val = visit_py_value(val, depth + 1, BsonSink { total_bytes })?;
        doc.insert(key, bson_val);
        Ok(())
    })?;
    Ok(doc)
}

impl PyBsonSink for BsonSink<'_> {
    type Out = bson::Bson;

    fn write_scalar(mut self, scalar: BsonScalar) -> Result<bson::Bson, MongoError> {
        self.account(scalar.wire_len())?;
        Ok(match scalar {
            BsonScalar::Null => bson::Bson::Null,
            BsonScalar::Bool(b) => bson::Bson::Boolean(b),
            BsonScalar::Int32(i) => bson::Bson::Int32(i),
            BsonScalar::Int64(i) => bson::Bson::Int64(i),
            BsonScalar::Double(f) => bson::Bson::Double(f),
            BsonScalar::ObjectId(oid) => bson::Bson::ObjectId(oid),
            BsonScalar::Decimal128(dec) => bson::Bson::Decimal128(dec),
            BsonScalar::Timestamp(ts) => bson::Bson::Timestamp(ts),
            BsonScalar::DateTime(dt) => bson::Bson::DateTime(dt),
            BsonScalar::MinKey => bson::Bson::MinKey,
            BsonScalar::MaxKey => bson::Bson::MaxKey,
            BsonScalar::Undefined => bson::Bson::Undefined,
        })
    }

    fn write_str(mut self, kind: BsonStrKind, s: &str) -> Result<bson::Bson, MongoError> {
        self.account(checked_add_size(s.len(), 5)?)?;
        let owned = s.to_string();
        Ok(match kind {
            BsonStrKind::String => bson::Bson::String(owned),
            BsonStrKind::JavaScript => bson::Bson::JavaScriptCode(owned),
            BsonStrKind::Symbol => bson::Bson::Symbol(owned),
        })
    }

    fn write_binary(mut self, subtype: u8, bytes: &[u8]) -> Result<bson::Bson, MongoError> {
        self.account(checked_add_size(
            bytes.len(),
            if subtype == 2 { 9 } else { 5 },
        )?)?;
        Ok(bson::Bson::Binary(bson::Binary {
            subtype: subtype.into(),
            bytes: bytes.to_vec(),
        }))
    }

    fn write_bytearray(mut self, ba: &Bound<'_, PyByteArray>) -> Result<bson::Bson, MongoError> {
        checked_add_size(*self.total_bytes, checked_add_size(ba.len(), 5)?)?;
        let bytes = ba.to_vec();
        self.account(checked_add_size(bytes.len(), 5)?)?;
        Ok(bson::Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes,
        }))
    }

    fn write_uuid(self, obj: &Bound<'_, PyAny>, _is_exact: bool) -> Result<bson::Bson, MongoError> {
        with_uuid_bytes(obj, |bytes| self.write_binary(4, bytes))
    }

    fn write_regex(mut self, pattern: &str, options: &str) -> Result<bson::Bson, MongoError> {
        self.account(checked_add_size(
            checked_add_size(pattern.len(), 1)?,
            checked_add_size(options.len(), 1)?,
        )?)?;
        let pattern =
            bson::raw::CString::try_from(pattern.to_string()).map_err(MongoError::from)?;
        let options =
            bson::raw::CString::try_from(options.to_string()).map_err(MongoError::from)?;
        Ok(bson::Bson::RegularExpression(bson::Regex {
            pattern,
            options,
        }))
    }

    fn write_js_scope(
        mut self,
        code: &str,
        scope_bytes: &[u8],
        depth: usize,
    ) -> Result<bson::Bson, MongoError> {
        let raw = checked_scope(scope_bytes, depth + 1)?;
        let code_wire = checked_add_size(code.len(), 5)?;
        self.account(checked_add_size(
            checked_add_size(4, code_wire)?,
            scope_bytes.len(),
        )?)?;
        let scope = bson::Document::try_from(raw).map_err(MongoError::from)?;
        Ok(bson::Bson::JavaScriptCodeWithScope(
            bson::JavaScriptCodeWithScope {
                code: code.to_string(),
                scope,
            },
        ))
    }

    fn write_document(
        self,
        obj: &Bound<'_, PyAny>,
        depth: usize,
    ) -> Result<bson::Bson, MongoError> {
        py_mapping_to_document_at_depth(obj, depth, self.total_bytes).map(bson::Bson::Document)
    }

    fn write_array<'py, I>(mut self, iter: I, depth: usize) -> Result<bson::Bson, MongoError>
    where
        I: Iterator<Item = Bound<'py, PyAny>>,
    {
        self.account(5)?;
        let (lower, upper) = iter.size_hint();
        let remaining = MAX_BSON_OBJECT_SIZE.saturating_sub(*self.total_bytes);
        if upper == Some(lower) && lower > remaining / 3 {
            checked_add_size(*self.total_bytes, lower.saturating_mul(3))?;
        }
        let mut arr = Vec::with_capacity(lower.min(remaining / 3).min(4096));
        for (idx, item) in iter.enumerate() {
            self.account(checked_add_size(decimal_digits(idx), 2)?)?;
            arr.push(visit_py_value(
                &item,
                depth + 1,
                BsonSink {
                    total_bytes: self.total_bytes,
                },
            )?);
        }
        Ok(bson::Bson::Array(arr))
    }
}

/// Encode a top-level Python mapping directly into raw BSON wire bytes without building an
/// intermediate [`bson::Document`] tree, enforcing `MAX_BSON_OBJECT_SIZE` and
/// `MAX_BSON_NESTING_DEPTH`.
pub fn py_mapping_to_bson_bytes(obj: &Bound<'_, PyAny>) -> Result<Vec<u8>, MongoError> {
    let mut buf = Vec::with_capacity(256);
    write_raw_document(&mut buf, obj, 0)?;
    Ok(buf)
}

/// Encode a top-level Python mapping directly into a validated [`bson::RawDocumentBuf`].
pub fn py_mapping_to_raw_document_buf(
    obj: &Bound<'_, PyAny>,
) -> Result<bson::RawDocumentBuf, MongoError> {
    let bytes = py_mapping_to_bson_bytes(obj)?;
    bson::RawDocumentBuf::from_bytes(bytes).map_err(MongoError::from)
}

/// Convert a top-level Python mapping directly into a [`bson::Document`] without an intermediate
/// raw BSON serialization and parse round-trip.
pub fn py_mapping_to_document(obj: &Bound<'_, PyAny>) -> Result<bson::Document, MongoError> {
    let mut total_bytes = 0usize;
    py_mapping_to_document_at_depth(obj, 0, &mut total_bytes)
}

/// Convert a Python sequence or iterable of mappings into a list of [`bson::Document`]s.
pub fn py_seq_to_documents(obj: &Bound<'_, PyAny>) -> Result<Vec<bson::Document>, MongoError> {
    if obj.is_instance_of::<PyString>()
        || obj.is_instance_of::<PyBytes>()
        || obj.is_instance_of::<PyByteArray>()
        || is_mapping(obj)?
    {
        return Err(MongoError::data("expected a sequence of mapping documents"));
    }
    let iter = obj
        .try_iter()
        .map_err(|e| MongoError::data(format!("expected an iterable of documents: {e}")))?;
    let mut docs = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| MongoError::data(e.to_string()))?;
        docs.push(py_mapping_to_document(&item)?);
    }
    Ok(docs)
}

/// Compute the exact BSON wire byte length of a Python mapping by direct tree walk.
pub fn py_bson_document_size(obj: &Bound<'_, PyAny>, depth: usize) -> Result<usize, MongoError> {
    check_depth(depth)?;
    let mut total: usize = 5;
    for_each_mapping_entry(obj, |key, val| {
        let val_size = py_bson_value_size(val, depth + 1)?;
        let elem_overhead = checked_add_size(key.len(), 2)?;
        let elem_size = checked_add_size(elem_overhead, val_size)?;
        total = checked_add_size(total, elem_size)?;
        Ok(())
    })?;
    Ok(total)
}

/// Compute the exact BSON wire byte length of a single Python value without intermediate allocations.
pub fn py_bson_value_size(obj: &Bound<'_, PyAny>, depth: usize) -> Result<usize, MongoError> {
    visit_py_value(obj, depth, SizeSink)
}

/// Encode a Python mapping document directly to BSON bytes.
#[pyfunction]
pub fn encode_bson(py: Python<'_>, doc: &Bound<'_, PyAny>) -> PyResult<Py<PyBytes>> {
    let bytes = py_mapping_to_bson_bytes(doc).map_err(|e| e.to_py_err(py))?;
    Ok(PyBytes::new(py, &bytes).unbind())
}

/// Compute the encoded BSON byte length of a Python mapping without intermediate allocation.
#[pyfunction]
pub fn bson_size(py: Python<'_>, doc: &Bound<'_, PyAny>) -> PyResult<usize> {
    py_bson_document_size(doc, 0).map_err(|e| e.to_py_err(py))
}

/// Return the MongoDB `$type` alias string for a Python value.
#[pyfunction]
pub fn bson_type_name(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<&'static str> {
    if value.is_none() {
        return Ok("null");
    }
    if value.is_instance_of::<PyBool>() {
        return Ok("bool");
    }
    if value.is_instance_of::<PyInt>() {
        let v: i64 = value.extract().map_err(|_| {
            MongoError::data("integer exceeds 64-bit signed BSON integer range").to_py_err(py)
        })?;
        return Ok(if i32::try_from(v).is_ok() {
            "int"
        } else {
            "long"
        });
    }
    if value.is_instance_of::<PyFloat>() {
        return Ok("double");
    }
    if value.is_instance_of::<PyString>() {
        return Ok("string");
    }
    if value.is_instance_of::<PyBytes>()
        || value.is_instance_of::<PyByteArray>()
        || value.is_instance_of::<BsonBinary>()
    {
        return Ok("binData");
    }
    if value.is_instance_of::<ObjectId>() {
        return Ok("objectId");
    }
    if value.is_instance_of::<Decimal128>() {
        return Ok("decimal");
    }
    if value.is_instance_of::<Int32>() {
        return Ok("int");
    }
    if value.is_instance_of::<Int64>() {
        return Ok("long");
    }
    if value.is_instance_of::<BsonTimestamp>() {
        return Ok("timestamp");
    }
    if value.is_instance_of::<BsonRegex>() {
        return Ok("regex");
    }
    if let Ok(js) = value.extract::<PyRef<'_, BsonJavaScript>>() {
        return Ok(if js.has_scope() {
            "javascriptWithScope"
        } else {
            "javascript"
        });
    }
    if value.is_instance_of::<BsonSymbol>() {
        return Ok("symbol");
    }
    if value.is_instance_of::<MinKey>() {
        return Ok("minKey");
    }
    if value.is_instance_of::<MaxKey>() {
        return Ok("maxKey");
    }
    if value.is_instance_of::<BsonUndefined>() {
        return Ok("undefined");
    }
    if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
        return Ok("array");
    }
    if value.is_instance_of::<PyDict>() {
        return Ok("object");
    }
    if value.is_instance_of::<PyDateTime>() {
        return Ok("date");
    }
    if value.is_instance(uuid_type(py)?)? {
        return Ok("binData");
    }
    if value.is_instance(decimal_type(py)?)? {
        return Ok("decimal");
    }
    if value.is_instance(re_pattern_type(py)?)? {
        return Ok("regex");
    }
    if is_mapping(value).map_err(|e| e.to_py_err(py))? {
        return Ok("object");
    }

    let type_name = value
        .get_type()
        .name()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| "<unknown>".to_string());
    Err(MongoError::data(format!("unsupported BSON value type: {type_name}")).to_py_err(py))
}

/// Register BSON encoding functions on `vertebra.db.adapters.mongodb._native`.
pub fn register_bson_encode(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(encode_bson, m)?)?;
    m.add_function(wrap_pyfunction!(bson_size, m)?)?;
    m.add_function(wrap_pyfunction!(bson_type_name, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bson_decode::{DecodeOptions, decode_bson, document_to_py_dict};
    use vertebra_db::py_errors::resolve_db_exceptions;

    #[test]
    fn test_encode_scalars_wrappers_and_stdlib_types() {
        Python::attach(|py| {
            let doc = PyDict::new(py);
            doc.set_item("null", py.None()).unwrap();
            doc.set_item("bool_t", true).unwrap();
            doc.set_item("int32", 42i32).unwrap();
            doc.set_item("int64", 5_000_000_000i64).unwrap();
            doc.set_item("double", 3.25f64).unwrap();
            doc.set_item("str", "hello").unwrap();
            doc.set_item("bytes", PyBytes::new(py, b"raw")).unwrap();
            doc.set_item(
                "oid",
                Py::new(py, ObjectId::new(py, None).unwrap()).unwrap(),
            )
            .unwrap();
            doc.set_item(
                "dec_wrap",
                Py::new(
                    py,
                    Decimal128::new(py, PyString::new(py, "12.340").as_any()).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            doc.set_item("i32_wrap", Py::new(py, Int32::new(7)).unwrap())
                .unwrap();
            doc.set_item("i64_wrap", Py::new(py, Int64::new(7)).unwrap())
                .unwrap();
            doc.set_item(
                "bin_wrap",
                Py::new(py, BsonBinary::new(vec![1, 2], 128)).unwrap(),
            )
            .unwrap();
            doc.set_item("ts", Py::new(py, BsonTimestamp::new(10, 2)).unwrap())
                .unwrap();
            doc.set_item(
                "re_wrap",
                Py::new(
                    py,
                    BsonRegex::new(py, "^foo".to_string(), "im".to_string()).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            doc.set_item(
                "js",
                Py::new(
                    py,
                    BsonJavaScript::new(py, "function() {}".to_string(), None).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            let scope_bytes = bson::doc! { "x": 1i32 }.to_vec().unwrap();
            doc.set_item(
                "js_scope",
                Py::new(
                    py,
                    BsonJavaScript::new(
                        py,
                        "function() { return x; }".to_string(),
                        Some(scope_bytes),
                    )
                    .unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            doc.set_item(
                "sym",
                Py::new(py, BsonSymbol::new("s".to_string())).unwrap(),
            )
            .unwrap();
            doc.set_item("mink", Py::new(py, MinKey::new()).unwrap())
                .unwrap();
            doc.set_item("maxk", Py::new(py, MaxKey::new()).unwrap())
                .unwrap();
            doc.set_item("undef", Py::new(py, BsonUndefined::new()).unwrap())
                .unwrap();

            let dt_mod = py.import("datetime").unwrap();
            let dt = dt_mod
                .getattr("datetime")
                .unwrap()
                .call1((2026, 1, 2, 3, 4, 5, 678000))
                .unwrap();
            doc.set_item("dt", dt).unwrap();

            let uuid_mod = py.import("uuid").unwrap();
            let u = uuid_mod
                .getattr("UUID")
                .unwrap()
                .call1(("12345678-1234-5678-1234-567812345678",))
                .unwrap();
            doc.set_item("uuid", u).unwrap();

            let dec_mod = py.import("decimal").unwrap();
            let dec = dec_mod
                .getattr("Decimal")
                .unwrap()
                .call1(("99.95",))
                .unwrap();
            doc.set_item("dec", dec).unwrap();

            let re_mod = py.import("re").unwrap();
            let pat = re_mod
                .getattr("compile")
                .unwrap()
                .call1(("abc", 2))
                .unwrap();
            doc.set_item("pat", pat).unwrap();

            let bson_doc = py_mapping_to_document(doc.as_any()).expect("convert document");
            assert!(matches!(bson_doc.get("null"), Some(bson::Bson::Null)));
            assert!(bson_doc.get_bool("bool_t").unwrap());
            assert_eq!(bson_doc.get_i32("int32").unwrap(), 42);
            assert_eq!(bson_doc.get_i64("int64").unwrap(), 5_000_000_000);
            assert_eq!(bson_doc.get_f64("double").unwrap(), 3.25);
            assert_eq!(bson_doc.get_str("str").unwrap(), "hello");
            assert!(matches!(bson_doc.get("oid"), Some(bson::Bson::ObjectId(_))));
            assert!(matches!(
                bson_doc.get("dec_wrap"),
                Some(bson::Bson::Decimal128(_))
            ));
            assert!(matches!(
                bson_doc.get("i32_wrap"),
                Some(bson::Bson::Int32(7))
            ));
            assert!(matches!(
                bson_doc.get("i64_wrap"),
                Some(bson::Bson::Int64(7))
            ));
            assert!(matches!(
                bson_doc.get("bin_wrap"),
                Some(bson::Bson::Binary(b)) if u8::from(b.subtype) == 128
            ));
            assert!(matches!(
                bson_doc.get("ts"),
                Some(bson::Bson::Timestamp(t)) if t.time == 10 && t.increment == 2
            ));
            assert!(matches!(
                bson_doc.get("re_wrap"),
                Some(bson::Bson::RegularExpression(_))
            ));
            assert!(matches!(
                bson_doc.get("js"),
                Some(bson::Bson::JavaScriptCode(_))
            ));
            assert!(matches!(
                bson_doc.get("js_scope"),
                Some(bson::Bson::JavaScriptCodeWithScope(_))
            ));
            assert!(matches!(bson_doc.get("sym"), Some(bson::Bson::Symbol(_))));
            assert!(matches!(bson_doc.get("mink"), Some(bson::Bson::MinKey)));
            assert!(matches!(bson_doc.get("maxk"), Some(bson::Bson::MaxKey)));
            assert!(matches!(bson_doc.get("undef"), Some(bson::Bson::Undefined)));
            assert!(matches!(bson_doc.get("dt"), Some(bson::Bson::DateTime(_))));
            assert!(matches!(
                bson_doc.get("uuid"),
                Some(bson::Bson::Binary(b)) if b.subtype == bson::spec::BinarySubtype::Uuid && b.bytes.len() == 16
            ));
            assert!(matches!(
                bson_doc.get("dec"),
                Some(bson::Bson::Decimal128(_))
            ));
            assert!(matches!(
                bson_doc.get("pat"),
                Some(bson::Bson::RegularExpression(_))
            ));
        });
    }

    #[test]
    fn test_bson_size_matches_encoded_length() {
        Python::attach(|py| {
            let empty = PyDict::new(py);
            let encoded = encode_bson(py, empty.as_any()).unwrap();
            assert_eq!(
                bson_size(py, empty.as_any()).unwrap(),
                encoded.as_bytes(py).len()
            );
            assert_eq!(encoded.as_bytes(py).len(), 5);

            let nested = PyDict::new(py);
            let inner = PyDict::new(py);
            inner.set_item("k", "val").unwrap();
            inner.set_item("bin", PyBytes::new(py, &[0u8; 32])).unwrap();
            inner
                .set_item(
                    "bin_old",
                    Py::new(py, BsonBinary::new(vec![1, 2, 3], 2)).unwrap(),
                )
                .unwrap();
            let arr = PyList::new(py, (0..15).collect::<Vec<i32>>()).unwrap();
            nested.set_item("inner", inner).unwrap();
            nested.set_item("arr", arr).unwrap();
            nested
                .set_item(
                    "oid",
                    Py::new(py, ObjectId::new(py, None).unwrap()).unwrap(),
                )
                .unwrap();
            let scope_bytes = bson::doc! { "a": "b" }.to_vec().unwrap();
            nested
                .set_item(
                    "js_scope",
                    Py::new(
                        py,
                        BsonJavaScript::new(py, "return a;".to_string(), Some(scope_bytes))
                            .unwrap(),
                    )
                    .unwrap(),
                )
                .unwrap();

            let encoded_nested = encode_bson(py, nested.as_any()).unwrap();
            assert_eq!(
                bson_size(py, nested.as_any()).unwrap(),
                encoded_nested.as_bytes(py).len()
            );
        });
    }

    #[test]
    fn test_int_overflow_nul_key_and_depth_limit() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");

            let overflow_doc = PyDict::new(py);
            let big = py.eval(c"2**63", None, None).unwrap();
            overflow_doc.set_item("big", big).unwrap();
            let err = encode_bson(py, overflow_doc.as_any()).expect_err("2**63 must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
            let err = bson_size(py, overflow_doc.as_any()).expect_err("2**63 size must fail");
            assert!(err.is_instance(py, types.data.bind(py)));

            let nul_doc = PyDict::new(py);
            nul_doc.set_item("bad\0key", 1).unwrap();
            let err = encode_bson(py, nul_doc.as_any()).expect_err("NUL key must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
            let err = bson_size(py, nul_doc.as_any()).expect_err("NUL key size must fail");
            assert!(err.is_instance(py, types.data.bind(py)));

            let mut deep = PyDict::new(py);
            for _ in 0..130 {
                let outer = PyDict::new(py);
                outer.set_item("n", deep).unwrap();
                deep = outer;
            }
            let err = encode_bson(py, deep.as_any()).expect_err("depth 130 must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
            let err = bson_size(py, deep.as_any()).expect_err("depth 130 size must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
        });
    }

    #[test]
    fn nesting_limit_applies_to_documents_and_arrays() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            for arrays in [false, true] {
                let mut child = PyDict::new(py).into_any();
                for _ in 1..MAX_BSON_NESTING_DEPTH {
                    child = if arrays {
                        PyList::new(py, [child]).unwrap().into_any()
                    } else {
                        let parent = PyDict::new(py);
                        parent.set_item("n", child).unwrap();
                        parent.into_any()
                    };
                }
                let root = PyDict::new(py);
                root.set_item("n", child).unwrap();
                let encoded = encode_bson(py, &root).unwrap();
                let bytes = encoded.as_bytes(py);
                assert_eq!(bson_size(py, &root).unwrap(), bytes.len());
                let decoded = decode_bson(py, bytes, false, false, "standard").unwrap();
                assert!(decoded.bind(py).eq(&root).unwrap());

                let parent = PyDict::new(py);
                parent.set_item("n", root).unwrap();
                let err = encode_bson(py, &parent).unwrap_err();
                assert!(err.is_instance(py, types.data.bind(py)));
                let err = bson_size(py, &parent).unwrap_err();
                assert!(err.is_instance(py, types.data.bind(py)));
            }
        });
    }

    #[test]
    fn javascript_scope_counts_nested_arrays_toward_document_depth() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            for depth in [MAX_BSON_NESTING_DEPTH, MAX_BSON_NESTING_DEPTH + 1] {
                let nested = (3..depth).fold(bson::Bson::Array(Vec::new()), |array, _| {
                    bson::Bson::Array(vec![array])
                });
                let scope = bson::doc! { "n": nested };
                let js =
                    BsonJavaScript::new(py, "f()".into(), Some(scope.to_vec().unwrap())).unwrap();
                let doc = PyDict::new(py);
                doc.set_item("js", Py::new(py, js).unwrap()).unwrap();
                let document = bson::doc! {
                    "js": bson::Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                        code: "f()".into(), scope,
                    })
                };
                let wire = document.to_vec().unwrap();
                let encoded = encode_bson(py, &doc);
                let size = bson_size(py, &doc);
                let decoded = decode_bson(py, &wire, false, false, "standard");
                let owned = document_to_py_dict(py, &document, DecodeOptions::default());
                if depth == MAX_BSON_NESTING_DEPTH {
                    assert_eq!(encoded.unwrap().as_bytes(py), wire);
                    assert_eq!(size.unwrap(), wire.len());
                    assert!(decoded.unwrap().bind(py).eq(&doc).unwrap());
                    assert!(owned.unwrap().eq(&doc).unwrap());
                } else {
                    for err in [
                        encoded.unwrap_err(),
                        size.unwrap_err(),
                        decoded.unwrap_err(),
                        owned.unwrap_err(),
                    ] {
                        assert!(err.is_instance(py, types.data.bind(py)));
                    }
                }
            }
        });
    }

    #[test]
    fn test_bson_type_name_aliases() {
        Python::attach(|py| {
            let dt_mod = py.import("datetime").unwrap();
            let dt = dt_mod
                .getattr("datetime")
                .unwrap()
                .call1((2026, 1, 1))
                .unwrap();
            let uuid_mod = py.import("uuid").unwrap();
            let u = uuid_mod
                .getattr("UUID")
                .unwrap()
                .call1(("12345678-1234-5678-1234-567812345678",))
                .unwrap();
            let dec_mod = py.import("decimal").unwrap();
            let dec = dec_mod.getattr("Decimal").unwrap().call1(("1.5",)).unwrap();
            let re_mod = py.import("re").unwrap();
            let pat = re_mod.getattr("compile").unwrap().call1(("a",)).unwrap();

            let scope = bson::doc! { "k": 1i32 }.to_vec().unwrap();

            assert_eq!(bson_type_name(py, py.None().bind(py)).unwrap(), "null");
            assert_eq!(
                bson_type_name(py, PyBool::new(py, true).as_any()).unwrap(),
                "bool"
            );
            assert_eq!(
                bson_type_name(py, 42i32.into_pyobject(py).unwrap().as_any()).unwrap(),
                "int"
            );
            assert_eq!(
                bson_type_name(py, 5_000_000_000i64.into_pyobject(py).unwrap().as_any()).unwrap(),
                "long"
            );
            assert_eq!(
                bson_type_name(py, 1.5f64.into_pyobject(py).unwrap().as_any()).unwrap(),
                "double"
            );
            assert_eq!(
                bson_type_name(py, PyString::new(py, "x").as_any()).unwrap(),
                "string"
            );
            assert_eq!(
                bson_type_name(py, PyBytes::new(py, b"x").as_any()).unwrap(),
                "binData"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(py, ObjectId::new(py, None).unwrap())
                        .unwrap()
                        .bind(py)
                        .as_any()
                )
                .unwrap(),
                "objectId"
            );
            assert_eq!(bson_type_name(py, &dt).unwrap(), "date");
            assert_eq!(bson_type_name(py, &u).unwrap(), "binData");
            assert_eq!(bson_type_name(py, &dec).unwrap(), "decimal");
            assert_eq!(bson_type_name(py, &pat).unwrap(), "regex");
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(
                        py,
                        Decimal128::new(py, PyString::new(py, "1.0").as_any()).unwrap()
                    )
                    .unwrap()
                    .bind(py)
                    .as_any()
                )
                .unwrap(),
                "decimal"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(py, BsonTimestamp::new(1, 1))
                        .unwrap()
                        .bind(py)
                        .as_any()
                )
                .unwrap(),
                "timestamp"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(
                        py,
                        BsonRegex::new(py, "a".to_string(), "".to_string()).unwrap()
                    )
                    .unwrap()
                    .bind(py)
                    .as_any()
                )
                .unwrap(),
                "regex"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(py, BsonJavaScript::new(py, "x".to_string(), None).unwrap())
                        .unwrap()
                        .bind(py)
                        .as_any()
                )
                .unwrap(),
                "javascript"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(
                        py,
                        BsonJavaScript::new(py, "x".to_string(), Some(scope)).unwrap()
                    )
                    .unwrap()
                    .bind(py)
                    .as_any()
                )
                .unwrap(),
                "javascriptWithScope"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(py, BsonSymbol::new("s".to_string()))
                        .unwrap()
                        .bind(py)
                        .as_any()
                )
                .unwrap(),
                "symbol"
            );
            assert_eq!(
                bson_type_name(
                    py,
                    Py::new(py, BsonUndefined::new()).unwrap().bind(py).as_any()
                )
                .unwrap(),
                "undefined"
            );
            assert_eq!(
                bson_type_name(py, Py::new(py, MinKey::new()).unwrap().bind(py).as_any()).unwrap(),
                "minKey"
            );
            assert_eq!(
                bson_type_name(py, Py::new(py, MaxKey::new()).unwrap().bind(py).as_any()).unwrap(),
                "maxKey"
            );
            assert_eq!(
                bson_type_name(py, PyList::empty(py).as_any()).unwrap(),
                "array"
            );
            assert_eq!(
                bson_type_name(py, PyDict::new(py).as_any()).unwrap(),
                "object"
            );
        });
    }

    #[test]
    fn test_direct_bson_bytes_match_bson_document_and_datetime_edge_cases() {
        Python::attach(|py| {
            let doc = PyDict::new(py);
            doc.set_item("null", py.None()).unwrap();
            doc.set_item("bool_t", true).unwrap();
            doc.set_item("bool_f", false).unwrap();
            doc.set_item("i32", -42i32).unwrap();
            doc.set_item("i64", 9_000_000_000i64).unwrap();
            doc.set_item("f64", -12.75f64).unwrap();
            doc.set_item("str", "héllo 🌍").unwrap();
            doc.set_item("bytes", PyBytes::new(py, b"\x00\x01\xff"))
                .unwrap();
            doc.set_item(
                "bin_old",
                Py::new(py, BsonBinary::new(vec![9, 8, 7], 2)).unwrap(),
            )
            .unwrap();
            doc.set_item(
                "bin_user",
                Py::new(py, BsonBinary::new(vec![4, 5], 128)).unwrap(),
            )
            .unwrap();
            let oid_val = bson::oid::ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
            doc.set_item("oid", Py::new(py, ObjectId::from_inner(oid_val)).unwrap())
                .unwrap();
            doc.set_item(
                "dec",
                Py::new(
                    py,
                    Decimal128::new(py, PyString::new(py, "123.450").as_any()).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            doc.set_item(
                "ts",
                Py::new(py, BsonTimestamp::new(1_700_000_000, 9)).unwrap(),
            )
            .unwrap();
            doc.set_item(
                "re",
                Py::new(
                    py,
                    BsonRegex::new(py, "^abc$".to_string(), "mi".to_string()).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            doc.set_item(
                "js",
                Py::new(
                    py,
                    BsonJavaScript::new(py, "return 1;".to_string(), None).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            let scope_bytes = bson::doc! { "k": 7i32 }.to_vec().unwrap();
            doc.set_item(
                "js_scope",
                Py::new(
                    py,
                    BsonJavaScript::new(py, "return k;".to_string(), Some(scope_bytes)).unwrap(),
                )
                .unwrap(),
            )
            .unwrap();
            doc.set_item(
                "sym",
                Py::new(py, BsonSymbol::new("s".to_string())).unwrap(),
            )
            .unwrap();
            doc.set_item("mink", Py::new(py, MinKey::new()).unwrap())
                .unwrap();
            doc.set_item("maxk", Py::new(py, MaxKey::new()).unwrap())
                .unwrap();
            doc.set_item("undef", Py::new(py, BsonUndefined::new()).unwrap())
                .unwrap();
            doc.set_item("arr", PyList::new(py, [1i32, 2i32, 3i32]).unwrap())
                .unwrap();

            let dt_mod = py.import("datetime").unwrap();
            let dt_cls = dt_mod.getattr("datetime").unwrap();
            let tz_cls = dt_mod.getattr("timezone").unwrap();
            let td_cls = dt_mod.getattr("timedelta").unwrap();
            let utc = tz_cls.getattr("utc").unwrap();
            let plus2 = tz_cls.call1((td_cls.call1((0, 7200)).unwrap(),)).unwrap();

            // Pre-1970 negative timestamp with sub-millisecond truncation (999_999 us -> 999 ms)
            let pre_1970 = dt_cls
                .call1((1969, 12, 31, 23, 59, 59, 999_999, &utc))
                .unwrap();
            // Non-UTC aware datetime (12:00+02:00 == 10:00Z)
            let aware_non_utc = dt_cls
                .call1((2026, 6, 15, 12, 0, 0, 456_789, &plus2))
                .unwrap();
            // Naive datetime treated as UTC
            let naive_dt = dt_cls.call1((2026, 1, 2, 3, 4, 5, 123_456)).unwrap();

            doc.set_item("dt_pre1970", &pre_1970).unwrap();
            doc.set_item("dt_plus2", &aware_non_utc).unwrap();
            doc.set_item("dt_naive", &naive_dt).unwrap();

            let expected_doc = bson::doc! {
                "null": bson::Bson::Null,
                "bool_t": true,
                "bool_f": false,
                "i32": -42i32,
                "i64": 9_000_000_000i64,
                "f64": -12.75f64,
                "str": "héllo 🌍",
                "bytes": bson::Binary {
                    subtype: bson::spec::BinarySubtype::Generic,
                    bytes: vec![0x00, 0x01, 0xff],
                },
                "bin_old": bson::Binary {
                    subtype: bson::spec::BinarySubtype::BinaryOld,
                    bytes: vec![9, 8, 7],
                },
                "bin_user": bson::Binary {
                    subtype: bson::spec::BinarySubtype::UserDefined(128),
                    bytes: vec![4, 5],
                },
                "oid": oid_val,
                "dec": bson::Decimal128::from_str("123.450").unwrap(),
                "ts": bson::Timestamp { time: 1_700_000_000, increment: 9 },
                "re": bson::Regex {
                    pattern: bson::raw::CString::try_from("^abc$").unwrap(),
                    options: bson::raw::CString::try_from("im").unwrap(),
                },
                "js": bson::Bson::JavaScriptCode("return 1;".to_string()),
                "js_scope": bson::Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                    code: "return k;".to_string(),
                    scope: bson::doc! { "k": 7i32 },
                }),
                "sym": bson::Bson::Symbol("s".to_string()),
                "mink": bson::Bson::MinKey,
                "maxk": bson::Bson::MaxKey,
                "undef": bson::Bson::Undefined,
                "arr": [1i32, 2i32, 3i32],
                "dt_pre1970": bson::DateTime::from_millis(-1),
                "dt_plus2": bson::DateTime::from_millis(
                    NaiveDate::from_ymd_opt(2026, 6, 15)
                        .unwrap()
                        .and_hms_milli_opt(10, 0, 0, 456)
                        .unwrap()
                        .and_utc()
                        .timestamp_millis(),
                ),
                "dt_naive": bson::DateTime::from_millis(
                    NaiveDate::from_ymd_opt(2026, 1, 2)
                        .unwrap()
                        .and_hms_milli_opt(3, 4, 5, 123)
                        .unwrap()
                        .and_utc()
                        .timestamp_millis(),
                ),
            };
            let expected_bytes = expected_doc.to_vec().unwrap();

            let direct_bytes = encode_bson(py, doc.as_any()).unwrap();
            let tree_doc = py_mapping_to_document(doc.as_any()).unwrap();

            assert_eq!(direct_bytes.as_bytes(py), expected_bytes.as_slice());
            assert_eq!(tree_doc, expected_doc);
            assert_eq!(bson_size(py, doc.as_any()).unwrap(), expected_bytes.len());

            let decoded =
                decode_bson(py, direct_bytes.as_bytes(py), true, false, "standard").unwrap();
            let decoded_b = decoded.bind(py);
            let decoded_owned = document_to_py_dict(
                py,
                &expected_doc,
                DecodeOptions {
                    preserve_int_types: true,
                    preserve_binary: false,
                    uuid_standard: true,
                },
            )
            .unwrap();
            assert!(decoded_owned.eq(decoded_b).unwrap());

            assert!(decoded_b.get_item("null").unwrap().unwrap().is_none());
            assert!(
                decoded_b
                    .get_item("bool_t")
                    .unwrap()
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert!(
                !decoded_b
                    .get_item("bool_f")
                    .unwrap()
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert_eq!(
                decoded_b
                    .get_item("i32")
                    .unwrap()
                    .unwrap()
                    .extract::<PyRef<'_, Int32>>()
                    .unwrap()
                    .inner(),
                -42
            );
            assert_eq!(
                decoded_b
                    .get_item("i64")
                    .unwrap()
                    .unwrap()
                    .extract::<PyRef<'_, Int64>>()
                    .unwrap()
                    .inner(),
                9_000_000_000
            );
            assert_eq!(
                decoded_b
                    .get_item("f64")
                    .unwrap()
                    .unwrap()
                    .extract::<f64>()
                    .unwrap(),
                -12.75
            );
            assert_eq!(
                decoded_b
                    .get_item("str")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "héllo 🌍"
            );
            assert_eq!(
                decoded_b
                    .get_item("bytes")
                    .unwrap()
                    .unwrap()
                    .extract::<Vec<u8>>()
                    .unwrap(),
                vec![0x00, 0x01, 0xff]
            );
            let ts_obj = decoded_b.get_item("ts").unwrap().unwrap();
            let ts_ref = ts_obj.extract::<PyRef<'_, BsonTimestamp>>().unwrap();
            assert_eq!(ts_ref.inner().time, 1_700_000_000);
            assert_eq!(ts_ref.inner().increment, 9);
            let re_obj = decoded_b.get_item("re").unwrap().unwrap();
            let re_ref = re_obj.extract::<PyRef<'_, BsonRegex>>().unwrap();
            assert_eq!(re_ref.pattern_str(), "^abc$");
            assert_eq!(re_ref.options_str(), "im");
            assert_eq!(
                decoded_b
                    .get_item("oid")
                    .unwrap()
                    .unwrap()
                    .extract::<PyRef<'_, ObjectId>>()
                    .unwrap()
                    .inner(),
                oid_val
            );
            assert!(
                decoded_b
                    .get_item("mink")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<MinKey>()
            );
            assert!(
                decoded_b
                    .get_item("maxk")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<MaxKey>()
            );
            assert!(
                decoded_b
                    .get_item("undef")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<BsonUndefined>()
            );
            let expected_pre_1970 = dt_cls
                .call1((1969, 12, 31, 23, 59, 59, 999_000, &utc))
                .unwrap();
            let expected_plus2 = dt_cls
                .call1((2026, 6, 15, 10, 0, 0, 456_000, &utc))
                .unwrap();
            let expected_naive = dt_cls.call1((2026, 1, 2, 3, 4, 5, 123_000, &utc)).unwrap();
            assert!(
                decoded_b
                    .get_item("dt_pre1970")
                    .unwrap()
                    .unwrap()
                    .eq(&expected_pre_1970)
                    .unwrap()
            );
            assert!(
                decoded_b
                    .get_item("dt_plus2")
                    .unwrap()
                    .unwrap()
                    .eq(&expected_plus2)
                    .unwrap()
            );
            assert!(
                decoded_b
                    .get_item("dt_naive")
                    .unwrap()
                    .unwrap()
                    .eq(&expected_naive)
                    .unwrap()
            );
        });
    }

    #[test]
    fn test_bytearray_uuid_and_duplicate_custom_mapping_keys() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            let uuid_obj = py
                .import("uuid")
                .unwrap()
                .getattr("UUID")
                .unwrap()
                .call1(("00112233-4455-6677-8899-aabbccddeeff",))
                .unwrap();
            let doc = PyDict::new(py);
            doc.set_item("ba", PyByteArray::new(py, b"abc")).unwrap();
            doc.set_item("u", &uuid_obj).unwrap();
            let encoded = encode_bson(py, doc.as_any()).unwrap();
            assert_eq!(
                bson_size(py, doc.as_any()).unwrap(),
                encoded.as_bytes(py).len()
            );
            let owned = py_mapping_to_document(doc.as_any()).unwrap();
            assert_eq!(owned.to_vec().unwrap(), encoded.as_bytes(py));

            // Oversized bytearray is rejected across bson_size, encode_bson, and py_mapping_to_document.
            let huge_ba = PyByteArray::new_with(py, MAX_BSON_OBJECT_SIZE, |_| Ok(())).unwrap();
            let huge_doc = PyDict::new(py);
            huge_doc.set_item("b", &huge_ba).unwrap();
            assert!(
                bson_size(py, huge_doc.as_any())
                    .unwrap_err()
                    .is_instance(py, types.data.bind(py))
            );
            assert!(
                encode_bson(py, huge_doc.as_any())
                    .unwrap_err()
                    .is_instance(py, types.data.bind(py))
            );
            assert!(matches!(
                py_mapping_to_document(huge_doc.as_any()),
                Err(MongoError::Data { .. })
            ));

            // Custom Mapping yielding duplicate keys is rejected instead of emitting duplicate BSON keys.
            let ns = PyDict::new(py);
            py.run(
                c"from collections.abc import Mapping
class DupMapping(Mapping):
    def __getitem__(self, k): return 1
    def __iter__(self): return iter(['a', 'a'])
    def __len__(self): return 2
    def items(self): return [('a', 1), ('a', 2)]
dup = DupMapping()
",
                Some(&ns),
                None,
            )
            .unwrap();
            let dup = ns.get_item("dup").unwrap().unwrap();
            assert!(
                encode_bson(py, &dup)
                    .unwrap_err()
                    .is_instance(py, types.data.bind(py))
            );
            assert!(
                bson_size(py, &dup)
                    .unwrap_err()
                    .is_instance(py, types.data.bind(py))
            );
            assert!(matches!(
                py_mapping_to_document(&dup),
                Err(MongoError::Data { .. })
            ));
        });
    }

    #[test]
    fn bson_sink_write_array_bounds_reservation_and_rejects_oversized_exact_hint() {
        struct HintedEmpty<'py> {
            hint: (usize, Option<usize>),
            polled: usize,
            _marker: std::marker::PhantomData<&'py ()>,
        }

        impl<'py> Iterator for HintedEmpty<'py> {
            type Item = Bound<'py, PyAny>;

            fn next(&mut self) -> Option<Self::Item> {
                self.polled += 1;
                None
            }

            fn size_hint(&self) -> (usize, Option<usize>) {
                self.hint
            }
        }

        // Non-exact huge lower bound must cap upfront allocation instead of aborting.
        let mut total = 0usize;
        let inexact = HintedEmpty {
            hint: (usize::MAX, None),
            polled: 0,
            _marker: std::marker::PhantomData,
        };
        let res = BsonSink {
            total_bytes: &mut total,
        }
        .write_array(inexact, 0)
        .expect("inexact empty iterator");
        assert_eq!(res, bson::Bson::Array(Vec::new()));

        // Exact length exceeding remaining / 3 fails before polling any element.
        let mut total_exact = 0usize;
        let too_many = (MAX_BSON_OBJECT_SIZE - 5) / 3 + 1;
        let mut exact = HintedEmpty {
            hint: (too_many, Some(too_many)),
            polled: 0,
            _marker: std::marker::PhantomData,
        };
        let err = BsonSink {
            total_bytes: &mut total_exact,
        }
        .write_array(&mut exact, 0)
        .expect_err("oversized exact array must fail early");
        assert!(matches!(err, MongoError::Data { .. }));
        assert_eq!(exact.polled, 0);
    }
}
