//! Python-to-BSON direct raw buffer encoding, tree-walk `bson_size`, and `$type` alias lookup.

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

fn extract_re_pattern_parts(obj: &Bound<'_, PyAny>) -> Result<(String, String), MongoError> {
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
    let mut options = String::with_capacity(6);
    for (mask, ch) in [
        (2u32, 'i'),
        (4, 'l'),
        (8, 'm'),
        (16, 's'),
        (32, 'u'),
        (64, 'x'),
    ] {
        if flags & mask != 0 {
            options.push(ch);
        }
    }
    Ok((pattern.to_string(), options))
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

fn format_usize_key(mut n: usize, buf: &mut [u8; 20]) -> &str {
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
    std::str::from_utf8(&buf[pos..]).expect("ASCII digits")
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
        for pair_res in iter {
            let pair = pair_res.map_err(|e| MongoError::data(e.to_string()))?;
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair
                .extract()
                .map_err(|e| MongoError::data(format!("invalid mapping item pair: {e}")))?;
            f(extract_key_str(&k)?, &v)?;
        }
        return Ok(());
    }
    Err(MongoError::data("BSON document must be a mapping"))
}

trait PyBsonSink: Sized {
    type Out;

    fn write_fixed(self, tag: u8, payload: &[u8]) -> Result<Self::Out, MongoError>;
    fn write_len_str(self, tag: u8, s: &str) -> Result<Self::Out, MongoError>;
    fn write_binary(self, subtype: u8, bytes: &[u8]) -> Result<Self::Out, MongoError>;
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
        return sink.write_fixed(0x0A, &[]);
    }
    if obj.is_instance_of::<PyBool>() {
        let b = obj
            .extract::<bool>()
            .map_err(|e| MongoError::data(e.to_string()))?;
        return sink.write_fixed(0x08, &[u8::from(b)]);
    }
    if obj.is_instance_of::<PyInt>() {
        let val = obj
            .extract::<i64>()
            .map_err(|_| MongoError::data("integer exceeds 64-bit signed BSON integer range"))?;
        return match i32::try_from(val) {
            Ok(i) => sink.write_fixed(0x10, &i.to_le_bytes()),
            Err(_) => sink.write_fixed(0x12, &val.to_le_bytes()),
        };
    }
    if obj.is_instance_of::<PyFloat>() {
        let f = obj
            .extract::<f64>()
            .map_err(|e| MongoError::data(e.to_string()))?;
        return sink.write_fixed(0x01, &f.to_le_bytes());
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s
            .to_str()
            .map_err(|e| MongoError::data(format!("string is not valid UTF-8: {e}")))?;
        return sink.write_len_str(0x02, text);
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return sink.write_binary(0, b.as_bytes());
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        return sink.write_binary(0, &ba.to_vec());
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

    visit_extended_py_value(obj, depth, sink)
}

fn visit_extended_py_value<S: PyBsonSink>(
    obj: &Bound<'_, PyAny>,
    depth: usize,
    sink: S,
) -> Result<S::Out, MongoError> {
    if let Ok(oid) = obj.extract::<PyRef<'_, ObjectId>>() {
        return sink.write_fixed(0x07, &oid.inner().bytes());
    }
    if let Ok(dec) = obj.extract::<PyRef<'_, Decimal128>>() {
        return sink.write_fixed(0x13, &dec.inner().bytes());
    }
    if let Ok(i) = obj.extract::<PyRef<'_, Int64>>() {
        return sink.write_fixed(0x12, &i.inner().to_le_bytes());
    }
    if let Ok(i) = obj.extract::<PyRef<'_, Int32>>() {
        return sink.write_fixed(0x10, &i.inner().to_le_bytes());
    }
    if let Ok(bin) = obj.extract::<PyRef<'_, BsonBinary>>() {
        return sink.write_binary(bin.subtype_byte(), bin.data_bytes());
    }
    if let Ok(ts) = obj.extract::<PyRef<'_, BsonTimestamp>>() {
        let inner = ts.inner();
        let mut bytes = [0u8; 8];
        bytes[..4].copy_from_slice(&inner.increment.to_le_bytes());
        bytes[4..].copy_from_slice(&inner.time.to_le_bytes());
        return sink.write_fixed(0x11, &bytes);
    }
    if let Ok(re) = obj.extract::<PyRef<'_, BsonRegex>>() {
        return sink.write_regex(re.pattern_str(), re.options_str());
    }
    if let Ok(js) = obj.extract::<PyRef<'_, BsonJavaScript>>() {
        return match js.scope_bytes() {
            Some(scope_bytes) => sink.write_js_scope(js.code_str(), scope_bytes, depth),
            None => sink.write_len_str(0x0D, js.code_str()),
        };
    }
    if let Ok(sym) = obj.extract::<PyRef<'_, BsonSymbol>>() {
        return sink.write_len_str(0x0E, sym.value_str());
    }
    if obj.is_instance_of::<MinKey>() {
        return sink.write_fixed(0xFF, &[]);
    }
    if obj.is_instance_of::<MaxKey>() {
        return sink.write_fixed(0x7F, &[]);
    }
    if obj.is_instance_of::<BsonUndefined>() {
        return sink.write_fixed(0x06, &[]);
    }
    if let Ok(dt) = obj.cast::<PyDateTime>() {
        return sink.write_fixed(
            0x09,
            &py_datetime_to_bson(dt)?.timestamp_millis().to_le_bytes(),
        );
    }

    let py = obj.py();
    let uuid_cls = uuid_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(uuid_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let raw_bytes: Vec<u8> = obj
            .getattr(intern!(py, "bytes"))
            .and_then(|v| v.extract())
            .map_err(|e| MongoError::data(format!("failed to read UUID.bytes: {e}")))?;
        return sink.write_binary(4, &raw_bytes);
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
        return sink.write_fixed(0x13, &dec128.bytes());
    }

    let pat_cls = re_pattern_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(pat_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let (pattern, options) = extract_re_pattern_parts(obj)?;
        return sink.write_regex(&pattern, &options);
    }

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

fn check_buf_capacity(buf: &[u8], add: usize) -> Result<(), MongoError> {
    checked_add_size(buf.len(), add)?;
    Ok(())
}

fn write_elem_header(buf: &mut Vec<u8>, tag: u8, key: &str) {
    buf.push(tag);
    buf.extend_from_slice(key.as_bytes());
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
        visit_py_value(val, depth + 1, RawElemSink { buf, key })
    })?;
    check_buf_capacity(buf, 1)?;
    buf.push(0);
    let doc_len = buf.len() - doc_start;
    buf[doc_start..doc_start + 4].copy_from_slice(&(doc_len as i32).to_le_bytes());
    Ok(())
}

struct RawElemSink<'a> {
    buf: &'a mut Vec<u8>,
    key: &'a str,
}

impl PyBsonSink for RawElemSink<'_> {
    type Out = ();

    fn write_fixed(self, tag: u8, payload: &[u8]) -> Result<(), MongoError> {
        check_buf_capacity(self.buf, 1 + self.key.len() + 1 + payload.len())?;
        write_elem_header(self.buf, tag, self.key);
        self.buf.extend_from_slice(payload);
        Ok(())
    }

    fn write_len_str(self, tag: u8, s: &str) -> Result<(), MongoError> {
        let str_len = s.len() + 1;
        check_buf_capacity(self.buf, 1 + self.key.len() + 1 + 4 + str_len)?;
        write_elem_header(self.buf, tag, self.key);
        self.buf.extend_from_slice(&(str_len as i32).to_le_bytes());
        self.buf.extend_from_slice(s.as_bytes());
        self.buf.push(0);
        Ok(())
    }

    fn write_binary(self, subtype: u8, bytes: &[u8]) -> Result<(), MongoError> {
        let overhead = if subtype == 2 { 9 } else { 5 };
        check_buf_capacity(self.buf, 1 + self.key.len() + 1 + overhead + bytes.len())?;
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

    fn write_regex(self, pattern: &str, options: &str) -> Result<(), MongoError> {
        check_buf_capacity(
            self.buf,
            1 + self.key.len() + 1 + pattern.len() + 1 + options.len() + 1,
        )?;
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
        let code_len = code.len() + 1;
        let total_len = 4 + 4 + code_len + scope_bytes.len();
        check_buf_capacity(self.buf, 1 + self.key.len() + 1 + total_len)?;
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
        check_buf_capacity(self.buf, 1 + self.key.len() + 1)?;
        write_elem_header(self.buf, 0x03, self.key);
        write_raw_document(self.buf, obj, depth)
    }

    fn write_array<'py, I>(self, iter: I, depth: usize) -> Result<(), MongoError>
    where
        I: Iterator<Item = Bound<'py, PyAny>>,
    {
        check_buf_capacity(self.buf, 1 + self.key.len() + 1 + 5)?;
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

    fn write_fixed(self, _tag: u8, payload: &[u8]) -> Result<usize, MongoError> {
        Ok(payload.len())
    }

    fn write_len_str(self, _tag: u8, s: &str) -> Result<usize, MongoError> {
        checked_add_size(s.len(), 5)
    }

    fn write_binary(self, subtype: u8, bytes: &[u8]) -> Result<usize, MongoError> {
        checked_add_size(bytes.len(), if subtype == 2 { 9 } else { 5 })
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

/// Convert any supported Python value into a [`bson::Bson`] value with nesting depth enforcement.
pub fn py_to_bson(obj: &Bound<'_, PyAny>, depth: usize) -> Result<bson::Bson, MongoError> {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&[0u8; 4]);
    visit_py_value(
        obj,
        depth,
        RawElemSink {
            buf: &mut buf,
            key: "v",
        },
    )?;
    buf.push(0);
    let len = (buf.len() as i32).to_le_bytes();
    buf[..4].copy_from_slice(&len);
    let raw = bson::RawDocument::from_bytes(&buf).map_err(MongoError::from)?;
    let elem = raw
        .get("v")
        .map_err(MongoError::from)?
        .ok_or_else(|| MongoError::data("missing encoded BSON element"))?;
    bson::Bson::try_from(elem).map_err(MongoError::from)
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

/// Convert a top-level Python mapping into a [`bson::Document`].
pub fn py_mapping_to_document(obj: &Bound<'_, PyAny>) -> Result<bson::Document, MongoError> {
    let raw = py_mapping_to_raw_document_buf(obj)?;
    bson::Document::try_from(raw.as_ref()).map_err(MongoError::from)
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

/// Encode a [`bson::Document`] to raw BSON bytes while enforcing `MAX_BSON_OBJECT_SIZE`.
pub fn encode_document_checked(doc: &bson::Document) -> Result<Vec<u8>, MongoError> {
    let bytes = doc.to_vec().map_err(MongoError::from)?;
    if bytes.len() > MAX_BSON_OBJECT_SIZE {
        return Err(MongoError::data(format!(
            "BSON document size {} exceeds maximum of {MAX_BSON_OBJECT_SIZE} bytes",
            bytes.len()
        )));
    }
    Ok(bytes)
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
            doc.set_item(
                "oid",
                Py::new(py, ObjectId::new(py, None).unwrap()).unwrap(),
            )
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

            let direct_bytes = encode_bson(py, doc.as_any()).unwrap();
            let tree_doc = py_mapping_to_document(doc.as_any()).unwrap();
            let tree_bytes = tree_doc.to_vec().unwrap();

            assert_eq!(direct_bytes.as_bytes(py), tree_bytes.as_slice());
            assert_eq!(bson_size(py, doc.as_any()).unwrap(), tree_bytes.len());

            let decoded =
                decode_bson(py, direct_bytes.as_bytes(py), false, false, "standard").unwrap();
            let decoded_b = decoded.bind(py);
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
}
