//! Python-to-BSON encoding, direct tree-walk `bson_size`, and `$type` alias lookup.

use std::str::FromStr;

use chrono::NaiveDate;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType,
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

static DATETIME_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static UTC_TZ: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static UUID_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static RE_PATTERN_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static MAPPING_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();

pub(crate) fn datetime_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = DATETIME_TYPE.get_or_try_init(py, || {
        let dt_mod = py.import("datetime")?;
        let cls = dt_mod.getattr("datetime")?.cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

pub(crate) fn utc_tz<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyAny>> {
    let tz = UTC_TZ.get_or_try_init(py, || {
        let dt_mod = py.import("datetime")?;
        let timezone = dt_mod.getattr("timezone")?;
        let utc = timezone.getattr("utc")?;
        Ok::<Py<PyAny>, PyErr>(utc.unbind())
    })?;
    Ok(tz.bind(py))
}

pub(crate) fn uuid_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = UUID_TYPE.get_or_try_init(py, || {
        let uuid_mod = py.import("uuid")?;
        let cls = uuid_mod.getattr("UUID")?.cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

fn re_pattern_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = RE_PATTERN_TYPE.get_or_try_init(py, || {
        let re_mod = py.import("re")?;
        let cls = re_mod.getattr("Pattern")?.cast_into::<PyType>()?;
        Ok::<Py<PyType>, PyErr>(cls.unbind())
    })?;
    Ok(ty.bind(py))
}

fn mapping_type<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyType>> {
    let ty = MAPPING_TYPE.get_or_try_init(py, || {
        let abc_mod = py.import("collections.abc")?;
        let cls = abc_mod.getattr("Mapping")?.cast_into::<PyType>()?;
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

fn py_datetime_to_bson(obj: &Bound<'_, PyAny>) -> Result<bson::DateTime, MongoError> {
    let py = obj.py();
    let tzinfo = obj
        .getattr(intern!(py, "tzinfo"))
        .map_err(|e| MongoError::data(format!("failed to read datetime.tzinfo: {e}")))?;
    let utc_dt = if tzinfo.is_none() {
        obj.clone()
    } else {
        let utc = utc_tz(py).map_err(|e| MongoError::data(e.to_string()))?;
        obj.call_method1(intern!(py, "astimezone"), (utc,))
            .map_err(|e| MongoError::data(format!("failed to convert datetime to UTC: {e}")))?
    };

    let year: i32 = utc_dt
        .getattr(intern!(py, "year"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime year: {e}")))?;
    let month: u32 = utc_dt
        .getattr(intern!(py, "month"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime month: {e}")))?;
    let day: u32 = utc_dt
        .getattr(intern!(py, "day"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime day: {e}")))?;
    let hour: u32 = utc_dt
        .getattr(intern!(py, "hour"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime hour: {e}")))?;
    let minute: u32 = utc_dt
        .getattr(intern!(py, "minute"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime minute: {e}")))?;
    let second: u32 = utc_dt
        .getattr(intern!(py, "second"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime second: {e}")))?;
    let microsecond: u32 = utc_dt
        .getattr(intern!(py, "microsecond"))
        .and_then(|v| v.extract())
        .map_err(|e| MongoError::data(format!("invalid datetime microsecond: {e}")))?;

    let naive = NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|d| d.and_hms_micro_opt(hour, minute, second, microsecond))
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
    if flags & 2 != 0 {
        options.push('i');
    }
    if flags & 4 != 0 {
        options.push('l');
    }
    if flags & 8 != 0 {
        options.push('m');
    }
    if flags & 16 != 0 {
        options.push('s');
    }
    if flags & 32 != 0 {
        options.push('u');
    }
    if flags & 64 != 0 {
        options.push('x');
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

fn dict_to_document(dict: &Bound<'_, PyDict>, depth: usize) -> Result<bson::Document, MongoError> {
    let mut doc = bson::Document::new();
    for (k, v) in dict.iter() {
        let key = extract_key_str(&k)?;
        doc.insert(key, py_to_bson(&v, depth + 1)?);
    }
    Ok(doc)
}

fn py_mapping_to_document_at_depth(
    obj: &Bound<'_, PyAny>,
    depth: usize,
) -> Result<bson::Document, MongoError> {
    check_depth(depth)?;
    if let Ok(dict) = obj.cast::<PyDict>() {
        return dict_to_document(dict, depth);
    }
    if is_mapping(obj)? {
        let py = obj.py();
        let items = obj
            .call_method0(intern!(py, "items"))
            .map_err(|e| MongoError::data(format!("failed to iterate mapping items: {e}")))?;
        let iter = items
            .try_iter()
            .map_err(|e| MongoError::data(format!("mapping items() is not iterable: {e}")))?;
        let mut doc = bson::Document::new();
        for pair_res in iter {
            let pair = pair_res.map_err(|e| MongoError::data(e.to_string()))?;
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair
                .extract()
                .map_err(|e| MongoError::data(format!("invalid mapping item pair: {e}")))?;
            let key = extract_key_str(&k)?;
            let val = py_to_bson(&v, depth + 1)?;
            doc.insert(key.to_string(), val);
        }
        return Ok(doc);
    }
    Err(MongoError::data("BSON document must be a mapping"))
}

/// Convert any supported Python value into a [`bson::Bson`] value with nesting depth enforcement.
pub fn py_to_bson(obj: &Bound<'_, PyAny>, depth: usize) -> Result<bson::Bson, MongoError> {
    check_depth(depth)?;

    if obj.is_none() {
        return Ok(bson::Bson::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        let b = obj
            .extract::<bool>()
            .map_err(|e| MongoError::data(e.to_string()))?;
        return Ok(bson::Bson::Boolean(b));
    }
    if obj.is_instance_of::<PyInt>() {
        let val = obj
            .extract::<i64>()
            .map_err(|_| MongoError::data("integer exceeds 64-bit signed BSON integer range"))?;
        return match i32::try_from(val) {
            Ok(i) => Ok(bson::Bson::Int32(i)),
            Err(_) => Ok(bson::Bson::Int64(val)),
        };
    }
    if obj.is_instance_of::<PyFloat>() {
        let f = obj
            .extract::<f64>()
            .map_err(|e| MongoError::data(e.to_string()))?;
        return Ok(bson::Bson::Double(f));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s
            .to_str()
            .map_err(|e| MongoError::data(format!("string is not valid UTF-8: {e}")))?;
        return Ok(bson::Bson::String(text.to_string()));
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(bson::Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: b.as_bytes().to_vec(),
        }));
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        return Ok(bson::Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: ba.to_vec(),
        }));
    }

    if let Ok(dict) = obj.cast::<PyDict>() {
        return dict_to_document(dict, depth).map(bson::Bson::Document);
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut arr = Vec::with_capacity(list.len());
        for item in list.iter() {
            arr.push(py_to_bson(&item, depth + 1)?);
        }
        return Ok(bson::Bson::Array(arr));
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        let mut arr = Vec::with_capacity(tuple.len());
        for item in tuple.iter() {
            arr.push(py_to_bson(&item, depth + 1)?);
        }
        return Ok(bson::Bson::Array(arr));
    }

    if let Some(value) = extended_scalar(obj, depth)? {
        return Ok(value);
    }
    if is_mapping(obj)? {
        let doc = py_mapping_to_document_at_depth(obj, depth)?;
        return Ok(bson::Bson::Document(doc));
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

// Keep scalar conversion temporaries off the recursive container stack.
fn extended_scalar(obj: &Bound<'_, PyAny>, depth: usize) -> Result<Option<bson::Bson>, MongoError> {
    if let Ok(oid) = obj.extract::<PyRef<'_, ObjectId>>() {
        return Ok(Some(bson::Bson::ObjectId(oid.inner())));
    }
    if let Ok(dec) = obj.extract::<PyRef<'_, Decimal128>>() {
        return Ok(Some(bson::Bson::Decimal128(dec.inner())));
    }
    if let Ok(i) = obj.extract::<PyRef<'_, Int64>>() {
        return Ok(Some(bson::Bson::Int64(i.inner())));
    }
    if let Ok(i) = obj.extract::<PyRef<'_, Int32>>() {
        return Ok(Some(bson::Bson::Int32(i.inner())));
    }
    if let Ok(bin) = obj.extract::<PyRef<'_, BsonBinary>>() {
        return Ok(Some(bson::Bson::Binary(bson::Binary {
            subtype: bin.subtype_byte().into(),
            bytes: bin.data_bytes().to_vec(),
        })));
    }
    if let Ok(ts) = obj.extract::<PyRef<'_, BsonTimestamp>>() {
        return Ok(Some(bson::Bson::Timestamp(ts.inner())));
    }
    if let Ok(re) = obj.extract::<PyRef<'_, BsonRegex>>() {
        let pattern =
            bson::raw::CString::try_from(re.pattern_str().to_string()).map_err(MongoError::from)?;
        let options =
            bson::raw::CString::try_from(re.options_str().to_string()).map_err(MongoError::from)?;
        return Ok(Some(bson::Bson::RegularExpression(bson::Regex {
            pattern,
            options,
        })));
    }
    if let Ok(js) = obj.extract::<PyRef<'_, BsonJavaScript>>() {
        let js = if let Some(scope_bytes) = js.scope_bytes() {
            let raw = checked_scope(scope_bytes, depth + 1)?;
            let scope = bson::Document::try_from(raw).map_err(MongoError::from)?;
            bson::Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: js.code_str().to_string(),
                scope,
            })
        } else {
            bson::Bson::JavaScriptCode(js.code_str().to_string())
        };
        return Ok(Some(js));
    }
    if let Ok(sym) = obj.extract::<PyRef<'_, BsonSymbol>>() {
        return Ok(Some(bson::Bson::Symbol(sym.value_str().to_string())));
    }
    if obj.is_instance_of::<MinKey>() {
        return Ok(Some(bson::Bson::MinKey));
    }
    if obj.is_instance_of::<MaxKey>() {
        return Ok(Some(bson::Bson::MaxKey));
    }
    if obj.is_instance_of::<BsonUndefined>() {
        return Ok(Some(bson::Bson::Undefined));
    }

    let py = obj.py();
    let dt_cls = datetime_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(dt_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        return Ok(Some(bson::Bson::DateTime(py_datetime_to_bson(obj)?)));
    }

    let uuid_cls = uuid_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(uuid_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let raw_bytes: Vec<u8> = obj
            .getattr(intern!(py, "bytes"))
            .and_then(|v| v.extract())
            .map_err(|e| MongoError::data(format!("failed to read UUID.bytes: {e}")))?;
        return Ok(Some(bson::Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Uuid,
            bytes: raw_bytes,
        })));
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
        return Ok(Some(bson::Bson::Decimal128(dec128)));
    }

    let pat_cls = re_pattern_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(pat_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let (pattern, options) = extract_re_pattern_parts(obj)?;
        let pattern = bson::raw::CString::try_from(pattern).map_err(MongoError::from)?;
        let options = bson::raw::CString::try_from(options).map_err(MongoError::from)?;
        return Ok(Some(bson::Bson::RegularExpression(bson::Regex {
            pattern,
            options,
        })));
    }

    Ok(None)
}

/// Convert a top-level Python mapping into a [`bson::Document`].
pub fn py_mapping_to_document(obj: &Bound<'_, PyAny>) -> Result<bson::Document, MongoError> {
    py_mapping_to_document_at_depth(obj, 0)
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

    if let Ok(dict) = obj.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            let key = extract_key_str(&k)?;
            let val_size = py_bson_value_size(&v, depth + 1)?;
            let elem_overhead = checked_add_size(key.len(), 2)?;
            let elem_size = checked_add_size(elem_overhead, val_size)?;
            total = checked_add_size(total, elem_size)?;
        }
        return Ok(total);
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
            let key = extract_key_str(&k)?;
            let val_size = py_bson_value_size(&v, depth + 1)?;
            let elem_overhead = checked_add_size(key.len(), 2)?;
            let elem_size = checked_add_size(elem_overhead, val_size)?;
            total = checked_add_size(total, elem_size)?;
        }
        return Ok(total);
    }

    Err(MongoError::data("BSON document must be a mapping"))
}

/// Compute the exact BSON wire byte length of a single Python value without intermediate allocations.
pub fn py_bson_value_size(obj: &Bound<'_, PyAny>, depth: usize) -> Result<usize, MongoError> {
    check_depth(depth)?;

    if obj.is_none()
        || obj.is_instance_of::<MinKey>()
        || obj.is_instance_of::<MaxKey>()
        || obj.is_instance_of::<BsonUndefined>()
    {
        return Ok(0);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(1);
    }
    if obj.is_instance_of::<PyInt>() {
        let val: i64 = obj
            .extract()
            .map_err(|_| MongoError::data("integer exceeds 64-bit signed BSON integer range"))?;
        return Ok(if i32::try_from(val).is_ok() { 4 } else { 8 });
    }
    if obj.is_instance_of::<PyFloat>() {
        return Ok(8);
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s
            .to_str()
            .map_err(|e| MongoError::data(format!("string is not valid UTF-8: {e}")))?;
        return checked_add_size(text.len(), 5);
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return checked_add_size(b.as_bytes().len(), 5);
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        return checked_add_size(ba.len(), 5);
    }

    if obj.is_instance_of::<ObjectId>() {
        return Ok(12);
    }
    if obj.is_instance_of::<Decimal128>() {
        return Ok(16);
    }
    if obj.is_instance_of::<Int32>() {
        return Ok(4);
    }
    if obj.is_instance_of::<Int64>() || obj.is_instance_of::<BsonTimestamp>() {
        return Ok(8);
    }
    if let Ok(bin) = obj.extract::<PyRef<'_, BsonBinary>>() {
        let overhead = if bin.subtype_byte() == 2 { 9 } else { 5 };
        return checked_add_size(bin.data_bytes().len(), overhead);
    }
    if let Ok(re) = obj.extract::<PyRef<'_, BsonRegex>>() {
        let pat_len = checked_add_size(re.pattern_str().len(), 1)?;
        let opt_len = checked_add_size(re.options_str().len(), 1)?;
        return checked_add_size(pat_len, opt_len);
    }
    if let Ok(js) = obj.extract::<PyRef<'_, BsonJavaScript>>() {
        let code_wire = checked_add_size(js.code_str().len(), 5)?;
        return if let Some(scope_bytes) = js.scope_bytes() {
            checked_scope(scope_bytes, depth + 1)?;
            let with_header = checked_add_size(4, code_wire)?;
            checked_add_size(with_header, scope_bytes.len())
        } else {
            Ok(code_wire)
        };
    }
    if let Ok(sym) = obj.extract::<PyRef<'_, BsonSymbol>>() {
        return checked_add_size(sym.value_str().len(), 5);
    }

    if obj.is_instance_of::<PyDict>() {
        return py_bson_document_size(obj, depth);
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut total: usize = 5;
        for (idx, item) in list.iter().enumerate() {
            let val_size = py_bson_value_size(&item, depth + 1)?;
            let elem_overhead = checked_add_size(decimal_digits(idx), 2)?;
            let elem_size = checked_add_size(elem_overhead, val_size)?;
            total = checked_add_size(total, elem_size)?;
        }
        return Ok(total);
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        let mut total: usize = 5;
        for (idx, item) in tuple.iter().enumerate() {
            let val_size = py_bson_value_size(&item, depth + 1)?;
            let elem_overhead = checked_add_size(decimal_digits(idx), 2)?;
            let elem_size = checked_add_size(elem_overhead, val_size)?;
            total = checked_add_size(total, elem_size)?;
        }
        return Ok(total);
    }

    if let Some(size) = stdlib_scalar_size(obj)? {
        return Ok(size);
    }
    if is_mapping(obj)? {
        return py_bson_document_size(obj, depth);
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

fn stdlib_scalar_size(obj: &Bound<'_, PyAny>) -> Result<Option<usize>, MongoError> {
    let py = obj.py();
    let dt_cls = datetime_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(dt_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let _ = py_datetime_to_bson(obj)?;
        return Ok(Some(8));
    }

    let uuid_cls = uuid_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(uuid_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        return Ok(Some(4 + 1 + 16));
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
        let _ = bson::Decimal128::from_str(text)
            .map_err(|e| MongoError::data(format!("invalid Decimal128 value: {e}")))?;
        return Ok(Some(16));
    }

    let pat_cls = re_pattern_type(py).map_err(|e| MongoError::data(e.to_string()))?;
    if obj
        .is_instance(pat_cls)
        .map_err(|e| MongoError::data(e.to_string()))?
    {
        let (pattern, options) = extract_re_pattern_parts(obj)?;
        let pat_len = checked_add_size(pattern.len(), 1)?;
        let opt_len = checked_add_size(options.len(), 1)?;
        return checked_add_size(pat_len, opt_len).map(Some);
    }

    Ok(None)
}

/// Encode a Python mapping document to BSON bytes.
#[pyfunction]
pub fn encode_bson(py: Python<'_>, doc: &Bound<'_, PyAny>) -> PyResult<Py<PyBytes>> {
    let document = py_mapping_to_document(doc).map_err(|e| e.to_py_err(py))?;
    let bytes = encode_document_checked(&document).map_err(|e| e.to_py_err(py))?;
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

    let dt_cls = datetime_type(py)?;
    if value.is_instance(dt_cls)? {
        return Ok("date");
    }
    let uuid_cls = uuid_type(py)?;
    if value.is_instance(uuid_cls)? {
        return Ok("binData");
    }
    let dec_cls = decimal_type(py)?;
    if value.is_instance(dec_cls)? {
        return Ok("decimal");
    }
    let pat_cls = re_pattern_type(py)?;
    if value.is_instance(pat_cls)? {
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
}
