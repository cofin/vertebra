//! Zero-copy BSON-to-Python decoding over borrowed `bson::RawDocument` and owned `bson::Document`.

use chrono::{Datelike, Timelike};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDateTime, PyDict, PyList, PyString, PyTzInfo};

use crate::bson_encode::{check_depth, checked_scope, uuid_type, validate_raw_depth};
use crate::bson_markers::{
    BsonBinary, BsonJavaScript, BsonRegex, BsonSymbol, BsonTimestamp, BsonUndefined, MaxKey, MinKey,
};
use crate::bson_types::{Decimal128, Int32, Int64, ObjectId};
use crate::error::MongoError;

/// Options controlling how BSON primitives decode into Python objects.
#[derive(Clone, Copy, Debug, Default)]
pub struct DecodeOptions {
    pub preserve_int_types: bool,
    pub preserve_binary: bool,
    pub uuid_standard: bool,
}

/// Parse the `uuid_representation` string option into `uuid_standard: bool`.
pub fn parse_uuid_representation(raw: &str) -> Result<bool, MongoError> {
    match raw {
        "standard" => Ok(true),
        "unspecified" => Ok(false),
        other => Err(MongoError::config(format!(
            "unsupported uuid_representation {other:?}; expected \"standard\" or \"unspecified\""
        ))),
    }
}

fn bson_datetime_to_py<'py>(py: Python<'py>, dt: bson::DateTime) -> PyResult<Bound<'py, PyAny>> {
    let millis = dt.timestamp_millis();
    let utc_dt = chrono::DateTime::from_timestamp_millis(millis).ok_or_else(|| {
        MongoError::data(format!("BSON datetime {millis} ms out of range")).to_py_err(py)
    })?;
    let utc = PyTzInfo::utc(py)?;
    PyDateTime::new(
        py,
        utc_dt.year(),
        utc_dt.month() as u8,
        utc_dt.day() as u8,
        utc_dt.hour() as u8,
        utc_dt.minute() as u8,
        utc_dt.second() as u8,
        utc_dt.timestamp_subsec_micros(),
        Some(&utc),
    )
    .map(Bound::into_any)
    .map_err(|e| MongoError::data(format!("BSON datetime out of Python range: {e}")).to_py_err(py))
}

fn decode_binary_to_py<'py>(
    py: Python<'py>,
    bytes: &[u8],
    subtype: bson::spec::BinarySubtype,
    opts: DecodeOptions,
) -> PyResult<Bound<'py, PyAny>> {
    let subtype_byte = u8::from(subtype);
    if opts.uuid_standard && subtype_byte == 4 && bytes.len() == 16 {
        return uuid_type(py)?.call1((py.None(), PyBytes::new(py, bytes)));
    }
    if !opts.preserve_binary && subtype_byte == 0 {
        return Ok(PyBytes::new(py, bytes).into_any());
    }
    wrap_py(py, BsonBinary::from_parts(bytes.to_vec(), subtype_byte))
}

#[inline]
fn wrap_py<'py, T>(py: Python<'py>, value: T) -> PyResult<Bound<'py, PyAny>>
where
    T: pyo3::PyClass + Into<pyo3::PyClassInitializer<T>>,
{
    Ok(Py::new(py, value)?.into_bound(py).into_any())
}

fn raw_bson_ref_to_py_depth<'py>(
    py: Python<'py>,
    value: bson::RawBsonRef<'_>,
    opts: DecodeOptions,
    depth: usize,
) -> PyResult<Bound<'py, PyAny>> {
    check_depth(depth).map_err(|e| e.to_py_err(py))?;
    match value {
        bson::RawBsonRef::Double(v) => Ok(v.into_pyobject(py)?.into_any()),
        bson::RawBsonRef::String(s) => Ok(PyString::new(py, s).into_any()),
        bson::RawBsonRef::Array(arr) => {
            let list = PyList::empty(py);
            for item_res in arr {
                let item = item_res.map_err(|e| MongoError::from(e).to_py_err(py))?;
                list.append(raw_bson_ref_to_py_depth(py, item, opts, depth + 1)?)?;
            }
            Ok(list.into_any())
        }
        bson::RawBsonRef::Document(doc) => {
            Ok(raw_document_to_py_dict_depth(py, doc, opts, depth)?.into_any())
        }
        bson::RawBsonRef::Boolean(b) => Ok(PyBool::new(py, b).to_owned().into_any()),
        bson::RawBsonRef::Null => Ok(py.None().into_bound(py)),
        bson::RawBsonRef::RegularExpression(re) => wrap_py(
            py,
            BsonRegex::from_parts(
                re.pattern.as_str().to_string(),
                re.options.as_str().to_string(),
            ),
        ),
        bson::RawBsonRef::JavaScriptCode(code) => {
            wrap_py(py, BsonJavaScript::from_parts(code.to_string(), None))
        }
        bson::RawBsonRef::JavaScriptCodeWithScope(js) => {
            validate_raw_depth(bson::RawBsonRef::Document(js.scope), depth + 1)
                .map_err(|e| e.to_py_err(py))?;
            wrap_py(
                py,
                BsonJavaScript::from_parts(js.code.to_string(), Some(js.scope.as_bytes().to_vec())),
            )
        }
        bson::RawBsonRef::Int32(v) if opts.preserve_int_types => wrap_py(py, Int32::from_inner(v)),
        bson::RawBsonRef::Int32(v) => Ok(v.into_pyobject(py)?.into_any()),
        bson::RawBsonRef::Int64(v) if opts.preserve_int_types => wrap_py(py, Int64::from_inner(v)),
        bson::RawBsonRef::Int64(v) => Ok(v.into_pyobject(py)?.into_any()),
        bson::RawBsonRef::Timestamp(ts) => wrap_py(py, BsonTimestamp::from_inner(ts)),
        bson::RawBsonRef::Binary(bin) => decode_binary_to_py(py, bin.bytes, bin.subtype, opts),
        bson::RawBsonRef::ObjectId(oid) => wrap_py(py, ObjectId::from_inner(oid)),
        bson::RawBsonRef::DateTime(dt) => bson_datetime_to_py(py, dt),
        bson::RawBsonRef::Symbol(s) => wrap_py(py, BsonSymbol::new(s.to_string())),
        bson::RawBsonRef::Decimal128(d) => wrap_py(py, Decimal128::from_inner(d)),
        bson::RawBsonRef::Undefined => wrap_py(py, BsonUndefined::new()),
        bson::RawBsonRef::MaxKey => wrap_py(py, MaxKey::new()),
        bson::RawBsonRef::MinKey => wrap_py(py, MinKey::new()),
        bson::RawBsonRef::DbPointer(_) => {
            Err(MongoError::data("deprecated BSON DbPointer type is not supported").to_py_err(py))
        }
    }
}

fn raw_document_to_py_dict_depth<'py>(
    py: Python<'py>,
    raw_doc: &bson::RawDocument,
    opts: DecodeOptions,
    depth: usize,
) -> PyResult<Bound<'py, PyDict>> {
    check_depth(depth).map_err(|e| e.to_py_err(py))?;
    let dict = PyDict::new(py);
    for entry_res in raw_doc.iter() {
        let (key, val) = entry_res.map_err(|e| MongoError::from(e).to_py_err(py))?;
        dict.set_item(
            key.as_str(),
            raw_bson_ref_to_py_depth(py, val, opts, depth + 1)?,
        )?;
    }
    Ok(dict)
}

/// Convert a borrowed [`bson::RawDocument`] zero-copy into a Python `dict`.
pub fn raw_document_to_py_dict<'py>(
    py: Python<'py>,
    raw_doc: &bson::RawDocument,
    opts: DecodeOptions,
) -> PyResult<Bound<'py, PyDict>> {
    raw_document_to_py_dict_depth(py, raw_doc, opts, 0)
}

/// Validate raw BSON bytes via `bson::RawDocument::from_bytes` and decode zero-copy into a Python `dict`.
pub fn raw_bytes_to_py_dict<'py>(
    py: Python<'py>,
    data: &[u8],
    opts: DecodeOptions,
) -> PyResult<Bound<'py, PyDict>> {
    let raw_doc =
        bson::RawDocument::from_bytes(data).map_err(|e| MongoError::from(e).to_py_err(py))?;
    raw_document_to_py_dict(py, raw_doc, opts)
}

fn bson_to_py_depth<'py>(
    py: Python<'py>,
    value: &bson::Bson,
    opts: DecodeOptions,
    depth: usize,
) -> PyResult<Bound<'py, PyAny>> {
    check_depth(depth).map_err(|e| e.to_py_err(py))?;
    let raw_scalar = match value {
        bson::Bson::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr {
                list.append(bson_to_py_depth(py, item, opts, depth + 1)?)?;
            }
            return Ok(list.into_any());
        }
        bson::Bson::Document(doc) => {
            return Ok(document_to_py_dict_depth(py, doc, opts, depth)?.into_any());
        }
        bson::Bson::RegularExpression(re) => {
            return wrap_py(
                py,
                BsonRegex::from_parts(
                    re.pattern.as_str().to_string(),
                    re.options.as_str().to_string(),
                ),
            );
        }
        bson::Bson::JavaScriptCodeWithScope(js) => {
            let scope_bytes = js
                .scope
                .to_vec()
                .map_err(|e| MongoError::from(e).to_py_err(py))?;
            checked_scope(&scope_bytes, depth + 1).map_err(|e| e.to_py_err(py))?;
            return wrap_py(
                py,
                BsonJavaScript::from_parts(js.code.clone(), Some(scope_bytes)),
            );
        }
        bson::Bson::Binary(bin) => {
            return decode_binary_to_py(py, &bin.bytes, bin.subtype, opts);
        }
        bson::Bson::DbPointer(_) => {
            return Err(
                MongoError::data("deprecated BSON DbPointer type is not supported").to_py_err(py),
            );
        }
        bson::Bson::Double(v) => bson::RawBsonRef::Double(*v),
        bson::Bson::String(s) => bson::RawBsonRef::String(s),
        bson::Bson::Boolean(b) => bson::RawBsonRef::Boolean(*b),
        bson::Bson::Null => bson::RawBsonRef::Null,
        bson::Bson::JavaScriptCode(code) => bson::RawBsonRef::JavaScriptCode(code),
        bson::Bson::Int32(v) => bson::RawBsonRef::Int32(*v),
        bson::Bson::Int64(v) => bson::RawBsonRef::Int64(*v),
        bson::Bson::Timestamp(ts) => bson::RawBsonRef::Timestamp(*ts),
        bson::Bson::ObjectId(oid) => bson::RawBsonRef::ObjectId(*oid),
        bson::Bson::DateTime(dt) => bson::RawBsonRef::DateTime(*dt),
        bson::Bson::Symbol(s) => bson::RawBsonRef::Symbol(s),
        bson::Bson::Decimal128(d) => bson::RawBsonRef::Decimal128(*d),
        bson::Bson::Undefined => bson::RawBsonRef::Undefined,
        bson::Bson::MaxKey => bson::RawBsonRef::MaxKey,
        bson::Bson::MinKey => bson::RawBsonRef::MinKey,
    };
    raw_bson_ref_to_py_depth(py, raw_scalar, opts, depth)
}

fn document_to_py_dict_depth<'py>(
    py: Python<'py>,
    doc: &bson::Document,
    opts: DecodeOptions,
    depth: usize,
) -> PyResult<Bound<'py, PyDict>> {
    check_depth(depth).map_err(|e| e.to_py_err(py))?;
    let dict = PyDict::new(py);
    for (key, val) in doc {
        dict.set_item(key.as_str(), bson_to_py_depth(py, val, opts, depth + 1)?)?;
    }
    Ok(dict)
}

/// Convert an owned [`bson::Document`] directly into a Python `dict` without re-serializing to
/// raw BSON bytes.
pub fn document_to_py_dict<'py>(
    py: Python<'py>,
    doc: &bson::Document,
    opts: DecodeOptions,
) -> PyResult<Bound<'py, PyDict>> {
    document_to_py_dict_depth(py, doc, opts, 0)
}

/// Decode raw BSON bytes zero-copy into a Python `dict`.
#[pyfunction]
#[pyo3(signature = (data, preserve_int_types = false, preserve_binary = false, uuid_representation = "standard"))]
pub fn decode_bson(
    py: Python<'_>,
    data: &[u8],
    preserve_int_types: bool,
    preserve_binary: bool,
    uuid_representation: &str,
) -> PyResult<Py<PyDict>> {
    let uuid_standard =
        parse_uuid_representation(uuid_representation).map_err(|e| e.to_py_err(py))?;
    let opts = DecodeOptions {
        preserve_int_types,
        preserve_binary,
        uuid_standard,
    };
    Ok(raw_bytes_to_py_dict(py, data, opts)?.unbind())
}

/// Register BSON decoding functions on `vertebra.db.adapters.mongodb._native`.
pub fn register_bson_decode(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(decode_bson, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bson_encode::{encode_bson, py_mapping_to_document};
    use vertebra_db::py_errors::resolve_db_exceptions;

    #[test]
    fn test_roundtrip_all_standard_and_wrapper_types() {
        Python::attach(|py| {
            let input = PyDict::new(py);
            input.set_item("null", py.None()).unwrap();
            input.set_item("bool_t", true).unwrap();
            input.set_item("bool_f", false).unwrap();
            input.set_item("int32", 42i32).unwrap();
            input.set_item("int64", 5_000_000_000i64).unwrap();
            input.set_item("double", 3.5f64).unwrap();
            input.set_item("str", "vertebra").unwrap();
            input.set_item("bytes", PyBytes::new(py, b"abc")).unwrap();

            let oid = Py::new(py, ObjectId::new(py, None).unwrap()).unwrap();
            input.set_item("oid", oid.clone_ref(py)).unwrap();

            let dec = Py::new(
                py,
                Decimal128::new(py, PyString::new(py, "123.4500").as_any()).unwrap(),
            )
            .unwrap();
            input.set_item("dec", dec.clone_ref(py)).unwrap();

            let bin_user = Py::new(py, BsonBinary::new(vec![7, 8, 9], 128)).unwrap();
            input.set_item("bin_user", bin_user.clone_ref(py)).unwrap();

            let ts = Py::new(py, BsonTimestamp::new(1700000000, 4)).unwrap();
            input.set_item("ts", ts.clone_ref(py)).unwrap();

            let regex = Py::new(
                py,
                BsonRegex::new(py, "^hello$".to_string(), "mi".to_string()).unwrap(),
            )
            .unwrap();
            input.set_item("regex", regex.clone_ref(py)).unwrap();

            let js = Py::new(
                py,
                BsonJavaScript::new(py, "function() { return 1; }".to_string(), None).unwrap(),
            )
            .unwrap();
            input.set_item("js", js.clone_ref(py)).unwrap();

            let scope_bytes = bson::doc! { "n": 9i32 }.to_vec().unwrap();
            let js_scope = Py::new(
                py,
                BsonJavaScript::new(py, "return n;".to_string(), Some(scope_bytes)).unwrap(),
            )
            .unwrap();
            input.set_item("js_scope", js_scope.clone_ref(py)).unwrap();

            let sym = Py::new(py, BsonSymbol::new("sym1".to_string())).unwrap();
            input.set_item("sym", sym.clone_ref(py)).unwrap();

            let mink = Py::new(py, MinKey::new()).unwrap();
            let maxk = Py::new(py, MaxKey::new()).unwrap();
            let undef = Py::new(py, BsonUndefined::new()).unwrap();
            input.set_item("mink", mink.clone_ref(py)).unwrap();
            input.set_item("maxk", maxk.clone_ref(py)).unwrap();
            input.set_item("undef", undef.clone_ref(py)).unwrap();

            let dt_mod = py.import("datetime").unwrap();
            let utc = dt_mod.getattr("timezone").unwrap().getattr("utc").unwrap();
            let dt = dt_mod
                .getattr("datetime")
                .unwrap()
                .call1((2026, 3, 15, 12, 30, 45, 123000, &utc))
                .unwrap();
            input.set_item("dt", &dt).unwrap();

            let uuid_mod = py.import("uuid").unwrap();
            let u = uuid_mod
                .getattr("UUID")
                .unwrap()
                .call1(("12345678-1234-5678-1234-567812345678",))
                .unwrap();
            input.set_item("uuid", &u).unwrap();

            let sub = PyDict::new(py);
            sub.set_item("nested", PyList::new(py, [1i32, 2i32, 3i32]).unwrap())
                .unwrap();
            input.set_item("sub", sub).unwrap();

            let raw_bytes = encode_bson(py, input.as_any()).unwrap();
            let opts = DecodeOptions {
                preserve_int_types: false,
                preserve_binary: false,
                uuid_standard: true,
            };
            let decoded_raw = raw_bytes_to_py_dict(py, raw_bytes.as_bytes(py), opts).unwrap();
            assert!(decoded_raw.eq(&input).unwrap());

            let owned_doc = py_mapping_to_document(input.as_any()).unwrap();
            let decoded_owned = document_to_py_dict(py, &owned_doc, opts).unwrap();
            assert!(decoded_owned.eq(&input).unwrap());
        });
    }

    #[test]
    fn test_preserve_int_types_and_binary_flags() {
        Python::attach(|py| {
            let input = PyDict::new(py);
            input.set_item("i32", 7i32).unwrap();
            input.set_item("i64", 5_000_000_000i64).unwrap();
            input.set_item("raw", PyBytes::new(py, b"hi")).unwrap();
            let uuid_mod = py.import("uuid").unwrap();
            let u = uuid_mod
                .getattr("UUID")
                .unwrap()
                .call1(("12345678-1234-5678-1234-567812345678",))
                .unwrap();
            input.set_item("u", u).unwrap();

            let encoded = encode_bson(py, input.as_any()).unwrap();
            let raw = encoded.as_bytes(py);

            let preserved = decode_bson(py, raw, true, true, "unspecified").unwrap();
            let preserved_b = preserved.bind(py);
            assert!(
                preserved_b
                    .get_item("i32")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<Int32>()
            );
            assert!(
                preserved_b
                    .get_item("i64")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<Int64>()
            );
            assert!(
                preserved_b
                    .get_item("raw")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<BsonBinary>()
            );
            let u_val = preserved_b.get_item("u").unwrap().unwrap();
            assert!(u_val.is_instance_of::<BsonBinary>());
            assert_eq!(
                u_val.extract::<PyRef<'_, BsonBinary>>().unwrap().subtype(),
                4
            );

            let default_dec = decode_bson(py, raw, false, false, "standard").unwrap();
            let default_b = default_dec.bind(py);
            assert!(
                !default_b
                    .get_item("i32")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<Int32>()
            );
            assert!(
                default_b
                    .get_item("raw")
                    .unwrap()
                    .unwrap()
                    .is_instance_of::<PyBytes>()
            );
            let uuid_cls = uuid_type(py).unwrap();
            assert!(
                default_b
                    .get_item("u")
                    .unwrap()
                    .unwrap()
                    .is_instance(uuid_cls)
                    .unwrap()
            );
        });
    }

    #[test]
    fn test_decode_rejects_truncated_and_trailing_bytes() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");

            let err = decode_bson(py, b"\x05\x00\x00", false, false, "standard")
                .expect_err("truncated payload must fail");
            assert!(err.is_instance(py, types.data.bind(py)));

            let err = decode_bson(py, b"\x05\x00\x00\x00\x00\x00", false, false, "standard")
                .expect_err("trailing byte must fail");
            assert!(err.is_instance(py, types.data.bind(py)));

            let bad_utf8 = b"\x0f\x00\x00\x00\x02a\x00\x03\x00\x00\x00\xff\xfe\x00\x00";
            let err = decode_bson(py, bad_utf8, false, false, "standard")
                .expect_err("invalid UTF-8 must fail");
            assert!(err.is_instance(py, types.data.bind(py)));
        });
    }

    #[test]
    fn test_uuid_representation_parsing() {
        assert!(parse_uuid_representation("standard").unwrap());
        assert!(!parse_uuid_representation("unspecified").unwrap());
        let err = parse_uuid_representation("java").expect_err("unknown mode must fail");
        assert!(matches!(err, MongoError::ImproperConfiguration { .. }));

        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let py_err = decode_bson(py, b"\x05\x00\x00\x00\x00", false, false, "java")
                .expect_err("bad uuid_representation must raise ImproperConfigurationError");
            assert!(py_err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }
}
