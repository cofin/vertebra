//! Python parameter extraction (`Db2Param`) and result row conversion (`Db2CellValue` -> Python
//! objects) with free-threaded safe buffer access via `vertebra_db::py_bytes`.

use chrono::{Datelike, NaiveDate, NaiveTime, Timelike};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMapping, PySequence, PyString,
    PyTuple, PyType,
};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};

use crate::codecs::{Db2CellValue, Db2ColumnMeta, Db2Param};
use crate::errors::{Db2Error, db2_error_to_py};

const MAX_DB2_DECIMAL_DIGITS: usize = 31;

struct PyCodecTypes {
    decimal: Py<PyType>,
    date: Py<PyType>,
    time: Py<PyType>,
    datetime: Py<PyType>,
    utc: Py<PyAny>,
    encode_json: Py<PyAny>,
    memoryview: Py<PyType>,
}

static PY_CODEC_TYPES: PyOnceLock<PyCodecTypes> = PyOnceLock::new();

fn codec_types(py: Python<'_>) -> PyResult<&'static PyCodecTypes> {
    PY_CODEC_TYPES.get_or_try_init(py, || {
        let decimal_mod = py.import("decimal")?;
        let dt_mod = py.import("datetime")?;
        let builtins = py.import("builtins")?;
        let utc = dt_mod.getattr("timezone")?.getattr("utc")?.unbind();
        let encode_json = match py.import("vertebra.utils.serializers") {
            Ok(mod_ser) => mod_ser.getattr("encode_json")?.unbind(),
            Err(_) => py.import("json")?.getattr("dumps")?.unbind(),
        };
        Ok(PyCodecTypes {
            decimal: decimal_mod
                .getattr("Decimal")?
                .cast_into::<PyType>()?
                .unbind(),
            date: dt_mod.getattr("date")?.cast_into::<PyType>()?.unbind(),
            time: dt_mod.getattr("time")?.cast_into::<PyType>()?.unbind(),
            datetime: dt_mod.getattr("datetime")?.cast_into::<PyType>()?.unbind(),
            utc,
            encode_json,
            memoryview: builtins
                .getattr("memoryview")?
                .cast_into::<PyType>()?
                .unbind(),
        })
    })
}

fn serialize_json_param(
    py: Python<'_>,
    types: &PyCodecTypes,
    obj: &Bound<'_, PyAny>,
) -> Result<String, Db2Error> {
    let encoded = types
        .encode_json
        .bind(py)
        .call1((obj,))
        .map_err(|err| Db2Error::data(err.to_string()))?;
    if let Ok(s) = encoded.cast::<PyString>() {
        return s
            .to_str()
            .map(ToString::to_string)
            .map_err(|err| Db2Error::data(err.to_string()));
    }
    if let Ok(b) = encoded.cast::<PyBytes>() {
        return std::str::from_utf8(b.as_bytes())
            .map(ToString::to_string)
            .map_err(|err| Db2Error::data(err.to_string()));
    }
    Err(Db2Error::data(
        "JSON encoder must return str or UTF-8 bytes for Db2 parameters",
    ))
}

fn is_rejected_param_container(py: Python<'_>, obj: &Bound<'_, PyAny>) -> bool {
    if obj.is_instance_of::<PyString>()
        || obj.is_instance_of::<PyBytes>()
        || obj.is_instance_of::<PyByteArray>()
        || obj.is_instance_of::<PyDict>()
        || obj.cast::<PyMapping>().is_ok()
    {
        return true;
    }
    if let Ok(types) = codec_types(py)
        && obj.is_instance(types.memoryview.bind(py)).unwrap_or(false)
    {
        return true;
    }
    false
}

/// Extract a single [`Db2Param`] from a Python object.
pub fn py_any_to_db2_param(py: Python<'_>, obj: &Bound<'_, PyAny>) -> Result<Db2Param, Db2Error> {
    if obj.is_none() {
        return Ok(Db2Param::Null);
    }
    if let Ok(b) = obj.cast::<PyBool>() {
        return Ok(Db2Param::Bool(b.is_true()));
    }
    if let Ok(i) = obj.cast::<PyInt>() {
        if let Ok(v) = i.extract::<i64>() {
            return Ok(Db2Param::Int64(v));
        }
        let text = i
            .str()
            .and_then(|s| Ok(s.to_str()?.to_string()))
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let digits = text.strip_prefix('-').unwrap_or(&text);
        if digits.len() > MAX_DB2_DECIMAL_DIGITS {
            return Err(Db2Error::data(format!(
                "integer parameter exceeds Db2 DECIMAL({MAX_DB2_DECIMAL_DIGITS}) precision"
            )));
        }
        return Ok(Db2Param::Decimal(text));
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        let v = f
            .extract::<f64>()
            .map_err(|err| Db2Error::data(err.to_string()))?;
        return Ok(Db2Param::Float64(v));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s.to_str().map_err(|err| Db2Error::data(err.to_string()))?;
        return Ok(Db2Param::String(text.to_string()));
    }
    if let Some(bytes) = copy_bytes_like(obj) {
        return Ok(Db2Param::Bytes(bytes));
    }

    let types = codec_types(py).map_err(|err| Db2Error::internal(err.to_string()))?;

    if obj
        .is_instance(types.decimal.bind(py))
        .map_err(|err| Db2Error::data(err.to_string()))?
    {
        let is_finite = obj
            .call_method0("is_finite")
            .and_then(|v| v.extract::<bool>())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        if !is_finite {
            return Err(Db2Error::data(
                "Decimal NaN and Infinity are not supported as Db2 parameters",
            ));
        }
        let formatted = obj
            .call_method1("__format__", ("f",))
            .and_then(|s| s.extract::<String>())
            .or_else(|_| obj.str().and_then(|s| Ok(s.to_str()?.to_string())))
            .map_err(|err| Db2Error::data(err.to_string()))?;
        return Ok(Db2Param::Decimal(formatted));
    }

    if obj
        .is_instance(types.datetime.bind(py))
        .map_err(|err| Db2Error::data(err.to_string()))?
    {
        let tzinfo = obj
            .getattr("tzinfo")
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let dt_bound = if tzinfo.is_none() {
            obj.clone()
        } else {
            obj.call_method1("astimezone", (types.utc.bind(py),))
                .map_err(|err| Db2Error::data(err.to_string()))?
        };
        let year: i32 = dt_bound
            .getattr("year")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let month: u32 = dt_bound
            .getattr("month")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let day: u32 = dt_bound
            .getattr("day")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let hour: u32 = dt_bound
            .getattr("hour")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let minute: u32 = dt_bound
            .getattr("minute")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let second: u32 = dt_bound
            .getattr("second")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let micro: u32 = dt_bound
            .getattr("microsecond")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let date = NaiveDate::from_ymd_opt(year, month, day)
            .ok_or_else(|| Db2Error::data("invalid datetime date components"))?;
        let dt = date
            .and_hms_micro_opt(hour, minute, second, micro)
            .ok_or_else(|| Db2Error::data("invalid datetime time components"))?;
        return Ok(Db2Param::Timestamp(dt));
    }

    if obj
        .is_instance(types.date.bind(py))
        .map_err(|err| Db2Error::data(err.to_string()))?
    {
        let year: i32 = obj
            .getattr("year")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let month: u32 = obj
            .getattr("month")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let day: u32 = obj
            .getattr("day")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let date = NaiveDate::from_ymd_opt(year, month, day)
            .ok_or_else(|| Db2Error::data("invalid date components"))?;
        return Ok(Db2Param::Date(date));
    }

    if obj
        .is_instance(types.time.bind(py))
        .map_err(|err| Db2Error::data(err.to_string()))?
    {
        let tzinfo = obj
            .getattr("tzinfo")
            .map_err(|err| Db2Error::data(err.to_string()))?;
        if !tzinfo.is_none() {
            return Err(Db2Error::data(
                "timezone-aware time is not supported by Db2 TIME; pass a naive time",
            ));
        }
        let hour: u32 = obj
            .getattr("hour")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let minute: u32 = obj
            .getattr("minute")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let second: u32 = obj
            .getattr("second")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let micro: u32 = obj
            .getattr("microsecond")
            .and_then(|v| v.extract())
            .map_err(|err| Db2Error::data(err.to_string()))?;
        let time = NaiveTime::from_hms_micro_opt(hour, minute, second, micro)
            .ok_or_else(|| Db2Error::data("invalid time components"))?;
        return Ok(Db2Param::Time(time));
    }

    if obj.is_instance_of::<PyDict>() || obj.is_instance_of::<PyList>() {
        return Ok(Db2Param::String(serialize_json_param(py, types, obj)?));
    }

    match copy_contiguous_buffer(obj) {
        Ok(Some(bytes)) => return Ok(Db2Param::Bytes(bytes)),
        Ok(None) => {}
        Err(err) => return Err(Db2Error::data(err.to_string())),
    }

    let type_name = obj
        .get_type()
        .qualname()
        .map(|s| s.to_string())
        .unwrap_or_else(|_| "<unknown>".to_string());
    Err(Db2Error::data(format!(
        "unsupported Db2 parameter type `{type_name}`"
    )))
}

/// Extract a positional parameter sequence (`tuple`, `list`, or sequence) into `Vec<Db2Param>`.
///
/// Rejects bare `str`, `bytes`, `bytearray`, `memoryview`, and mappings with `ProgrammingError`.
pub fn extract_py_params(
    py: Python<'_>,
    raw: Option<&Bound<'_, PyAny>>,
) -> Result<Vec<Db2Param>, Db2Error> {
    let Some(obj) = raw else {
        return Ok(Vec::new());
    };
    if obj.is_none() {
        return Ok(Vec::new());
    }
    if is_rejected_param_container(py, obj) {
        return Err(Db2Error::programming(
            "Db2 positional parameters must be a sequence (tuple or list), not str, bytes, or mapping",
        ));
    }

    if let Ok(tuple) = obj.cast::<PyTuple>() {
        let mut out = Vec::with_capacity(tuple.len());
        for item in tuple.iter() {
            out.push(py_any_to_db2_param(py, &item)?);
        }
        return Ok(out);
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(py_any_to_db2_param(py, &item)?);
        }
        return Ok(out);
    }
    if let Ok(seq) = obj.cast::<PySequence>() {
        let len = seq.len().unwrap_or(0);
        let mut out = Vec::with_capacity(len);
        let iter = seq
            .try_iter()
            .map_err(|err| Db2Error::programming(err.to_string()))?;
        for item in iter {
            let bound = item.map_err(|err| Db2Error::programming(err.to_string()))?;
            out.push(py_any_to_db2_param(py, &bound)?);
        }
        return Ok(out);
    }

    Err(Db2Error::programming(
        "Db2 positional parameters must be a sequence (tuple or list)",
    ))
}

/// Extract a sequence or iterable of positional parameter sequences for `executemany`.
pub fn extract_py_param_sets(
    py: Python<'_>,
    raw: &Bound<'_, PyAny>,
) -> Result<Vec<Vec<Db2Param>>, Db2Error> {
    if is_rejected_param_container(py, raw) {
        return Err(Db2Error::programming(
            "Db2 executemany parameter_sets must be an iterable of positional sequences",
        ));
    }
    let iter = raw
        .try_iter()
        .map_err(|err| Db2Error::programming(format!("parameter_sets is not iterable: {err}")))?;
    let mut sets = Vec::new();
    for item in iter {
        let bound = item.map_err(|err| Db2Error::programming(err.to_string()))?;
        sets.push(extract_py_params(py, Some(&bound))?);
    }
    Ok(sets)
}

/// Convert a [`Db2CellValue`] into its canonical Python object representation.
pub fn cell_to_py(py: Python<'_>, value: &Db2CellValue) -> PyResult<Py<PyAny>> {
    match value {
        Db2CellValue::Null => Ok(py.None()),
        Db2CellValue::Bool(b) => Ok((*b).into_pyobject(py)?.to_owned().into_any().unbind()),
        Db2CellValue::Int64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        Db2CellValue::Float64(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        Db2CellValue::Decimal(s) => {
            let types = codec_types(py)?;
            Ok(types.decimal.bind(py).call1((s.as_str(),))?.unbind())
        }
        Db2CellValue::String(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        Db2CellValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
        Db2CellValue::Date(d) => {
            let types = codec_types(py)?;
            Ok(types
                .date
                .bind(py)
                .call1((d.year(), d.month(), d.day()))?
                .unbind())
        }
        Db2CellValue::Time(t) => {
            let types = codec_types(py)?;
            let micro = t.nanosecond() / 1_000;
            Ok(types
                .time
                .bind(py)
                .call1((t.hour(), t.minute(), t.second(), micro))?
                .unbind())
        }
        Db2CellValue::Timestamp(dt) => {
            let types = codec_types(py)?;
            let d = dt.date();
            let t = dt.time();
            let micro = t.nanosecond() / 1_000;
            Ok(types
                .datetime
                .bind(py)
                .call1((
                    d.year(),
                    d.month(),
                    d.day(),
                    t.hour(),
                    t.minute(),
                    t.second(),
                    micro,
                    types.utc.bind(py),
                ))?
                .unbind())
        }
        Db2CellValue::Lob(_) => Err(db2_error_to_py(
            py,
            Db2Error::config("LOB values must be read through stream_lob instead of row fetch"),
        )),
    }
}

/// Convert a row slice into a Python `tuple`.
pub fn row_to_py_tuple(py: Python<'_>, row: &[Db2CellValue]) -> PyResult<Py<PyTuple>> {
    let mut cells = Vec::with_capacity(row.len());
    for cell in row {
        cells.push(cell_to_py(py, cell)?);
    }
    Ok(PyTuple::new(py, cells)?.unbind())
}

/// Convert a row slice and column metadata into a Python `dict[str, Any]`.
pub fn row_to_py_dict(
    py: Python<'_>,
    cols: &[Db2ColumnMeta],
    row: &[Db2CellValue],
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    for (col, cell) in cols.iter().zip(row.iter()) {
        dict.set_item(col.name.as_str(), cell_to_py(py, cell)?)?;
    }
    Ok(dict.unbind())
}

/// Convert multiple rows into a Python `list[dict[str, Any]]`, allocating column-name strings once.
pub fn rows_to_py_dicts(
    py: Python<'_>,
    cols: &[Db2ColumnMeta],
    rows: &[Vec<Db2CellValue>],
) -> PyResult<Py<PyAny>> {
    let keys: Vec<Bound<'_, PyString>> = cols
        .iter()
        .map(|col| PyString::new(py, col.name.as_str()))
        .collect();
    let mut dicts = Vec::with_capacity(rows.len());
    for row in rows {
        let dict = PyDict::new(py);
        for (key, cell) in keys.iter().zip(row.iter()) {
            dict.set_item(key, cell_to_py(py, cell)?)?;
        }
        dicts.push(dict);
    }
    Ok(PyList::new(py, dicts)?.into_any().unbind())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use super::*;
    use crate::codecs::Db2SqlType;
    use crate::errors::Db2ErrorKind;

    #[test]
    fn test_bool_before_int_and_bare_string_rejected() {
        Python::initialize();
        Python::attach(|py| {
            let tuple = py
                .eval(
                    &CString::new("(True, 1, None, 2.5)").expect("c"),
                    None,
                    None,
                )
                .expect("eval");
            let params = extract_py_params(py, Some(&tuple)).expect("extract");
            assert_eq!(
                params,
                vec![
                    Db2Param::Bool(true),
                    Db2Param::Int64(1),
                    Db2Param::Null,
                    Db2Param::Float64(2.5),
                ]
            );

            let bare_str = PyString::new(py, "abc");
            let err = extract_py_params(py, Some(bare_str.as_any())).expect_err("bare str");
            assert_eq!(err.kind, Db2ErrorKind::Programming);

            let bare_bytes = PyBytes::new(py, b"abc");
            assert_eq!(
                extract_py_params(py, Some(bare_bytes.as_any()))
                    .expect_err("bare bytes")
                    .kind,
                Db2ErrorKind::Programming
            );

            let mapping = PyDict::new(py);
            assert_eq!(
                extract_py_params(py, Some(mapping.as_any()))
                    .expect_err("dict")
                    .kind,
                Db2ErrorKind::Programming
            );
        });
    }

    #[test]
    fn test_big_int_and_decimal_nan_handling() {
        Python::initialize();
        Python::attach(|py| {
            let big = py
                .eval(&CString::new("(10**20,)").expect("c"), None, None)
                .expect("eval");
            let params = extract_py_params(py, Some(&big)).expect("big int");
            assert_eq!(
                params,
                vec![Db2Param::Decimal("100000000000000000000".to_string())]
            );

            let too_big = py
                .eval(&CString::new("(10**35,)").expect("c"), None, None)
                .expect("eval");
            let err = extract_py_params(py, Some(&too_big)).expect_err("too big");
            assert_eq!(err.kind, Db2ErrorKind::Data);

            let dec_nan = py
                .eval(
                    &CString::new("(__import__('decimal').Decimal('NaN'),)").expect("c"),
                    None,
                    None,
                )
                .expect("eval");
            assert_eq!(
                extract_py_params(py, Some(&dec_nan)).expect_err("nan").kind,
                Db2ErrorKind::Data
            );

            let dec_inf = py
                .eval(
                    &CString::new("(__import__('decimal').Decimal('Infinity'),)").expect("c"),
                    None,
                    None,
                )
                .expect("eval");
            assert_eq!(
                extract_py_params(py, Some(&dec_inf)).expect_err("inf").kind,
                Db2ErrorKind::Data
            );
        });
    }

    #[test]
    fn test_temporals_bytes_json_and_utc_datetime_roundtrip() {
        Python::initialize();
        Python::attach(|py| {
            let expr = CString::new(concat!(
                "(__import__('datetime').date(2026, 12, 8), ",
                "__import__('datetime').time(10, 20, 30, 456000), ",
                "__import__('datetime').datetime(2026, 12, 8, 10, 20, 30, 456000), ",
                "__import__('datetime').datetime(2026, 12, 8, 12, 0, 0, tzinfo=__import__('datetime').timezone(__import__('datetime').timedelta(hours=2))), ",
                "bytearray(b'xyz'), ",
                "memoryview(b'mv'), ",
                "{'nested': [1, True], 'tag': 'vtb'}, ",
                "['alpha', 42])"
            ))
            .expect("c");
            let obj = py.eval(&expr, None, None).expect("eval");
            let params = extract_py_params(py, Some(&obj)).expect("extract");
            let expected_date = NaiveDate::from_ymd_opt(2026, 12, 8).expect("d");
            let expected_time = NaiveTime::from_hms_micro_opt(10, 20, 30, 456_000).expect("t");
            let expected_dt = expected_date
                .and_hms_micro_opt(10, 20, 30, 456_000)
                .expect("dt");
            let expected_utc_dt = expected_date
                .and_hms_micro_opt(10, 0, 0, 0)
                .expect("utc dt");
            assert_eq!(params[0], Db2Param::Date(expected_date));
            assert_eq!(params[1], Db2Param::Time(expected_time));
            assert_eq!(params[2], Db2Param::Timestamp(expected_dt));
            assert_eq!(params[3], Db2Param::Timestamp(expected_utc_dt));
            assert_eq!(params[4], Db2Param::Bytes(b"xyz".to_vec()));
            assert_eq!(params[5], Db2Param::Bytes(b"mv".to_vec()));
            let Db2Param::String(ref dict_json) = params[6] else {
                panic!("expected String for dict JSON param");
            };
            assert!(dict_json.contains("\"tag\"") && dict_json.contains("\"vtb\""));
            let Db2Param::String(ref list_json) = params[7] else {
                panic!("expected String for list JSON param");
            };
            assert!(list_json.contains("\"alpha\"") && list_json.contains("42"));

            let aware_time = py
                .eval(
                    &CString::new(
                        "(__import__('datetime').time(10, 20, tzinfo=__import__('datetime').timezone.utc),)",
                    )
                    .expect("c"),
                    None,
                    None,
                )
                .expect("eval");
            assert_eq!(
                extract_py_params(py, Some(&aware_time))
                    .expect_err("aware time")
                    .kind,
                Db2ErrorKind::Data
            );
        });
    }

    #[test]
    fn test_param_sets_and_cell_row_round_trip() {
        Python::initialize();
        Python::attach(|py| {
            let sets_obj = py
                .eval(
                    &CString::new("[(1, 'a'), (2, 'b')]").expect("c"),
                    None,
                    None,
                )
                .expect("eval");
            let sets = extract_py_param_sets(py, &sets_obj).expect("param sets");
            assert_eq!(sets.len(), 2);
            assert_eq!(
                sets[0],
                vec![Db2Param::Int64(1), Db2Param::String("a".to_string())]
            );

            let d = NaiveDate::from_ymd_opt(2026, 5, 1).expect("d");
            let t = NaiveTime::from_hms_micro_opt(8, 9, 10, 123_000).expect("t");
            let dt = d.and_hms_micro_opt(8, 9, 10, 123_000).expect("dt");
            let row = vec![
                Db2CellValue::Null,
                Db2CellValue::Bool(true),
                Db2CellValue::Int64(42),
                Db2CellValue::Float64(1.25),
                Db2CellValue::Decimal("12.34".to_string()),
                Db2CellValue::String("hello".to_string()),
                Db2CellValue::Bytes(b"raw".to_vec()),
                Db2CellValue::Date(d),
                Db2CellValue::Time(t),
                Db2CellValue::Timestamp(dt),
            ];
            let tup = row_to_py_tuple(py, &row).expect("tuple");
            assert_eq!(tup.bind(py).len(), row.len());
            assert!(tup.bind(py).get_item(0).expect("0").is_none());
            assert!(
                tup.bind(py)
                    .get_item(1)
                    .expect("1")
                    .extract::<bool>()
                    .expect("b")
            );
            assert_eq!(
                tup.bind(py)
                    .get_item(2)
                    .expect("2")
                    .extract::<i64>()
                    .expect("i"),
                42
            );
            assert_eq!(
                tup.bind(py)
                    .get_item(4)
                    .expect("4")
                    .str()
                    .expect("str")
                    .to_string(),
                "12.34"
            );
            assert_eq!(
                tup.bind(py)
                    .get_item(6)
                    .expect("6")
                    .extract::<Vec<u8>>()
                    .expect("bytes"),
                b"raw"
            );
            let ts_obj = tup.bind(py).get_item(9).expect("9");
            let tz_attr = ts_obj.getattr("tzinfo").expect("tzinfo");
            assert!(!tz_attr.is_none(), "decoded timestamp must be UTC-aware");

            let cols = vec![
                Db2ColumnMeta {
                    name: "id".to_string(),
                    sql_type: Db2SqlType::BigInt,
                    nullable: false,
                    display_size: Some(8),
                    precision: None,
                    scale: None,
                },
                Db2ColumnMeta {
                    name: "label".to_string(),
                    sql_type: Db2SqlType::VarChar,
                    nullable: true,
                    display_size: Some(32),
                    precision: None,
                    scale: None,
                },
            ];
            let dict = row_to_py_dict(
                py,
                &cols,
                &[
                    Db2CellValue::Int64(7),
                    Db2CellValue::String("ok".to_string()),
                ],
            )
            .expect("dict");
            let bound = dict.bind(py);
            assert_eq!(
                bound
                    .get_item("id")
                    .expect("get")
                    .expect("some")
                    .extract::<i64>()
                    .expect("i64"),
                7
            );
            assert_eq!(
                bound
                    .get_item("label")
                    .expect("get")
                    .expect("some")
                    .extract::<String>()
                    .expect("str"),
                "ok"
            );
        });
    }
}
