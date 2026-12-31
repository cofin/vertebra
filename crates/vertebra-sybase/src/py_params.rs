//! Python-to-[`SybaseParam`] conversion and parameter container alignment for `execute` / `executemany`.

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PySequence, PyString, PyTuple,
};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};

use crate::codecs::SybaseDecimal;
use crate::codecs::numeric::MAX_SYBASE_NUMERIC_PRECISION;
use crate::errors::SybaseError;
use crate::params::{RewrittenSql, SybaseParam, ensure_single_style, rewrite_sybase_sql};

static PY_MAPPING_ABC: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static PY_JSON_ENCODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn encode_json_param(obj: &Bound<'_, PyAny>) -> Result<String, SybaseError> {
    let py = obj.py();
    let encoder = PY_JSON_ENCODE
        .get_or_try_init(py, || {
            if let Ok(ser) = py.import("vertebra.utils.serializers")
                && let Ok(func) = ser.getattr("encode_json")
            {
                return Ok::<Py<PyAny>, PyErr>(func.unbind());
            }
            let json_mod = py.import("json")?;
            Ok(json_mod.getattr("dumps")?.unbind())
        })
        .map_err(|e| SybaseError::data(format!("failed to load JSON serializer: {e}")))?;
    encoder
        .bind(py)
        .call1((obj,))
        .and_then(|v| v.extract::<String>())
        .map_err(|e| SybaseError::data(format!("failed to serialize Sybase JSON parameter: {e}")))
}

fn is_py_mapping(obj: &Bound<'_, PyAny>) -> bool {
    if obj.cast::<PyDict>().is_ok() {
        return true;
    }
    let py = obj.py();
    let Ok(mapping_cls) = PY_MAPPING_ABC.get_or_try_init(py, || {
        let abc = py.import("collections.abc")?;
        Ok::<Py<PyAny>, PyErr>(abc.getattr("Mapping")?.unbind())
    }) else {
        return false;
    };
    obj.is_instance(mapping_cls.bind(py)).unwrap_or(false)
}

fn parse_decimal_string(raw: &str) -> Result<SybaseDecimal, SybaseError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SybaseError::data("Decimal parameter string is empty"));
    }
    let (negative, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };

    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(SybaseError::data(format!(
            "invalid or non-finite Decimal parameter `{raw}`"
        )));
    }

    let scale_usize = frac_part.len();
    if scale_usize > usize::from(MAX_SYBASE_NUMERIC_PRECISION) {
        return Err(SybaseError::data(format!(
            "Decimal parameter `{raw}` scale {scale_usize} exceeds Sybase maximum 38"
        )));
    }

    let sig_int = int_part.trim_start_matches('0');
    let total_digits = sig_int.len() + scale_usize;
    let precision_usize = total_digits.max(scale_usize).max(1);
    if precision_usize > usize::from(MAX_SYBASE_NUMERIC_PRECISION) {
        return Err(SybaseError::data(format!(
            "Decimal parameter `{raw}` precision {precision_usize} exceeds Sybase maximum 38"
        )));
    }

    let mut magnitude: u128 = 0;
    for b in sig_int.bytes().chain(frac_part.bytes()) {
        magnitude = magnitude
            .checked_mul(10)
            .and_then(|v| v.checked_add(u128::from(b - b'0')))
            .ok_or_else(|| {
                SybaseError::data(format!("Decimal parameter `{raw}` overflows i128"))
            })?;
    }
    if magnitude > i128::MAX as u128 {
        return Err(SybaseError::data(format!(
            "Decimal parameter `{raw}` overflows i128::MAX"
        )));
    }

    let mantissa = if negative && magnitude > 0 {
        -(magnitude as i128)
    } else {
        magnitude as i128
    };
    SybaseDecimal::new(mantissa, precision_usize as u8, scale_usize as u8)
}

/// Convert a single Python scalar value into a [`SybaseParam`].
pub fn py_any_to_sybase_param(obj: &Bound<'_, PyAny>) -> Result<SybaseParam, SybaseError> {
    if obj.is_none() {
        return Ok(SybaseParam::Null);
    }
    if let Ok(b) = obj.cast::<PyBool>() {
        return Ok(SybaseParam::Bool(b.is_true()));
    }
    if let Ok(i) = obj.cast::<PyInt>() {
        let val = i.extract::<i64>().map_err(|_| {
            SybaseError::data("integer parameter exceeds 64-bit signed BIGINT range")
        })?;
        return Ok(SybaseParam::Int64(val));
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        let val = f
            .extract::<f64>()
            .map_err(|e| SybaseError::data(e.to_string()))?;
        if !val.is_finite() {
            return Err(SybaseError::data(format!(
                "non-finite float parameter `{val}` is not supported by Sybase"
            )));
        }
        return Ok(SybaseParam::Float64(val));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s.to_str().map_err(|e| SybaseError::data(e.to_string()))?;
        return Ok(SybaseParam::String(text.to_string()));
    }
    if let Some(bytes) = copy_bytes_like(obj) {
        return Ok(SybaseParam::Bytes(bytes));
    }

    let type_name = obj
        .get_type()
        .qualname()
        .map(|s| s.to_string())
        .unwrap_or_default();
    if (type_name == "TypedParameter" || type_name.ends_with(".TypedParameter"))
        && let Ok(inner) = obj.getattr("value")
        && !inner.is(obj)
    {
        return py_any_to_sybase_param(&inner);
    }

    let module_name = obj
        .get_type()
        .module()
        .map(|s| s.to_string())
        .unwrap_or_default();

    if type_name == "Decimal" || module_name == "decimal" {
        if let Ok(is_fin) = obj
            .call_method0("is_finite")
            .and_then(|v| v.extract::<bool>())
            && !is_fin
        {
            return Err(SybaseError::data(
                "non-finite Decimal parameter (NaN/Infinity) is not supported by Sybase",
            ));
        }
        let formatted = obj
            .call_method1("__format__", ("f",))
            .and_then(|s| s.extract::<String>())
            .or_else(|_| obj.str().and_then(|s| Ok(s.to_str()?.to_string())))
            .map_err(|e| SybaseError::data(e.to_string()))?;
        return Ok(SybaseParam::Decimal(parse_decimal_string(&formatted)?));
    }

    if type_name == "datetime"
        || (module_name == "datetime"
            && obj.hasattr("hour").unwrap_or(false)
            && obj.hasattr("year").unwrap_or(false))
    {
        let dt = extract_py_datetime(obj)?;
        return Ok(SybaseParam::DateTime(dt));
    }

    if type_name == "date" || (module_name == "datetime" && obj.hasattr("year").unwrap_or(false)) {
        let date = extract_py_date(obj)?;
        return Ok(SybaseParam::Date(date));
    }

    if type_name == "time" || (module_name == "datetime" && obj.hasattr("hour").unwrap_or(false)) {
        let time = extract_py_time(obj)?;
        return Ok(SybaseParam::Time(time));
    }

    if obj.cast::<PyDict>().is_ok() || obj.cast::<PyList>().is_ok() {
        return Ok(SybaseParam::String(encode_json_param(obj)?));
    }

    match copy_contiguous_buffer(obj) {
        Ok(Some(bytes)) => return Ok(SybaseParam::Bytes(bytes)),
        Ok(None) => {}
        Err(err) => return Err(SybaseError::data(err.to_string())),
    }

    Err(SybaseError::data(format!(
        "unsupported Sybase parameter type `{type_name}`"
    )))
}

fn extract_py_date(obj: &Bound<'_, PyAny>) -> Result<NaiveDate, SybaseError> {
    let year: i32 = obj
        .getattr("year")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    let month: u32 = obj
        .getattr("month")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    let day: u32 = obj
        .getattr("day")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    NaiveDate::from_ymd_opt(year, month, day)
        .ok_or_else(|| SybaseError::data(format!("invalid date {year:04}-{month:02}-{day:02}")))
}

fn extract_py_time(obj: &Bound<'_, PyAny>) -> Result<NaiveTime, SybaseError> {
    let hour: u32 = obj
        .getattr("hour")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    let minute: u32 = obj
        .getattr("minute")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    let second: u32 = obj
        .getattr("second")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    let micro: u32 = obj
        .getattr("microsecond")
        .and_then(|v| v.extract())
        .map_err(|e| SybaseError::data(e.to_string()))?;
    NaiveTime::from_hms_micro_opt(hour, minute, second, micro)
        .ok_or_else(|| SybaseError::data("invalid time value"))
}

fn extract_py_datetime(obj: &Bound<'_, PyAny>) -> Result<NaiveDateTime, SybaseError> {
    let date = extract_py_date(obj)?;
    let time = extract_py_time(obj)?;
    Ok(date.and_time(time))
}

fn bind_params_for_rewritten(
    rewritten: &RewrittenSql,
    params: &Bound<'_, PyAny>,
) -> Result<Vec<SybaseParam>, SybaseError> {
    if params.is_none() {
        if rewritten.param_count != 0 {
            return Err(SybaseError::programming(format!(
                "SQL statement expects {} parameter(s), got None",
                rewritten.param_count
            )));
        }
        return Ok(Vec::new());
    }

    if params.cast::<PyString>().is_ok()
        || params.cast::<PyBytes>().is_ok()
        || params.cast::<PyByteArray>().is_ok()
    {
        return Err(SybaseError::programming(
            "Sybase query parameters must be a sequence or mapping, not str/bytes",
        ));
    }

    if is_py_mapping(params) {
        if rewritten.has_positional {
            return Err(SybaseError::programming(
                "mapping parameters cannot be bound to positional `?` placeholders",
            ));
        }
        let mut out = Vec::with_capacity(rewritten.named_order.len());
        for name in &rewritten.named_order {
            let value = params
                .get_item(name.as_str())
                .or_else(|_| params.get_item(format!("@{name}")))
                .or_else(|_| params.get_item(format!(":{name}")))
                .map_err(|_| {
                    SybaseError::programming(format!("missing named SQL parameter `{name}`"))
                })?;
            out.push(py_any_to_sybase_param(&value)?);
        }
        return Ok(out);
    }

    if !rewritten.named_order.is_empty() {
        return Err(SybaseError::programming(
            "positional sequence parameters cannot be bound to named placeholders",
        ));
    }

    if let Ok(tuple) = params.cast_exact::<PyTuple>() {
        if tuple.len() != rewritten.param_count {
            return Err(SybaseError::programming(format!(
                "SQL statement expects {} parameter(s), got {}",
                rewritten.param_count,
                tuple.len()
            )));
        }
        let mut out = Vec::with_capacity(tuple.len());
        for item in tuple.iter() {
            out.push(py_any_to_sybase_param(&item)?);
        }
        return Ok(out);
    }

    if let Ok(list) = params.cast_exact::<PyList>() {
        if list.len() != rewritten.param_count {
            return Err(SybaseError::programming(format!(
                "SQL statement expects {} parameter(s), got {}",
                rewritten.param_count,
                list.len()
            )));
        }
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(py_any_to_sybase_param(&item)?);
        }
        return Ok(out);
    }

    if let Ok(seq) = params.cast::<PySequence>() {
        let len = seq
            .len()
            .map_err(|e| SybaseError::programming(e.to_string()))?;
        if len != rewritten.param_count {
            return Err(SybaseError::programming(format!(
                "SQL statement expects {} parameter(s), got {len}",
                rewritten.param_count
            )));
        }
        let mut out = Vec::with_capacity(len);
        for idx in 0..len {
            let item = seq
                .get_item(idx)
                .map_err(|e| SybaseError::programming(e.to_string()))?;
            out.push(py_any_to_sybase_param(&item)?);
        }
        return Ok(out);
    }

    Err(SybaseError::programming(
        "Sybase query parameters must be a sequence (list/tuple) or mapping (dict)",
    ))
}

/// Rewrite SQL placeholders and convert a Python parameter container into ordered [`SybaseParam`]s.
pub fn prepare_sql_and_params(
    sql: &str,
    params: &Bound<'_, PyAny>,
) -> Result<(String, Vec<SybaseParam>), SybaseError> {
    let rewritten = rewrite_sybase_sql(sql);
    ensure_single_style(&rewritten)?;
    let bound = bind_params_for_rewritten(&rewritten, params)?;
    Ok((rewritten.sql, bound))
}

/// Rewrite SQL once and convert every parameter set in `seq_of_params` for `executemany`.
pub fn prepare_many_sql_and_params(
    sql: &str,
    seq_of_params: &Bound<'_, PyAny>,
) -> Result<(String, Vec<Vec<SybaseParam>>), SybaseError> {
    if seq_of_params.cast::<PyString>().is_ok()
        || seq_of_params.cast::<PyBytes>().is_ok()
        || seq_of_params.cast::<PyByteArray>().is_ok()
    {
        return Err(SybaseError::programming(
            "executemany parameters must be a sequence of parameter sets, not str/bytes",
        ));
    }

    let rewritten = rewrite_sybase_sql(sql);
    ensure_single_style(&rewritten)?;

    let mut sets = Vec::new();
    let iter = seq_of_params.try_iter().map_err(|_| {
        SybaseError::programming("executemany parameters must be an iterable of parameter sets")
    })?;
    for item in iter {
        let param_row = item.map_err(|e| SybaseError::programming(e.to_string()))?;
        sets.push(bind_params_for_rewritten(&rewritten, &param_row)?);
    }

    Ok((rewritten.sql, sets))
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use super::*;
    use crate::errors::SybaseErrorKind;

    #[test]
    fn missing_named_key_returns_programming_error() {
        Python::initialize();
        Python::attach(|py| {
            let empty = PyDict::new(py);
            let err = prepare_sql_and_params("SELECT :id", empty.as_any()).unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Programming);
        });
    }

    #[test]
    fn str_and_bytes_containers_are_rejected() {
        Python::initialize();
        Python::attach(|py| {
            let s = PyString::new(py, "abc");
            let err = prepare_sql_and_params("SELECT ?, ?, ?", s.as_any()).unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Programming);

            let b = PyBytes::new(py, b"abc");
            let err2 = prepare_sql_and_params("SELECT ?, ?, ?", b.as_any()).unwrap_err();
            assert_eq!(err2.kind, SybaseErrorKind::Programming);
        });
    }

    #[test]
    fn positional_length_mismatch_returns_programming_error() {
        Python::initialize();
        Python::attach(|py| {
            let tup = PyTuple::new(py, [1_i64]).unwrap();
            let err = prepare_sql_and_params("SELECT ?, ?", tup.as_any()).unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Programming);
        });
    }

    #[test]
    fn nan_and_infinity_floats_return_data_error() {
        Python::initialize();
        Python::attach(|py| {
            for expr in ["float('nan')", "float('inf')", "float('-inf')"] {
                let obj = py.eval(&CString::new(expr).unwrap(), None, None).unwrap();
                let err = py_any_to_sybase_param(&obj).unwrap_err();
                assert_eq!(err.kind, SybaseErrorKind::Data);
            }
        });
    }

    #[test]
    fn bool_checked_before_int_and_bytearray_copied() {
        Python::initialize();
        Python::attach(|py| {
            let py_true = PyBool::new(py, true);
            assert_eq!(
                py_any_to_sybase_param(py_true.as_any()).unwrap(),
                SybaseParam::Bool(true)
            );

            let ba = PyByteArray::new(py, b"ab");
            assert_eq!(
                py_any_to_sybase_param(ba.as_any()).unwrap(),
                SybaseParam::Bytes(vec![0x61, 0x62])
            );

            let mv = py
                .eval(&CString::new("memoryview(b'cd')").unwrap(), None, None)
                .unwrap();
            assert_eq!(
                py_any_to_sybase_param(&mv).unwrap(),
                SybaseParam::Bytes(vec![0x63, 0x64])
            );
        });
    }

    #[test]
    fn decimal_temporal_and_executemany_conversion() {
        Python::initialize();
        Python::attach(|py| {
            let dec = py
                .eval(
                    &CString::new("__import__('decimal').Decimal('-12.34')").unwrap(),
                    None,
                    None,
                )
                .unwrap();
            assert_eq!(
                py_any_to_sybase_param(&dec).unwrap(),
                SybaseParam::Decimal(SybaseDecimal::new(-1234, 4, 2).unwrap())
            );

            let dec_nan = py
                .eval(
                    &CString::new("__import__('decimal').Decimal('NaN')").unwrap(),
                    None,
                    None,
                )
                .unwrap();
            assert_eq!(
                py_any_to_sybase_param(&dec_nan).unwrap_err().kind,
                SybaseErrorKind::Data
            );

            let batch = py
                .eval(
                    &CString::new("[{'id': 1, 'name': 'a'}, {'id': 2, 'name': 'b'}]").unwrap(),
                    None,
                    None,
                )
                .unwrap();
            let (sql, rows) =
                prepare_many_sql_and_params("INSERT INTO t VALUES (:id, @name)", &batch).unwrap();
            assert_eq!(sql, "INSERT INTO t VALUES (?, ?)");
            assert_eq!(rows.len(), 2);
            assert_eq!(
                rows[0],
                vec![SybaseParam::Int64(1), SybaseParam::String("a".to_string())]
            );
        });
    }
}
