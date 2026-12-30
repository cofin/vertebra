use std::cell::RefCell;
use std::collections::HashMap;

use arrow_schema::DataType;
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DuckValue};
use pyo3::exceptions::PyOverflowError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMapping, PyString, PyTuple};
use vertebra_db::arrow_ffi::try_extract_arrow_ffi;
use vertebra_db::py_async::construct_py_arrow_cursor;
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::py_cursor::encode_json_param;

use crate::errors::DuckDBClientError;
use crate::inner::{ArrowResultPayload, BoundParams, BulkLoadSource, ColumnHint, ShmArrowPayload};

fn py_to_duck_value(obj: &Bound<'_, PyAny>) -> Result<DuckValue, DuckDBClientError> {
    if obj.is_none() {
        return Ok(DuckValue::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        let b: bool = obj
            .extract::<bool>()
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        return Ok(DuckValue::Boolean(b));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(v) = obj.extract::<i64>() {
            return Ok(DuckValue::BigInt(v));
        }
        if let Ok(v) = obj.extract::<i128>() {
            return Ok(DuckValue::HugeInt(v));
        }
        if let Ok(v) = obj.extract::<u64>() {
            return Ok(DuckValue::UBigInt(v));
        }
    }
    if obj.is_instance_of::<PyFloat>() {
        let v: f64 = obj
            .extract::<f64>()
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        return Ok(DuckValue::Double(v));
    }
    if let Some(bytes) = copy_bytes_like(obj) {
        return Ok(DuckValue::Blob(bytes));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s
            .to_str()
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        if text.contains('\0') {
            return Err(DuckDBClientError::InvalidInput(
                "String parameter must not contain NUL bytes".to_string(),
            ));
        }
        return Ok(DuckValue::Text(text.to_string()));
    }
    if obj.is_instance_of::<PyDict>()
        || obj.is_instance_of::<PyList>()
        || obj.is_instance_of::<PyTuple>()
    {
        let serialized =
            encode_json_param(obj).map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        return Ok(DuckValue::Text(serialized));
    }
    if obj
        .get_type()
        .name()
        .is_ok_and(|name| name == "TypedParameter")
        && let Ok(inner) = obj.getattr("value")
    {
        return py_to_duck_value(&inner);
    }
    if obj.hasattr("isoformat").unwrap_or(false) {
        let iso: String = obj
            .call_method0("isoformat")
            .and_then(|v| v.extract::<String>())
            .map_err(|e: PyErr| DuckDBClientError::Data(e.to_string()))?;
        return Ok(DuckValue::Text(iso));
    }
    let text: String = obj
        .str()
        .and_then(|s| s.extract::<String>())
        .map_err(|e: PyErr| DuckDBClientError::Data(e.to_string()))?;
    Ok(DuckValue::Text(text))
}

pub(crate) fn extract_bound_params(
    parameters: Option<&Bound<'_, PyAny>>,
) -> Result<BoundParams, DuckDBClientError> {
    let Some(obj) = parameters else {
        return Ok(BoundParams::Empty);
    };
    if obj.is_none() {
        return Ok(BoundParams::Empty);
    }
    if let Ok(tup) = obj.cast_exact::<PyTuple>() {
        if tup.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let mut vals = Vec::with_capacity(tup.len());
        for item in tup.iter() {
            vals.push(py_to_duck_value(&item)?);
        }
        return Ok(BoundParams::Positional(vals));
    }
    if let Ok(list) = obj.cast_exact::<PyList>() {
        if list.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let mut vals = Vec::with_capacity(list.len());
        for item in list.iter() {
            vals.push(py_to_duck_value(&item)?);
        }
        return Ok(BoundParams::Positional(vals));
    }
    if let Ok(dict) = obj.cast_exact::<PyDict>() {
        if dict.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let map = RefCell::new(HashMap::with_capacity(dict.len()));
        let first_err = RefCell::new(None);
        if let Err(py_err) = dict.locked_for_each(|k, v| {
            let key: String = match k.extract::<String>() {
                Ok(key) => key,
                Err(e) => {
                    *first_err.borrow_mut() = Some(DuckDBClientError::InvalidInput(e.to_string()));
                    return Err(e);
                }
            };
            match py_to_duck_value(&v) {
                Ok(val) => {
                    map.borrow_mut().insert(key, val);
                    Ok(())
                }
                Err(e) => {
                    let msg = e.to_string();
                    *first_err.borrow_mut() = Some(e);
                    Err(pyo3::exceptions::PyValueError::new_err(msg))
                }
            }
        }) {
            return Err(first_err
                .into_inner()
                .unwrap_or_else(|| DuckDBClientError::InvalidInput(py_err.to_string())));
        }
        return Ok(BoundParams::Named(map.into_inner()));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        if dict.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let mut map = HashMap::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key: String = k
                .extract::<String>()
                .map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
            map.insert(key, py_to_duck_value(&v)?);
        }
        return Ok(BoundParams::Named(map));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        if list.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let mut vals = Vec::with_capacity(list.len());
        for item in list.iter() {
            vals.push(py_to_duck_value(&item)?);
        }
        return Ok(BoundParams::Positional(vals));
    }
    if let Ok(tup) = obj.cast::<PyTuple>() {
        if tup.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let mut vals = Vec::with_capacity(tup.len());
        for item in tup.iter() {
            vals.push(py_to_duck_value(&item)?);
        }
        return Ok(BoundParams::Positional(vals));
    }
    if let Ok(mapping) = obj.cast::<PyMapping>() {
        let keys = mapping
            .keys()
            .map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
        if keys.is_empty() {
            return Ok(BoundParams::Empty);
        }
        let mut map = HashMap::with_capacity(keys.len());
        for k in keys.iter() {
            let key: String = k
                .extract::<String>()
                .map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
            let val = mapping
                .get_item(&k)
                .map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
            map.insert(key, py_to_duck_value(&val)?);
        }
        return Ok(BoundParams::Named(map));
    }
    let iter = obj.try_iter().map_err(|_| {
        DuckDBClientError::InvalidInput(
            "SQL parameters must be a sequence (list/tuple) or mapping (dict)".to_string(),
        )
    })?;
    let mut vals = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
        vals.push(py_to_duck_value(&item)?);
    }
    Ok(BoundParams::Positional(vals))
}

pub(crate) fn extract_parameter_sets(
    parameter_sets: &Bound<'_, PyAny>,
) -> Result<Vec<BoundParams>, DuckDBClientError> {
    let iter = parameter_sets.try_iter().map_err(|_| {
        DuckDBClientError::InvalidInput(
            "execute_many parameter_sets must be an iterable of parameter sets".to_string(),
        )
    })?;
    let mut sets = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
        sets.push(extract_bound_params(Some(&item))?);
    }
    Ok(sets)
}

pub(crate) fn extract_bulk_load_source(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    columns: Option<&[String]>,
) -> Result<BulkLoadSource, DuckDBClientError> {
    if let Some(ffi_input) =
        try_extract_arrow_ffi(py, source).map_err(|e| DuckDBClientError::Data(e.to_string()))?
    {
        return Ok(BulkLoadSource::ArrowStream(ffi_input));
    }
    if let Some(bytes) = copy_bytes_like(source) {
        return Ok(BulkLoadSource::ArrowIpc(bytes));
    }
    if source.hasattr("read_bytes").unwrap_or(false) {
        let raw: Vec<u8> = source
            .call_method0("read_bytes")
            .and_then(|b| b.extract::<Vec<u8>>())
            .map_err(|e: PyErr| DuckDBClientError::Data(e.to_string()))?;
        return Ok(BulkLoadSource::ArrowIpc(raw));
    }
    if let Some(bytes) =
        copy_contiguous_buffer(source).map_err(|e| DuckDBClientError::Data(e.to_string()))?
    {
        return Ok(BulkLoadSource::ArrowIpc(bytes));
    }
    if source.hasattr("schema").unwrap_or(false)
        && let Ok(pa_ipc) = py.import("pyarrow.ipc")
        && let Ok(pa) = py.import("pyarrow")
    {
        let sink = pa
            .call_method0("BufferOutputStream")
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        let schema = source
            .getattr("schema")
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        let writer = pa_ipc
            .call_method1("new_stream", (&sink, &schema))
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        if source.hasattr("to_batches").unwrap_or(false) {
            writer
                .call_method1("write_table", (source,))
                .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        } else if source.hasattr("read_next_batch").unwrap_or(false) {
            let tbl = source
                .call_method0("read_all")
                .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
            writer
                .call_method1("write_table", (tbl,))
                .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        } else {
            writer
                .call_method1("write_batch", (source,))
                .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        }
        writer
            .call_method0("close")
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        let py_buf = sink
            .call_method0("getvalue")
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?;
        let raw_bytes: Vec<u8> = py_buf
            .call_method0("to_pybytes")
            .and_then(|b| b.extract::<Vec<u8>>())
            .map_err(|e: PyErr| DuckDBClientError::Data(e.to_string()))?;
        return Ok(BulkLoadSource::ArrowIpc(raw_bytes));
    }

    let row_list_obj = if source.hasattr("to_pylist").unwrap_or(false) {
        source
            .call_method0("to_pylist")
            .map_err(|e| DuckDBClientError::Data(e.to_string()))?
    } else {
        source.clone()
    };

    let iter = row_list_obj.try_iter().map_err(|_| {
        DuckDBClientError::InvalidInput(
            "load_from_arrow source must be an ArrowCursor, Arrow IPC bytes, PyArrow object, or sequence of dicts"
                .to_string(),
        )
    })?;
    let mut inferred_cols: Vec<String> = columns.map_or_else(Vec::new, <[String]>::to_vec);
    let mut rows_out: Vec<Vec<DuckValue>> = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
        if let Ok(dict) = item.cast::<PyDict>() {
            if inferred_cols.is_empty() {
                for k in dict.keys() {
                    let col_name: String = k
                        .extract::<String>()
                        .map_err(|e| DuckDBClientError::InvalidInput(e.to_string()))?;
                    inferred_cols.push(col_name);
                }
            }
            let mut row_vals = Vec::with_capacity(inferred_cols.len());
            for col in &inferred_cols {
                match dict.get_item(col) {
                    Ok(Some(v)) => row_vals.push(py_to_duck_value(&v)?),
                    Ok(None) => row_vals.push(DuckValue::Null),
                    Err(e) => return Err(DuckDBClientError::InvalidInput(e.to_string())),
                }
            }
            rows_out.push(row_vals);
        } else {
            return Err(DuckDBClientError::InvalidInput(
                "Row items in load_from_arrow must be dictionaries".to_string(),
            ));
        }
    }
    Ok(BulkLoadSource::Rows {
        columns: inferred_cols,
        rows: rows_out,
    })
}

#[cfg(test)]
pub(crate) fn duck_value_to_py_with_hint(
    py: Python<'_>,
    val: &DuckValue,
    hint: &ColumnHint,
) -> PyResult<Py<PyAny>> {
    let types = duck_py_types(py)?;
    duck_value_to_py_with_hint_and_types(py, val, hint, types)
}

pub(crate) fn duck_value_to_py_with_hint_and_types(
    py: Python<'_>,
    val: &DuckValue,
    hint: &ColumnHint,
    types: &DuckPyTypes,
) -> PyResult<Py<PyAny>> {
    match hint {
        ColumnHint::TimestampTz => duck_value_to_py_with_types(py, val, true, types),
        ColumnHint::Nested(data_type) => {
            duck_value_to_py_with_type_and_types(py, val, Some(data_type.as_ref()), types)
        }
        ColumnHint::Plain | ColumnHint::Json | ColumnHint::Uuid => {
            duck_value_to_py_with_types(py, val, false, types)
        }
    }
}

fn duck_value_to_py_with_type_and_types(
    py: Python<'_>,
    val: &DuckValue,
    data_type: Option<&DataType>,
    types: &DuckPyTypes,
) -> PyResult<Py<PyAny>> {
    match val {
        DuckValue::Timestamp(_, _) => {
            let tz_aware = matches!(
                data_type,
                Some(DataType::Timestamp(_, Some(tz))) if !tz.is_empty()
            );
            duck_value_to_py_with_types(py, val, tz_aware, types)
        }
        DuckValue::List(items) | DuckValue::Array(items) => {
            let item_type = match data_type {
                Some(
                    DataType::List(field)
                    | DataType::LargeList(field)
                    | DataType::FixedSizeList(field, _)
                    | DataType::ListView(field)
                    | DataType::LargeListView(field),
                ) => Some(field.data_type()),
                _ => None,
            };
            let py_list = PyList::empty(py);
            for item in items {
                py_list.append(duck_value_to_py_with_type_and_types(
                    py, item, item_type, types,
                )?)?;
            }
            Ok(py_list.into_any().unbind())
        }
        DuckValue::Struct(fields) => {
            let struct_fields = match data_type {
                Some(DataType::Struct(arrow_fields)) => Some(arrow_fields),
                _ => None,
            };
            let py_dict = PyDict::new(py);
            for (k, v) in fields.iter() {
                let child_type = struct_fields.and_then(|sf| {
                    sf.iter()
                        .find(|field| field.name() == k)
                        .map(|field| field.data_type())
                });
                py_dict.set_item(
                    k,
                    duck_value_to_py_with_type_and_types(py, v, child_type, types)?,
                )?;
            }
            Ok(py_dict.into_any().unbind())
        }
        DuckValue::Map(entries) => {
            let (key_type, val_type) = match data_type {
                Some(DataType::Map(entry_field, _)) => match entry_field.data_type() {
                    DataType::Struct(kv_fields) => (
                        kv_fields.first().map(|field| field.data_type()),
                        kv_fields.get(1).map(|field| field.data_type()),
                    ),
                    _ => (None, None),
                },
                _ => (None, None),
            };
            let py_dict = PyDict::new(py);
            for (k, v) in entries.iter() {
                let py_k = duck_value_to_py_with_type_and_types(py, k, key_type, types)?;
                let py_v = duck_value_to_py_with_type_and_types(py, v, val_type, types)?;
                py_dict.set_item(py_k, py_v)?;
            }
            Ok(py_dict.into_any().unbind())
        }
        DuckValue::Union(inner) => duck_value_to_py_with_type_and_types(py, inner, None, types),
        _ => duck_value_to_py_with_types(py, val, false, types),
    }
}

pub(crate) struct DuckPyTypes {
    decimal: Py<PyAny>,
    date_fromordinal: Py<PyAny>,
    time: Py<PyAny>,
    timedelta: Py<PyAny>,
    datetime: Py<PyAny>,
    timezone_utc: Py<PyAny>,
}

static DUCK_PY_TYPES: PyOnceLock<DuckPyTypes> = PyOnceLock::new();

pub(crate) fn duck_py_types(py: Python<'_>) -> PyResult<&'static DuckPyTypes> {
    DUCK_PY_TYPES.get_or_try_init(py, || {
        let decimal = py.import("decimal")?.getattr("Decimal")?.unbind();
        let dt_mod = py.import("datetime")?;
        let date_fromordinal = dt_mod.getattr("date")?.getattr("fromordinal")?.unbind();
        let time = dt_mod.getattr("time")?.unbind();
        let timedelta = dt_mod.getattr("timedelta")?.unbind();
        let datetime = dt_mod.getattr("datetime")?.unbind();
        let timezone_utc = dt_mod.getattr("timezone")?.getattr("utc")?.unbind();
        Ok(DuckPyTypes {
            decimal,
            date_fromordinal,
            time,
            timedelta,
            datetime,
            timezone_utc,
        })
    })
}

pub(crate) fn duck_value_to_py_with_types(
    py: Python<'_>,
    val: &DuckValue,
    tz_aware: bool,
    types: &DuckPyTypes,
) -> PyResult<Py<PyAny>> {
    match val {
        DuckValue::Null => Ok(py.None()),
        DuckValue::Boolean(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        DuckValue::TinyInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::SmallInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::Int(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::BigInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::HugeInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::UTinyInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::USmallInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::UInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::UBigInt(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::Float(v) => Ok(f64::from(*v).into_pyobject(py)?.into_any().unbind()),
        DuckValue::Double(v) => Ok(v.into_pyobject(py)?.into_any().unbind()),
        DuckValue::Decimal(d) => Ok(types.decimal.bind(py).call1((d.to_string(),))?.unbind()),
        DuckValue::Text(s) | DuckValue::Enum(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        DuckValue::Blob(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
        DuckValue::Date32(days) => {
            let ordinal = 719_163_i64 + i64::from(*days);
            Ok(types.date_fromordinal.bind(py).call1((ordinal,))?.unbind())
        }
        DuckValue::Time64(unit, raw) => {
            let micros = match unit {
                DuckTimeUnit::Second => raw.saturating_mul(1_000_000),
                DuckTimeUnit::Millisecond => raw.saturating_mul(1_000),
                DuckTimeUnit::Microsecond => *raw,
                DuckTimeUnit::Nanosecond => raw / 1_000,
            };
            let rem_day = micros.rem_euclid(86_400_000_000);
            let hours = rem_day / 3_600_000_000;
            let mins = (rem_day % 3_600_000_000) / 60_000_000;
            let secs = (rem_day % 60_000_000) / 1_000_000;
            let us = rem_day % 1_000_000;
            Ok(types.time.bind(py).call1((hours, mins, secs, us))?.unbind())
        }
        DuckValue::Timestamp(unit, raw) => {
            let micros = match unit {
                DuckTimeUnit::Second => i128::from(*raw) * 1_000_000,
                DuckTimeUnit::Millisecond => i128::from(*raw) * 1_000,
                DuckTimeUnit::Microsecond => i128::from(*raw),
                DuckTimeUnit::Nanosecond => i128::from(*raw).div_euclid(1_000),
            };
            let total_secs = micros.div_euclid(1_000_000);
            let rem_micros = micros.rem_euclid(1_000_000) as u32;
            let days = i64::try_from(total_secs.div_euclid(86_400))
                .map_err(|_| PyOverflowError::new_err("DuckDB timestamp out of range"))?;
            let rem_secs = total_secs.rem_euclid(86_400) as u32;
            let (year, month, day) = vertebra_db::civil::civil_from_days(days);
            let hour = rem_secs / 3_600;
            let minute = (rem_secs % 3_600) / 60;
            let second = rem_secs % 60;
            if tz_aware {
                Ok(types
                    .datetime
                    .bind(py)
                    .call1((
                        year,
                        month,
                        day,
                        hour,
                        minute,
                        second,
                        rem_micros,
                        types.timezone_utc.bind(py),
                    ))?
                    .unbind())
            } else {
                Ok(types
                    .datetime
                    .bind(py)
                    .call1((year, month, day, hour, minute, second, rem_micros))?
                    .unbind())
            }
        }
        DuckValue::Interval {
            months,
            days,
            nanos,
        } => {
            let total_days = i64::from(*months) * 30 + i64::from(*days);
            let micros = nanos / 1_000;
            let delta = types.timedelta.bind(py).call1((total_days, 0, micros))?;
            Ok(delta.unbind())
        }
        DuckValue::List(items) | DuckValue::Array(items) => {
            let py_list = PyList::empty(py);
            for item in items {
                py_list.append(duck_value_to_py_with_types(py, item, false, types)?)?;
            }
            Ok(py_list.into_any().unbind())
        }
        DuckValue::Struct(fields) => {
            let py_dict = PyDict::new(py);
            for (k, v) in fields.iter() {
                py_dict.set_item(k, duck_value_to_py_with_types(py, v, false, types)?)?;
            }
            Ok(py_dict.into_any().unbind())
        }
        DuckValue::Map(entries) => {
            let py_dict = PyDict::new(py);
            for (k, v) in entries.iter() {
                let py_k = duck_value_to_py_with_types(py, k, false, types)?;
                let py_v = duck_value_to_py_with_types(py, v, false, types)?;
                py_dict.set_item(py_k, py_v)?;
            }
            Ok(py_dict.into_any().unbind())
        }
        DuckValue::Union(inner) => duck_value_to_py_with_types(py, inner, tz_aware, types),
        _ => Ok(format!("{val:?}").into_pyobject(py)?.into_any().unbind()),
    }
}

pub(crate) fn arrow_result_payload_to_py_cursor(
    py: Python<'_>,
    payload: ArrowResultPayload,
) -> PyResult<Py<PyAny>> {
    static ARROW_CURSOR_CLS: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    match payload {
        ArrowResultPayload::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region),
        ArrowResultPayload::Inline {
            ipc_bytes,
            row_count: _,
            columns,
        } => {
            let py_bytes = PyBytes::new(py, &ipc_bytes);
            if let Ok(cursor_cls) = ARROW_CURSOR_CLS.import(py, "vertebra.db.arrow", "ArrowCursor")
            {
                let kwargs = PyDict::new(py);
                kwargs.set_item("columns", PyTuple::new(py, &columns)?)?;
                kwargs.set_item("used_shm", false)?;
                let cursor = cursor_cls.call((py_bytes,), Some(&kwargs))?;
                return Ok(cursor.unbind());
            }
            Ok(py_bytes.into_any().unbind())
        }
    }
}

pub(crate) fn shm_payloads_to_py_list(
    py: Python<'_>,
    payloads: Vec<ShmArrowPayload>,
) -> PyResult<Py<PyAny>> {
    let out = PyList::empty(py);
    for payload in payloads {
        out.append(construct_py_arrow_cursor(
            py,
            &payload.shm_name,
            payload.byte_len,
            payload.row_count,
            payload.region,
        )?)?;
    }
    Ok(out.into_any().unbind())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_bind_encoder_survives_invalid_input() {
        Python::attach(|py| {
            let bad = py.eval(c"[object()]", None, None).unwrap();
            let error = encode_json_param(&bad).unwrap_err();
            assert!(error.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
            let valid = py.eval(c"[123]", None, None).unwrap();
            assert_eq!(
                py_to_duck_value(&valid).unwrap(),
                DuckValue::Text("[123]".into())
            );
        });
    }

    #[test]
    fn test_extract_bound_params_exact_containers() {
        Python::attach(|py| {
            let expected_positional = vec![DuckValue::BigInt(1), DuckValue::Text("a".to_string())];
            for expr in [c"(1, 'a')", c"[1, 'a']"] {
                let obj = py.eval(expr, None, None).expect("eval should succeed");
                let bound = extract_bound_params(Some(&obj))
                    .expect("exact tuple/list extraction should succeed");
                match bound {
                    BoundParams::Positional(vals) => assert_eq!(vals, expected_positional),
                    other => panic!("expected Positional for {expr:?}, got {other:?}"),
                }
            }

            let dict_obj = py
                .eval(c"{'k': 1}", None, None)
                .expect("eval should succeed");
            let bound = extract_bound_params(Some(&dict_obj))
                .expect("exact dict extraction should succeed");
            match bound {
                BoundParams::Named(map) => {
                    assert_eq!(map.len(), 1);
                    assert_eq!(map.get("k"), Some(&DuckValue::BigInt(1)));
                }
                other => panic!("expected Named for exact dict, got {other:?}"),
            }
        });
    }

    #[test]
    fn test_extract_bound_params_empty_containers_are_empty() {
        Python::attach(|py| {
            let none_bound = extract_bound_params(None).expect("None option should succeed");
            assert!(
                matches!(none_bound, BoundParams::Empty),
                "expected Empty for None option, got {none_bound:?}"
            );

            for expr in [c"()", c"[]", c"{}", c"None"] {
                let obj = py.eval(expr, None, None).expect("eval should succeed");
                let bound = extract_bound_params(Some(&obj))
                    .expect("empty container extraction should succeed");
                assert!(
                    matches!(bound, BoundParams::Empty),
                    "expected Empty for {expr:?}, got {bound:?}"
                );
            }
        });
    }

    #[test]
    fn test_extract_bound_params_subclasses_and_mappings() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c"
import collections, types

Pair = collections.namedtuple('Pair', ['x', 'y'])
named_tup = Pair(1, 'a')
EmptyTup = collections.namedtuple('EmptyTup', [])
empty_named_tup = EmptyTup()

class MyList(list):
    pass

sub_list = MyList([1, 'a'])
empty_sub_list = MyList()

class MyDict(dict):
    pass

sub_dict = MyDict(k=1)
empty_sub_dict = MyDict()

proxy = types.MappingProxyType({'k': 1})
empty_proxy = types.MappingProxyType({})
",
                None,
                Some(&locals),
            )
            .expect("python setup should succeed");

            let expected_pos = vec![DuckValue::BigInt(1), DuckValue::Text("a".to_string())];
            for name in ["named_tup", "sub_list"] {
                let obj = locals
                    .get_item(name)
                    .expect("lookup should succeed")
                    .expect("key should exist");
                let bound = extract_bound_params(Some(&obj))
                    .unwrap_or_else(|err| panic!("{name} extraction should succeed: {err}"));
                match bound {
                    BoundParams::Positional(vals) => assert_eq!(vals, expected_pos, "{name}"),
                    other => panic!("expected Positional for {name}, got {other:?}"),
                }
            }

            for name in ["sub_dict", "proxy"] {
                let obj = locals
                    .get_item(name)
                    .expect("lookup should succeed")
                    .expect("key should exist");
                let bound = extract_bound_params(Some(&obj))
                    .unwrap_or_else(|err| panic!("{name} extraction should succeed: {err}"));
                match bound {
                    BoundParams::Named(map) => {
                        assert_eq!(map.len(), 1, "{name}");
                        assert_eq!(map.get("k"), Some(&DuckValue::BigInt(1)), "{name}");
                    }
                    other => panic!("expected Named for {name}, got {other:?}"),
                }
            }

            for name in [
                "empty_named_tup",
                "empty_sub_list",
                "empty_sub_dict",
                "empty_proxy",
            ] {
                let obj = locals
                    .get_item(name)
                    .expect("lookup should succeed")
                    .expect("key should exist");
                let bound = extract_bound_params(Some(&obj))
                    .unwrap_or_else(|err| panic!("{name} extraction should succeed: {err}"));
                assert!(
                    matches!(bound, BoundParams::Empty),
                    "expected Empty for {name}, got {bound:?}"
                );
            }
        });
    }

    #[test]
    fn test_extract_bound_params_generator_and_bad_key() {
        Python::attach(|py| {
            let generator = py
                .eval(c"(x for x in [1])", None, None)
                .expect("eval should succeed");
            let bound = extract_bound_params(Some(&generator)).expect("generator should succeed");
            match bound {
                BoundParams::Positional(vals) => assert_eq!(vals, vec![DuckValue::BigInt(1)]),
                other => panic!("expected Positional for generator, got {other:?}"),
            }

            let bad_dict = py
                .eval(c"{1: 'a'}", None, None)
                .expect("eval should succeed");
            let bad_dict_err = extract_bound_params(Some(&bad_dict)).unwrap_err();
            assert!(
                matches!(bad_dict_err, DuckDBClientError::InvalidInput(_)),
                "expected InvalidInput for non-str dict key, got {bad_dict_err:?}"
            );

            let bad_proxy = py
                .eval(
                    c"__import__('types').MappingProxyType({1: 'a'})",
                    None,
                    None,
                )
                .expect("eval should succeed");
            let bad_proxy_err = extract_bound_params(Some(&bad_proxy)).unwrap_err();
            assert!(
                matches!(bad_proxy_err, DuckDBClientError::InvalidInput(_)),
                "expected InvalidInput for non-str mapping key, got {bad_proxy_err:?}"
            );

            let bad_int = py.eval(c"5", None, None).expect("eval should succeed");
            let bad_int_err = extract_bound_params(Some(&bad_int)).unwrap_err();
            match bad_int_err {
                DuckDBClientError::InvalidInput(msg) => {
                    assert!(
                        msg.contains("sequence (list/tuple) or mapping (dict)"),
                        "unexpected message: {msg}"
                    );
                }
                other => panic!("expected InvalidInput for integer 5, got {other:?}"),
            }
        });
    }

    #[test]
    fn test_duck_value_to_py_with_hint_nested_timestamps() {
        use std::sync::Arc;

        use arrow_schema::{Field, Fields, TimeUnit as ArrowTimeUnit};
        use duckdb::types::OrderedMap;

        Python::attach(|py| {
            let utc_ts_field = Arc::new(Field::new(
                "item",
                DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into())),
                true,
            ));
            let naive_ts_field = Arc::new(Field::new(
                "item",
                DataType::Timestamp(ArrowTimeUnit::Microsecond, None),
                true,
            ));

            let pre_epoch = DuckValue::Timestamp(DuckTimeUnit::Microsecond, -1_500_000);
            let post_epoch = DuckValue::Timestamp(DuckTimeUnit::Microsecond, 1_000_000);

            for list_dt in [
                DataType::List(Arc::clone(&utc_ts_field)),
                DataType::LargeList(Arc::clone(&utc_ts_field)),
                DataType::FixedSizeList(Arc::clone(&utc_ts_field), 3),
                DataType::ListView(Arc::clone(&utc_ts_field)),
                DataType::LargeListView(Arc::clone(&utc_ts_field)),
            ] {
                let val =
                    DuckValue::List(vec![pre_epoch.clone(), DuckValue::Null, post_epoch.clone()]);
                let py_obj =
                    duck_value_to_py_with_hint(py, &val, &ColumnHint::Nested(Arc::new(list_dt)))
                        .expect("nested list decode");
                let py_list = py_obj.bind(py).cast::<PyList>().unwrap();
                assert_eq!(py_list.len(), 3);
                let first = py_list.get_item(0).unwrap();
                assert!(!first.getattr("tzinfo").unwrap().is_none());
                assert_eq!(
                    first.getattr("year").unwrap().extract::<i32>().unwrap(),
                    1969
                );
                assert_eq!(
                    first
                        .getattr("microsecond")
                        .unwrap()
                        .extract::<i32>()
                        .unwrap(),
                    500_000
                );
                assert!(py_list.get_item(1).unwrap().is_none());
                let third = py_list.get_item(2).unwrap();
                assert!(!third.getattr("tzinfo").unwrap().is_none());
            }

            let struct_dt = DataType::Struct(Fields::from(vec![
                Field::new(
                    "aware",
                    DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into())),
                    true,
                ),
                Field::new(
                    "naive",
                    DataType::Timestamp(ArrowTimeUnit::Microsecond, None),
                    true,
                ),
            ]));
            let struct_val = DuckValue::Struct(OrderedMap::from(vec![
                ("aware".to_string(), post_epoch.clone()),
                ("naive".to_string(), post_epoch.clone()),
            ]));
            let py_struct = duck_value_to_py_with_hint(
                py,
                &struct_val,
                &ColumnHint::Nested(Arc::new(struct_dt)),
            )
            .expect("nested struct decode");
            let py_dict = py_struct.bind(py).cast::<PyDict>().unwrap();
            let aware_dt = py_dict.get_item("aware").unwrap().unwrap();
            let naive_dt = py_dict.get_item("naive").unwrap().unwrap();
            assert!(!aware_dt.getattr("tzinfo").unwrap().is_none());
            assert!(naive_dt.getattr("tzinfo").unwrap().is_none());

            let map_entry = Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::List(Arc::clone(&naive_ts_field)), true),
                ])),
                false,
            ));
            let map_val = DuckValue::Map(OrderedMap::from(vec![(
                DuckValue::Text("k".to_string()),
                DuckValue::List(vec![post_epoch]),
            )]));
            let py_map = duck_value_to_py_with_hint(
                py,
                &map_val,
                &ColumnHint::Nested(Arc::new(DataType::Map(map_entry, false))),
            )
            .expect("nested map decode");
            let map_dict = py_map.bind(py).cast::<PyDict>().unwrap();
            let items = map_dict.get_item("k").unwrap().unwrap();
            let first_naive = items.cast::<PyList>().unwrap().get_item(0).unwrap();
            assert!(first_naive.getattr("tzinfo").unwrap().is_none());
        });
    }
}
