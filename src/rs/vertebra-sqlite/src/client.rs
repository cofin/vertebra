//! PyO3 client bindings for `SyncSQLiteClient` and `AsyncSQLiteClient`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow_schema::{DataType, TimeUnit};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PySequence, PyString, PyTuple};
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
use vertebra_db::arrow_shm::write_shm_arrow_region_unregistered;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_cursor, raw_status,
    spawn_blocking_completion_with_cancel,
};
use vertebra_db::py_broker::next_shm_name;
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::py_cursor::names_to_py_list;
use vertebra_db::wire_encode::{RowWireEncoder, WireOutputFormat, WireQuery, encode_rows};

use crate::arrow_bridge::{ArrowResultPayload, decode_arrow_ipc_or_vtbarrow};
use crate::config::{SqliteClientConfig, SqliteSynchronous};
use crate::cursor::{AsyncSQLiteCursor, SyncSQLiteCursor, rows_to_py_list};
use crate::errors::SqliteClientError;
use crate::value::{
    BoundParams, PipelineResultItem, SqliteRowsWireEncoder, SqliteValue, StatementOutcome,
};
use crate::worker::{OpCancel, SqlitePool};

pub(crate) const SQLITE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_sqlite_completion_drainer";

fn extract_sqlite_arrow_input(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> Result<ArrowFfiInput, SqliteClientError> {
    if let Some(ffi_input) =
        try_extract_arrow_ffi(py, source).map_err(|e| SqliteClientError::data(e.to_string()))?
    {
        return Ok(ffi_input);
    }
    if let Some(bytes) = copy_bytes_like(source) {
        return decode_arrow_ipc_or_vtbarrow(&bytes);
    }
    if source.hasattr("read_bytes").unwrap_or(false) {
        let raw: Vec<u8> = source
            .call_method0("read_bytes")
            .and_then(|b| b.extract::<Vec<u8>>())
            .map_err(|e: PyErr| SqliteClientError::data(e.to_string()))?;
        return decode_arrow_ipc_or_vtbarrow(&raw);
    }
    if let Some(bytes) =
        copy_contiguous_buffer(source).map_err(|e| SqliteClientError::data(e.to_string()))?
    {
        return decode_arrow_ipc_or_vtbarrow(&bytes);
    }
    Err(SqliteClientError::programming(
        "SQLite load_from_arrow source must implement __arrow_c_stream__ / __arrow_c_array__, be a PyCapsule, or provide Arrow IPC / VTBARROW bytes",
    ))
}

fn parse_config(
    path: &str,
    wal_mode: bool,
    synchronous: &str,
    mmap_size: u64,
    busy_timeout_ms: u32,
    max_readers: usize,
    foreign_keys: bool,
    enable_jsonb: bool,
) -> Result<SqliteClientConfig, SqliteClientError> {
    let sync_parsed: SqliteSynchronous = synchronous.parse()?;
    Ok(SqliteClientConfig {
        path: path.to_string(),
        wal_mode,
        synchronous: sync_parsed,
        mmap_size,
        busy_timeout_ms,
        max_readers,
        foreign_keys,
        enable_jsonb,
    })
}

fn extract_operations(
    operations: &Bound<'_, PyAny>,
) -> Result<Vec<(bool, String, BoundParams)>, SqliteClientError> {
    let seq = operations.clone().cast_into::<PySequence>().map_err(|_| {
        SqliteClientError::InvalidInput("operations must be a sequence of tuples".to_string())
    })?;
    let len = seq.len().map_err(|e| {
        SqliteClientError::InvalidInput(format!("failed to get operations len: {e}"))
    })?;
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let item = seq.get_item(i).map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to get operation {i}: {e}"))
        })?;
        let tuple = item.cast_into::<PyTuple>().map_err(|_| {
            SqliteClientError::InvalidInput(format!("operation {i} must be a tuple"))
        })?;
        if tuple.len() != 3 {
            return Err(SqliteClientError::InvalidInput(format!(
                "operation {i} must be a 3-tuple (is_query, sql, params)"
            )));
        }
        let is_query: bool = tuple
            .get_item(0)
            .and_then(|v| v.extract())
            .map_err(|e| SqliteClientError::InvalidInput(format!("operation {i} is_query: {e}")))?;
        let sql: String = tuple
            .get_item(1)
            .and_then(|v| v.extract())
            .map_err(|e| SqliteClientError::InvalidInput(format!("operation {i} sql: {e}")))?;
        let params_obj = tuple.get_item(2).ok();
        let params = BoundParams::from_py(params_obj.as_ref())?;
        out.push((is_query, sql, params));
    }
    Ok(out)
}

pub(crate) fn extract_params_sequence(
    params_seq: &Bound<'_, PyAny>,
) -> Result<Vec<BoundParams>, SqliteClientError> {
    let seq = params_seq.clone().cast_into::<PySequence>().map_err(|_| {
        SqliteClientError::InvalidInput("params_seq must be a sequence".to_string())
    })?;
    let len = seq.len().map_err(|e| {
        SqliteClientError::InvalidInput(format!("failed to get params_seq len: {e}"))
    })?;
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let item = seq.get_item(i).map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to get param item {i}: {e}"))
        })?;
        out.push(BoundParams::from_py(Some(&item))?);
    }
    Ok(out)
}

fn parse_timestamp_hint(inner: &str) -> Result<DataType, SqliteClientError> {
    let mut parts = inner.split(',').map(str::trim);
    let unit_part = parts.next().unwrap_or("");
    let unit = match unit_part.to_ascii_lowercase().as_str() {
        "s" | "sec" | "second" | "seconds" => TimeUnit::Second,
        "ms" | "milli" | "millisecond" | "milliseconds" => TimeUnit::Millisecond,
        "us" | "micro" | "microsecond" | "microseconds" => TimeUnit::Microsecond,
        "ns" | "nano" | "nanosecond" | "nanoseconds" => TimeUnit::Nanosecond,
        _ => {
            return Err(SqliteClientError::InvalidInput(format!(
                "unsupported Arrow timestamp unit in schema hint: timestamp[{inner}]"
            )));
        }
    };
    let mut tz: Option<Arc<str>> = None;
    if let Some(tz_part) = parts.next() {
        if parts.next().is_some() {
            return Err(SqliteClientError::InvalidInput(format!(
                "unsupported Arrow timestamp options in schema hint: timestamp[{inner}]"
            )));
        }
        let tz_val = tz_part
            .strip_prefix("tz=")
            .or_else(|| tz_part.strip_prefix("TZ="))
            .unwrap_or(tz_part)
            .trim()
            .trim_matches(|c| c == '\'' || c == '"');
        if !tz_val.is_empty() && !tz_val.eq_ignore_ascii_case("none") {
            tz = Some(Arc::from(tz_val));
        }
    }
    Ok(DataType::Timestamp(unit, tz))
}

fn parse_arrow_type_hint(
    raw: &str,
    is_arrow_type_obj: bool,
) -> Result<DataType, SqliteClientError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SqliteClientError::InvalidInput(
            "Arrow schema hint type must not be empty".to_string(),
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "int8" | "i8" | "tinyint" => Ok(DataType::Int8),
        "int16" | "i16" | "smallint" => Ok(DataType::Int16),
        "int32" | "i32" => Ok(DataType::Int32),
        "int64" | "i64" | "int" | "integer" | "bigint" | "signed" => Ok(DataType::Int64),
        "uint8" | "u8" => Ok(DataType::UInt8),
        "uint16" | "u16" => Ok(DataType::UInt16),
        "uint32" | "u32" => Ok(DataType::UInt32),
        "uint64" | "u64" => Ok(DataType::UInt64),
        "float32" | "f32" => Ok(DataType::Float32),
        "float" => Ok(if is_arrow_type_obj {
            DataType::Float32
        } else {
            DataType::Float64
        }),
        "float64" | "f64" | "double" | "double precision" | "real" => Ok(DataType::Float64),
        "bool" | "boolean" => Ok(DataType::Boolean),
        "utf8" | "string" | "str" | "text" | "varchar" | "char" | "clob" | "large_utf8"
        | "large_string" | "utf8_view" | "string_view" => Ok(DataType::Utf8),
        "binary" | "bytes" | "blob" | "bytea" | "varbinary" | "large_binary" | "binary_view" => {
            Ok(DataType::Binary)
        }
        "date32" | "date32[day]" | "date" => Ok(DataType::Date32),
        "timestamp" | "datetime" | "timestamp_us" => {
            Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
        }
        "timestamptz" | "timestamp with time zone" => Ok(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("UTC")),
        )),
        "timestamp_s" => Ok(DataType::Timestamp(TimeUnit::Second, None)),
        "timestamp_ms" => Ok(DataType::Timestamp(TimeUnit::Millisecond, None)),
        "timestamp_ns" => Ok(DataType::Timestamp(TimeUnit::Nanosecond, None)),
        _ => {
            if (lower.starts_with("timestamp[") && trimmed.ends_with(']'))
                || (lower.starts_with("timestamp(") && trimmed.ends_with(')'))
            {
                let inner = &trimmed[10..trimmed.len() - 1];
                return parse_timestamp_hint(inner);
            }
            if (lower.starts_with("varchar(")
                || lower.starts_with("char(")
                || lower.starts_with("nvarchar("))
                && trimmed.ends_with(')')
            {
                return Ok(DataType::Utf8);
            }
            Err(SqliteClientError::InvalidInput(format!(
                "unsupported Arrow schema hint type `{trimmed}`"
            )))
        }
    }
}

fn parse_py_arrow_type(val: &Bound<'_, PyAny>) -> Result<DataType, SqliteClientError> {
    if let Ok(s) = val.extract::<String>() {
        return parse_arrow_type_hint(&s, false);
    }
    let is_arrow_type_obj = val.hasattr("__arrow_c_schema__").unwrap_or(false)
        || (val.hasattr("id").unwrap_or(false) && val.hasattr("bit_width").unwrap_or(false));
    let py_str = val.str().map_err(|e| {
        SqliteClientError::InvalidInput(format!("invalid Arrow schema hint type: {e}"))
    })?;
    let text = py_str.to_str().map_err(|e| {
        SqliteClientError::InvalidInput(format!("invalid Arrow schema hint type: {e}"))
    })?;
    parse_arrow_type_hint(text, is_arrow_type_obj)
}

fn extract_field_or_pair(item: &Bound<'_, PyAny>) -> Result<(String, DataType), SqliteClientError> {
    if item.hasattr("name").unwrap_or(false) && item.hasattr("type").unwrap_or(false) {
        let name: String = item
            .getattr("name")
            .and_then(|n| n.extract())
            .map_err(|e| {
                SqliteClientError::InvalidInput(format!("schema field missing string name: {e}"))
            })?;
        let dtype = item.getattr("type").map_err(|e| {
            SqliteClientError::InvalidInput(format!("schema field `{name}` missing type: {e}"))
        })?;
        return Ok((name, parse_py_arrow_type(&dtype)?));
    }
    if item.is_instance_of::<PyString>() || item.is_instance_of::<PyBytes>() {
        return Err(SqliteClientError::InvalidInput(
            "schema entries must be (name, type) pairs".to_string(),
        ));
    }
    let pair = item.cast::<PySequence>().map_err(|_| {
        SqliteClientError::InvalidInput(
            "schema entries must be (name, type) pairs or Arrow fields".to_string(),
        )
    })?;
    if pair.len().unwrap_or(0) != 2 {
        return Err(SqliteClientError::InvalidInput(
            "schema entries must be (name, type) pairs".to_string(),
        ));
    }
    let name: String = pair.get_item(0).and_then(|k| k.extract()).map_err(|e| {
        SqliteClientError::InvalidInput(format!("schema column name must be str: {e}"))
    })?;
    let val = pair
        .get_item(1)
        .map_err(|e| SqliteClientError::InvalidInput(format!("failed to read schema type: {e}")))?;
    Ok((name, parse_py_arrow_type(&val)?))
}

fn parse_schema_hints(
    schema: Option<&Bound<'_, PyAny>>,
) -> Result<Option<Vec<(String, DataType)>>, SqliteClientError> {
    let Some(obj) = schema else {
        return Ok(None);
    };
    if obj.is_none() {
        return Ok(None);
    }
    if obj.is_instance_of::<PyString>() || obj.is_instance_of::<PyBytes>() {
        return Err(SqliteClientError::InvalidInput(
            "schema must be a mapping, pyarrow.Schema, or sequence of (name, type) pairs"
                .to_string(),
        ));
    }

    let mut hints = Vec::new();
    if let Ok(dict) = obj.cast::<PyDict>() {
        hints.reserve(dict.len());
        for (k, v) in dict.iter() {
            let name: String = k.extract().map_err(|e| {
                SqliteClientError::InvalidInput(format!("schema column name must be str: {e}"))
            })?;
            hints.push((name, parse_py_arrow_type(&v)?));
        }
        return Ok((!hints.is_empty()).then_some(hints));
    }

    if obj.hasattr("names").unwrap_or(false) && obj.hasattr("types").unwrap_or(false) {
        let iter = obj.try_iter().map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to iterate schema fields: {e}"))
        })?;
        for item_res in iter {
            let field = item_res.map_err(|e| {
                SqliteClientError::InvalidInput(format!("failed to read schema field: {e}"))
            })?;
            hints.push(extract_field_or_pair(&field)?);
        }
        return Ok((!hints.is_empty()).then_some(hints));
    }

    if obj.hasattr("items").unwrap_or(false) {
        let items = obj.call_method0("items").map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to read schema mapping items: {e}"))
        })?;
        let iter = items.try_iter().map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to iterate schema items: {e}"))
        })?;
        for item_res in iter {
            let item = item_res.map_err(|e| {
                SqliteClientError::InvalidInput(format!("failed to read schema item: {e}"))
            })?;
            hints.push(extract_field_or_pair(&item)?);
        }
        return Ok((!hints.is_empty()).then_some(hints));
    }

    let iter = obj.try_iter().map_err(|_| {
        SqliteClientError::InvalidInput(
            "schema must be a mapping, pyarrow.Schema, or sequence of (name, type) pairs"
                .to_string(),
        )
    })?;
    for item_res in iter {
        let item = item_res.map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to read schema item: {e}"))
        })?;
        hints.push(extract_field_or_pair(&item)?);
    }
    Ok((!hints.is_empty()).then_some(hints))
}

fn arrow_payload_to_py_cursor(py: Python<'_>, payload: ArrowResultPayload) -> PyResult<Py<PyAny>> {
    match payload {
        ArrowResultPayload::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region),
        ArrowResultPayload::Inline {
            ipc_bytes,
            row_count,
            ..
        } => {
            let shm_name = next_shm_name("/vtb_sqlite_inline", '_');
            let (name, len, region) = write_shm_arrow_region_unregistered(&shm_name, &ipc_bytes)
                .map_err(SqliteClientError::ShmArrow)
                .map_err(|e| e.into_py_err(py))?;
            construct_py_arrow_cursor(py, &name, len, row_count, region)
        }
    }
}

fn pipeline_to_py(py: Python<'_>, results: Vec<PipelineResultItem>) -> PyResult<Py<PyList>> {
    let mut items = Vec::with_capacity(results.len());
    for result in results {
        items.push(result.into_py(py)?);
    }
    Ok(PyList::new(py, items)?.unbind())
}

fn names_to_py_tuple<'py>(py: Python<'py>, columns: &[String]) -> PyResult<Bound<'py, PyTuple>> {
    PyTuple::new(
        py,
        columns
            .iter()
            .map(|name| PyString::intern(py, name.as_str())),
    )
}

fn raw_json_mode(mode: &str) -> PyResult<bool> {
    match mode {
        "decode" => Ok(false),
        "raw" => Ok(true),
        _ => Err(PyValueError::new_err(
            "json_decode_mode must be 'decode' or 'raw'",
        )),
    }
}

fn outcome_to_rows<'py>(
    py: Python<'py>,
    result: SqliteRowsWireEncoder,
    list_names: bool,
) -> PyResult<Py<PyAny>> {
    let names: Py<PyAny> = if list_names {
        names_to_py_list(py, result.column_names())?
            .into_any()
            .unbind()
    } else {
        names_to_py_tuple(py, result.column_names())?
            .into_any()
            .unbind()
    };
    let rows = if result.json_columns.is_empty() {
        rows_to_py_list(py, result.outcome.rows)?
    } else {
        result.to_raw_rows(py)?
    };
    Ok((rows, names).into_pyobject(py)?.into_any().unbind())
}

/// Project the result after releasing the SQLite connection, while Python is detached.
fn query_projected<T>(
    pool: &SqlitePool,
    op: Option<&OpCancel>,
    sql: &str,
    params: BoundParams,
    track_json: bool,
    max_materialized_rows: Option<usize>,
    project: impl FnOnce(SqliteRowsWireEncoder) -> T,
) -> Result<(i64, T), SqliteClientError> {
    let mut json_columns = Vec::new();
    let outcome = pool.run_with_json_columns(
        op,
        sql,
        params,
        track_json.then_some(&mut json_columns),
        max_materialized_rows,
    )?;
    let rowid = outcome.lastrowid.unwrap_or(0);
    Ok((
        rowid,
        project(SqliteRowsWireEncoder {
            outcome,
            json_columns,
        }),
    ))
}

fn encode_wire_query(query: WireQuery, rows: SqliteRowsWireEncoder) -> WireResult {
    let row_count = if rows.outcome.columns.is_none() {
        rows.outcome.rowcount.max(0) as u64
    } else {
        rows.row_count() as u64
    };
    let (format, payload) = match query {
        WireQuery::Rows(format) => (format, encode_rows(&rows, format).map(Some)),
        WireQuery::JsonValue => (WireOutputFormat::JsonBytes, rows.into_raw_json_value()),
    };
    WireResult {
        payload,
        format,
        row_count,
    }
}

struct FirstRow {
    columns: Arc<[String]>,
    values: Vec<SqliteValue>,
}

fn first_row(rows: SqliteRowsWireEncoder) -> Option<FirstRow> {
    // Drain the statement normally, then drop later rows while Python is detached.
    Some(FirstRow {
        columns: rows.outcome.columns?,
        values: rows.outcome.rows.into_iter().next()?,
    })
}

fn first_row_to_dict(py: Python<'_>, row: Option<FirstRow>) -> PyResult<Py<PyAny>> {
    let Some(row) = row else {
        return Ok(py.None());
    };
    let dict = PyDict::new(py);
    for (name, value) in row.columns.iter().zip(row.values) {
        dict.set_item(PyString::new(py, name), value.into_py(py))?;
    }
    Ok(dict.into_any().unbind())
}

fn outcome_to_dicts<'py>(
    py: Python<'py>,
    outcome: StatementOutcome,
) -> PyResult<Bound<'py, PyList>> {
    let Some(columns) = outcome.columns else {
        return Ok(PyList::empty(py));
    };
    let keys = names_to_py_tuple(py, &columns)?;
    let mut dicts = Vec::with_capacity(outcome.rows.len());
    for row in outcome.rows {
        let dict = PyDict::new(py);
        for (key, value) in keys.iter_borrowed().zip(row) {
            dict.set_item(key, value.into_py(py))?;
        }
        dicts.push(dict);
    }
    PyList::new(py, dicts)
}

fn outcome_to_value(
    py: Python<'_>,
    outcome: StatementOutcome,
) -> Result<Py<PyAny>, SqliteClientError> {
    if outcome.columns.is_none() {
        return Err(SqliteClientError::NotFound(
            "Query returned no rows".to_string(),
        ));
    }
    let Some(first_row) = outcome.rows.into_iter().next() else {
        return Err(SqliteClientError::NotFound(
            "Query returned no rows".to_string(),
        ));
    };
    Ok(first_row
        .into_iter()
        .next()
        .map_or_else(|| py.None(), |value| value.into_py(py)))
}

const fn outcome_to_dml(outcome: &StatementOutcome) -> (i64, Option<i64>) {
    let changes = if outcome.rowcount < 0 {
        0
    } else {
        outcome.rowcount
    };
    (changes, outcome.lastrowid)
}

macro_rules! impl_sqlite_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
        size_ret = $size_ret:ty,
        unit_ret = $unit_ret:ty,
        list_ret = $list_ret:ty,
        any_ret = $any_ret:ty,
        dml_ret = $dml_ret:ty,
        extra = { $($extra:tt)* }
    ) => {
        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                path = ":memory:",
                *,
                wal_mode = true,
                synchronous = "NORMAL",
                mmap_size = 268435456,
                busy_timeout_ms = 5000,
                max_readers = 8,
                foreign_keys = true,
                enable_jsonb = true
            ))]
            pub fn new(
                py: Python<'_>,
                path: &str,
                wal_mode: bool,
                synchronous: &str,
                mmap_size: u64,
                busy_timeout_ms: u32,
                max_readers: usize,
                foreign_keys: bool,
                enable_jsonb: bool,
            ) -> PyResult<Self> {
                let config = parse_config(
                    path,
                    wal_mode,
                    synchronous,
                    mmap_size,
                    busy_timeout_ms,
                    max_readers,
                    foreign_keys,
                    enable_jsonb,
                )
                .map_err(|e| e.into_py_err(py))?;

                let pool = py
                    .detach(|| SqlitePool::open(config))
                    .map_err(|e| e.into_py_err(py))?;
                Ok(Self::from_pool(pool))
            }

            #[getter]
            pub fn path(&self) -> String {
                self.pool.path().to_string()
            }

            #[getter]
            pub fn in_transaction(&self) -> bool {
                self.pool.in_transaction()
            }

            #[getter]
            pub fn closed(&self) -> bool {
                self.pool.is_closed()
            }

            #[getter]
            pub fn last_insert_rowid(&self) -> i64 {
                self.pool.last_insert_rowid()
            }

            #[getter]
            pub fn last_statement_rowid(&self) -> Option<i64> {
                match self.last_statement_rowid.load(Ordering::Acquire) {
                    0 => None,
                    rowid => Some(rowid),
                }
            }

            pub fn cancel(&self) -> PyResult<()> {
                self.pool.cancel();
                Ok(())
            }

            #[pyo3(signature = (sql, params = None))]
            pub fn execute(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<$size_ret> {
                self.run_execute(py, sql, params)
            }

            pub fn execute_many(
                &self,
                py: Python<'_>,
                sql: &str,
                params_seq: &Bound<'_, PyAny>,
            ) -> PyResult<$size_ret> {
                self.run_execute_many(py, sql, params_seq)
            }

            pub fn execute_script(&self, py: Python<'_>, sql_script: &str) -> PyResult<$unit_ret> {
                self.run_execute_script(py, sql_script)
            }

            #[pyo3(signature = (operations, *, use_savepoint = false))]
            pub fn execute_pipeline(
                &self,
                py: Python<'_>,
                operations: &Bound<'_, PyAny>,
                use_savepoint: bool,
            ) -> PyResult<$list_ret> {
                self.run_execute_pipeline(py, operations, use_savepoint)
            }

            #[pyo3(signature = (sql, params = None, *, batch_size = 8192, schema = None))]
            pub fn select_to_arrow(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                batch_size: usize,
                schema: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<$any_ret> {
                self.run_select_to_arrow(py, sql, params, batch_size, schema)
            }

            #[pyo3(signature = (table_name, source, *, columns = None))]
            pub fn load_from_arrow(
                &self,
                py: Python<'_>,
                table_name: &str,
                source: &Bound<'_, PyAny>,
                columns: Option<Vec<String>>,
            ) -> PyResult<$size_ret> {
                self.run_load_from_arrow(py, table_name, source, columns)
            }

            #[pyo3(signature = (target_path, *, pages_per_step = 256, sleep_ms = 0))]
            pub fn backup_to(
                &self,
                py: Python<'_>,
                target_path: &str,
                pages_per_step: i32,
                sleep_ms: u64,
            ) -> PyResult<$unit_ret> {
                self.run_backup_to(py, target_path, pages_per_step, sleep_ms)
            }

            #[pyo3(signature = (source_path, *, pages_per_step = 256, sleep_ms = 0))]
            pub fn restore_from(
                &self,
                py: Python<'_>,
                source_path: &str,
                pages_per_step: i32,
                sleep_ms: u64,
            ) -> PyResult<$unit_ret> {
                self.run_restore_from(py, source_path, pages_per_step, sleep_ms)
            }

            #[pyo3(signature = (mode = "IMMEDIATE"))]
            pub fn begin(&self, py: Python<'_>, mode: &str) -> PyResult<$unit_ret> {
                self.run_begin(py, mode)
            }

            pub fn commit(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.run_commit(py)
            }

            pub fn rollback(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.run_rollback(py)
            }

            pub fn close(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.run_close(py)
            }

            #[pyo3(signature = (*, lazy_begin = false))]
            pub fn cursor(&self, lazy_begin: bool) -> $cursor {
                $cursor::new(Arc::clone(&self.pool), lazy_begin)
            }

            #[pyo3(
                signature = (sql, params = None, *, json_decode_mode="decode", list_names = false),
                text_signature = "($self, sql, params=(), *, json_decode_mode='decode', list_names=False)"
            )]
            pub fn fetch_rows(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                json_decode_mode: &str,
                list_names: bool,
            ) -> PyResult<$any_ret> {
                let raw = raw_json_mode(json_decode_mode)?;
                self.run_fetch_rows(py, sql, params, raw, list_names)
            }

            #[pyo3(signature = (sql, params=None, *, status=200))]
            pub fn fetch_json_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_response(
                    py,
                    sql,
                    params,
                    status,
                    WireQuery::Rows(WireOutputFormat::JsonBytes),
                )
            }

            #[pyo3(signature = (sql, params=None, *, status=200))]
            pub fn fetch_msgpack_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_response(
                    py,
                    sql,
                    params,
                    status,
                    WireQuery::Rows(WireOutputFormat::MsgPackBytes),
                )
            }

            #[pyo3(signature = (sql, params=None, *, status=200))]
            pub fn fetch_raw_json_value(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_response(py, sql, params, status, WireQuery::JsonValue)
            }

            #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
            pub fn fetch_dict(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<$any_ret> {
                self.run_fetch_dict(py, sql, params)
            }

            #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
            pub fn fetch_dicts(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<$list_ret> {
                self.run_fetch_dicts(py, sql, params)
            }

            #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
            pub fn fetch_value(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<$any_ret> {
                self.run_fetch_value(py, sql, params)
            }

            #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
            pub fn execute_dml(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<$dml_ret> {
                self.run_execute_dml(py, sql, params)
            }

            $($extra)*
        }
    };
}

/// Synchronous native SQLite 3.45+ client bridged via dedicated worker threads.
#[pyclass(name = "SyncSQLiteClient", frozen, immutable_type, weakref)]
pub struct SyncSQLiteClient {
    pool: Arc<SqlitePool>,
    last_statement_rowid: AtomicI64,
}

impl SyncSQLiteClient {
    fn from_pool(pool: Arc<SqlitePool>) -> Self {
        Self {
            pool,
            last_statement_rowid: AtomicI64::new(0),
        }
    }

    fn run_once(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<StatementOutcome> {
        self.run_projected(py, sql, params, false, |rows| rows.outcome)
    }

    fn run_projected<T: Send>(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        track_json: bool,
        project: impl FnOnce(SqliteRowsWireEncoder) -> T + Send,
    ) -> PyResult<T> {
        self.run_projected_limited(py, sql, params, track_json, None, project)
    }

    fn run_projected_limited<T: Send>(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        track_json: bool,
        max_materialized_rows: Option<usize>,
        project: impl FnOnce(SqliteRowsWireEncoder) -> T + Send,
    ) -> PyResult<T> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = &self.pool;
        let (rowid, value) = py
            .detach(|| {
                query_projected(
                    pool,
                    None,
                    sql,
                    bound,
                    track_json,
                    max_materialized_rows,
                    project,
                )
            })
            .map_err(|e| e.into_py_err(py))?;
        self.last_statement_rowid.store(rowid, Ordering::Release);
        Ok(value)
    }

    fn run_execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        py.detach(move || pool.execute(sql_owned, bound))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        params_seq: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let seq = extract_params_sequence(params_seq).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        py.detach(move || pool.execute_many(sql_owned, seq))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_execute_script(&self, py: Python<'_>, sql_script: &str) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let script_owned = sql_script.to_string();
        py.detach(move || pool.execute_script(script_owned))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_execute_pipeline(
        &self,
        py: Python<'_>,
        operations: &Bound<'_, PyAny>,
        use_savepoint: bool,
    ) -> PyResult<Py<PyList>> {
        let ops = extract_operations(operations).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let results = py
            .detach(move || pool.execute_pipeline(ops, use_savepoint))
            .map_err(|e| e.into_py_err(py))?;
        pipeline_to_py(py, results)
    }

    fn run_select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
        schema: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let schema_hints = parse_schema_hints(schema).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        let payload = py
            .detach(move || {
                pool.select_to_arrow_with_schema(
                    sql_owned,
                    bound,
                    batch_size,
                    schema_hints.as_deref(),
                )
            })
            .map_err(|e| e.into_py_err(py))?;
        arrow_payload_to_py_cursor(py, payload)
    }

    fn run_load_from_arrow(
        &self,
        py: Python<'_>,
        table_name: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
    ) -> PyResult<usize> {
        let input = extract_sqlite_arrow_input(py, source).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let tbl_owned = table_name.to_string();
        py.detach(move || pool.load_from_arrow_input(tbl_owned, input, columns))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_backup_to(
        &self,
        py: Python<'_>,
        target_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let target_owned = target_path.to_string();
        py.detach(move || pool.backup_to(target_owned, pages_per_step, sleep_ms))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_restore_from(
        &self,
        py: Python<'_>,
        source_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let source_owned = source_path.to_string();
        py.detach(move || pool.restore_from(source_owned, pages_per_step, sleep_ms))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_begin(&self, py: Python<'_>, mode: &str) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let mode_owned = mode.to_string();
        py.detach(move || pool.begin(mode_owned))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_commit(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        py.detach(move || pool.commit())
            .map_err(|e| e.into_py_err(py))
    }

    fn run_rollback(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        py.detach(move || pool.rollback())
            .map_err(|e| e.into_py_err(py))
    }

    fn run_close(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        py.detach(move || pool.close());
        Ok(())
    }

    fn run_fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        raw: bool,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        let rows = self.run_projected(py, sql, params, raw, std::convert::identity)?;
        outcome_to_rows(py, rows, list_names)
    }

    fn run_fetch_dict(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let row = self.run_projected_limited(py, sql, params, false, Some(1), first_row)?;
        first_row_to_dict(py, row)
    }

    fn run_fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyList>> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_dicts(py, outcome).map(Bound::unbind)
    }

    fn run_fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_value(py, outcome).map_err(|e| e.into_py_err(py))
    }

    fn run_execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(i64, Option<i64>)> {
        let outcome = self.run_once(py, sql, params)?;
        Ok(outcome_to_dml(&outcome))
    }

    fn fetch_response(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        let encoded = self.run_projected(
            py,
            sql,
            params,
            matches!(query, WireQuery::Rows(_)),
            |rows| encode_wire_query(query, rows),
        )?;
        encoded.into_response(py, status)
    }
}

impl_sqlite_client_pymethods!(
    SyncSQLiteClient,
    cursor = SyncSQLiteCursor,
    size_ret = usize,
    unit_ret = (),
    list_ret = Py<PyList>,
    any_ret = Py<PyAny>,
    dml_ret = (i64, Option<i64>),
    extra = {
        pub fn to_async(&self) -> AsyncSQLiteClient {
            AsyncSQLiteClient::from_pool(Arc::clone(&self.pool))
        }

        #[pyo3(signature = (sql, params, schema_type, *, json_decode_mode="decode", return_raw_on_mismatch=false))]
        pub fn fetch_structs<'py>(
            &self,
            py: Python<'py>,
            sql: &str,
            params: Option<&Bound<'_, PyAny>>,
            schema_type: &Bound<'py, PyAny>,
            json_decode_mode: &str,
            return_raw_on_mismatch: bool,
        ) -> PyResult<Bound<'py, PyAny>> {
            let raw = raw_json_mode(json_decode_mode)?;
            let rows = self.run_projected(py, sql, params, raw, std::convert::identity)?;
            rows.to_structs(py, schema_type, return_raw_on_mismatch)
        }
    }
);

/// Asynchronous native SQLite 3.45+ client bridged via Tokio and completion drainer.
#[pyclass(name = "AsyncSQLiteClient", frozen, immutable_type, weakref)]
pub struct AsyncSQLiteClient {
    pool: Arc<SqlitePool>,
    last_statement_rowid: Arc<AtomicI64>,
}

impl AsyncSQLiteClient {
    fn from_pool(pool: Arc<SqlitePool>) -> Self {
        Self {
            pool,
            last_statement_rowid: Arc::new(AtomicI64::new(0)),
        }
    }

    fn spawn_single_call<'py, M>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        M: FnOnce(Python<'_>, StatementOutcome) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        self.spawn_projected(py, sql, params, false, |rows| rows.outcome, map_ok)
    }

    fn fetch_response(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<TaskAwaitable>> {
        let status = raw_status(status)?;
        self.spawn_projected(
            py,
            sql,
            params,
            matches!(query, WireQuery::Rows(_)),
            move |rows| encode_wire_query(query, rows),
            move |py, encoded| encoded.into_response(py, status),
        )
        .map(Bound::unbind)
    }

    fn spawn_operation<'py, T: Send + 'static>(
        &self,
        py: Python<'py>,
        run: impl FnOnce(&SqlitePool, &OpCancel) -> Result<T, SqliteClientError> + Send + 'static,
        map_ok: impl FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let cancel_pool = Arc::clone(&self.pool);
        let op = pool.next_op_id();
        let cancel_op = op.clone();
        spawn_blocking_completion_with_cancel(
            py,
            move || run(&pool, &op),
            map_ok,
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(&cancel_op);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn spawn_projected<'py, T: Send + 'static, M>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        track_json: bool,
        project: impl FnOnce(SqliteRowsWireEncoder) -> T + Send + 'static,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        self.spawn_projected_limited(py, sql, params, track_json, None, project, map_ok)
    }

    fn spawn_projected_limited<'py, T: Send + 'static, M>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        track_json: bool,
        max_materialized_rows: Option<usize>,
        project: impl FnOnce(SqliteRowsWireEncoder) -> T + Send + 'static,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        let last_rowid = Arc::clone(&self.last_statement_rowid);

        self.spawn_operation(
            py,
            move |pool, op| {
                query_projected(
                    pool,
                    Some(op),
                    &sql_owned,
                    bound,
                    track_json,
                    max_materialized_rows,
                    project,
                )
            },
            move |py, (rowid, value)| {
                last_rowid.store(rowid, Ordering::Release);
                map_ok(py, value)
            },
        )
    }

    fn run_execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| pool.execute_with_op_id(op_id, sql_owned, bound),
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
        .map(Bound::unbind)
    }

    fn run_execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        params_seq: &Bound<'_, PyAny>,
    ) -> PyResult<Py<TaskAwaitable>> {
        let seq = extract_params_sequence(params_seq).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| pool.execute_many_with_op_id(op_id, sql_owned, seq),
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
        .map(Bound::unbind)
    }

    fn run_execute_script(&self, py: Python<'_>, sql_script: &str) -> PyResult<Py<TaskAwaitable>> {
        let script_owned = sql_script.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| pool.execute_script_with_op_id(op_id, script_owned),
            |py, ()| Ok(py.None()),
        )
        .map(Bound::unbind)
    }

    fn run_execute_pipeline(
        &self,
        py: Python<'_>,
        operations: &Bound<'_, PyAny>,
        use_savepoint: bool,
    ) -> PyResult<Py<TaskAwaitable>> {
        let ops = extract_operations(operations).map_err(|e| e.into_py_err(py))?;
        self.spawn_operation(
            py,
            move |pool, op_id| pool.execute_pipeline_with_op_id(op_id, ops, use_savepoint),
            |py, results| pipeline_to_py(py, results).map(Py::into_any),
        )
        .map(Bound::unbind)
    }

    fn run_select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
        schema: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let schema_hints = parse_schema_hints(schema).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| {
                pool.select_to_arrow_with_op_id_and_schema(
                    op_id,
                    sql_owned,
                    bound,
                    batch_size,
                    schema_hints.as_deref(),
                )
            },
            arrow_payload_to_py_cursor,
        )
        .map(Bound::unbind)
    }

    fn run_load_from_arrow(
        &self,
        py: Python<'_>,
        table_name: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        let input = extract_sqlite_arrow_input(py, source).map_err(|e| e.into_py_err(py))?;
        let tbl_owned = table_name.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| {
                pool.load_from_arrow_input_with_op_id(op_id, tbl_owned, input, columns)
            },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
        .map(Bound::unbind)
    }

    fn run_backup_to(
        &self,
        py: Python<'_>,
        target_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<Py<TaskAwaitable>> {
        let target_owned = target_path.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| {
                pool.backup_to_with_op_id(op_id, target_owned, pages_per_step, sleep_ms)
            },
            |py, ()| Ok(py.None()),
        )
        .map(Bound::unbind)
    }

    fn run_restore_from(
        &self,
        py: Python<'_>,
        source_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<Py<TaskAwaitable>> {
        let source_owned = source_path.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| {
                pool.restore_from_with_op_id(op_id, source_owned, pages_per_step, sleep_ms)
            },
            |py, ()| Ok(py.None()),
        )
        .map(Bound::unbind)
    }

    fn run_begin(&self, py: Python<'_>, mode: &str) -> PyResult<Py<TaskAwaitable>> {
        let mode_owned = mode.to_string();
        self.spawn_operation(
            py,
            move |pool, op_id| pool.begin_with_op_id(op_id, mode_owned),
            |py, ()| Ok(py.None()),
        )
        .map(Bound::unbind)
    }

    fn run_commit(&self, py: Python<'_>) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_operation(py, SqlitePool::commit_with_op_id, |py, ()| Ok(py.None()))
            .map(Bound::unbind)
    }

    fn run_rollback(&self, py: Python<'_>) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_operation(py, SqlitePool::rollback_with_op_id, |py, ()| Ok(py.None()))
            .map(Bound::unbind)
    }

    fn run_close(&self, py: Python<'_>) -> PyResult<Py<TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        spawn_blocking_completion_with_cancel(
            py,
            move || {
                pool.close();
                Ok::<(), SqliteClientError>(())
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            || {},
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        raw: bool,
        list_names: bool,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_projected(
            py,
            sql,
            params,
            raw,
            std::convert::identity,
            move |py, rows| outcome_to_rows(py, rows, list_names),
        )
        .map(Bound::unbind)
    }

    fn run_fetch_dict(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_projected_limited(
            py,
            sql,
            params,
            false,
            Some(1),
            first_row,
            first_row_to_dict,
        )
        .map(Bound::unbind)
    }

    fn run_fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dicts(py, outcome)?.into_any().unbind())
        })
        .map(Bound::unbind)
    }

    fn run_fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            outcome_to_value(py, outcome).map_err(|e| e.into_py_err(py))
        })
        .map(Bound::unbind)
    }

    fn run_execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dml(&outcome)
                .into_pyobject(py)?
                .into_any()
                .unbind())
        })
        .map(Bound::unbind)
    }
}

impl_sqlite_client_pymethods!(
    AsyncSQLiteClient,
    cursor = AsyncSQLiteCursor,
    size_ret = Py<TaskAwaitable>,
    unit_ret = Py<TaskAwaitable>,
    list_ret = Py<TaskAwaitable>,
    any_ret = Py<TaskAwaitable>,
    dml_ret = Py<TaskAwaitable>,
    extra = {
        pub fn to_sync(&self) -> SyncSQLiteClient {
            SyncSQLiteClient::from_pool(Arc::clone(&self.pool))
        }

        #[pyo3(signature = (sql, params, schema_type, *, json_decode_mode="decode", return_raw_on_mismatch=false))]
        pub fn fetch_structs<'py>(
            &self,
            py: Python<'py>,
            sql: &str,
            params: Option<&Bound<'_, PyAny>>,
            schema_type: Py<PyAny>,
            json_decode_mode: &str,
            return_raw_on_mismatch: bool,
        ) -> PyResult<Bound<'py, TaskAwaitable>> {
            let raw = raw_json_mode(json_decode_mode)?;
            self.spawn_projected(
                py,
                sql,
                params,
                raw,
                std::convert::identity,
                move |py, rows| {
                    Ok(rows
                        .to_structs(py, schema_type.bind(py), return_raw_on_mismatch)?
                        .unbind())
                },
            )
        }
    }
);
