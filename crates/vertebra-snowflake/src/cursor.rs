//! Shared PEP 249 cursor state, cell/row/metadata conversion helpers, and `SyncSnowflakeCursor`.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use vertebra_db::py_async::run_sync_with_completion_queue;
use vertebra_db::py_cursor::{
    BufferedCursorState, BufferedExecutingGuard, CursorResultState, build_description_7tuple,
    impl_sync_buffered_cursor_methods, lock_state, rows_to_dicts as shared_rows_to_dicts,
    rows_to_tuples as shared_rows_to_tuples,
};
use vertebra_db::py_errors::cursor_interface_err;

use crate::client::{RequestCancelContext, SnowflakeClient};
use crate::codec::{
    SnowflakeCellValue, SnowflakeColumnMeta, SnowflakeParameter, SnowflakeQueryOptions,
    SnowflakeQueryResult, parse_parameters_json,
};
use crate::errors::{SnowflakeError, snowflake_error_to_py};

const NEED_ENCODER_MSG: &str = "Snowflake cursor needs encoded parameters JSON or a param_encoder";

/// Convert a decoded [`SnowflakeCellValue`] into a Python object.
pub(crate) fn cell_to_py(py: Python<'_>, cell: &SnowflakeCellValue) -> PyResult<Py<PyAny>> {
    match cell {
        SnowflakeCellValue::Null => Ok(py.None()),
        SnowflakeCellValue::Bool(b) => Ok((*b).into_pyobject(py)?.to_owned().into_any().unbind()),
        SnowflakeCellValue::Int64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        SnowflakeCellValue::Float64(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        SnowflakeCellValue::String(s) | SnowflakeCellValue::Json(s) => {
            Ok(s.into_pyobject(py)?.into_any().unbind())
        }
        SnowflakeCellValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
    }
}

/// Convert decoded query rows into Python row tuples.
pub(crate) fn rows_to_tuples(
    py: Python<'_>,
    result: &SnowflakeQueryResult,
) -> PyResult<Vec<Py<PyTuple>>> {
    shared_rows_to_tuples(py, &result.rows, cell_to_py)
}

/// Convert decoded query rows into Python dictionaries preserving result column order.
pub(crate) fn rows_to_dicts<'py>(
    py: Python<'py>,
    result: &SnowflakeQueryResult,
) -> PyResult<Bound<'py, PyList>> {
    let max_row_len = result.rows.iter().map(Vec::len).max().unwrap_or(0);
    let width = result
        .columns
        .len()
        .max(result.schema.len())
        .max(max_row_len);
    let col_names: Vec<std::borrow::Cow<'_, str>> = (0..width)
        .map(|idx| {
            result
                .columns
                .get(idx)
                .map(|s| std::borrow::Cow::Borrowed(s.as_str()))
                .or_else(|| {
                    result
                        .schema
                        .get(idx)
                        .map(|c| std::borrow::Cow::Borrowed(c.name.as_str()))
                })
                .unwrap_or_else(|| std::borrow::Cow::Owned(format!("col_{idx}")))
        })
        .collect();
    shared_rows_to_dicts(py, &col_names, &result.rows, |py, _, cell| {
        cell_to_py(py, cell)
    })
}

/// Build the PEP 249 7-item `description` tuple `(name, type_name, None, None, None, None, nullable)`.
pub(crate) fn describe_columns(
    py: Python<'_>,
    schema: &[SnowflakeColumnMeta],
) -> PyResult<Py<PyTuple>> {
    build_description_7tuple(
        py,
        schema.iter().map(|c| {
            (
                c.name.as_str(),
                Some(PyString::new(py, &c.type_name).into_any().unbind()),
                Some(c.nullable),
            )
        }),
    )
}

/// Build the Python metadata dictionary matching `SnowflakeQueryMetadata`.
pub(crate) fn query_metadata_to_py(
    py: Python<'_>,
    result: &SnowflakeQueryResult,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("statement_handle", &result.statement_handle)?;
    dict.set_item("total_rows", result.total_rows)?;
    dict.set_item("format", &result.format)?;
    dict.set_item("partition_count", result.partition_count)?;
    dict.set_item("num_dml_affected_rows", result.num_dml_affected_rows)?;
    dict.set_item("sql_state", &result.sql_state)?;
    Ok(dict.unbind())
}

/// Convert a [`SnowflakeColumnMeta`] into a Python dictionary matching `SnowflakeColumnSchema`.
pub(crate) fn column_schema_to_py(
    py: Python<'_>,
    col: &SnowflakeColumnMeta,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &col.name)?;
    dict.set_item("type_name", &col.type_name)?;
    dict.set_item("scale", col.scale)?;
    dict.set_item("precision", col.precision)?;
    dict.set_item("length", col.length)?;
    dict.set_item("byte_length", col.byte_length)?;
    dict.set_item("nullable", col.nullable)?;
    dict.set_item("database", &col.database)?;
    dict.set_item("schema", &col.schema)?;
    dict.set_item("table", &col.table)?;
    Ok(dict.unbind())
}

/// Convert a [`SnowflakeQueryResult`] into the Python `SnowflakeQueryResult` payload dict.
pub(crate) fn query_result_to_py(
    py: Python<'_>,
    result: &SnowflakeQueryResult,
) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("columns", PyList::new(py, &result.columns)?)?;

    let mut schema_dicts = Vec::with_capacity(result.schema.len());
    for col in &result.schema {
        schema_dicts.push(column_schema_to_py(py, col)?);
    }
    dict.set_item("schema", PyList::new(py, schema_dicts)?)?;

    let row_tuples = rows_to_tuples(py, result)?;
    dict.set_item("rows", PyList::new(py, row_tuples)?)?;
    dict.set_item("metadata", query_metadata_to_py(py, result)?)?;
    Ok(dict.into_any().unbind())
}

fn encode_with_param_encoder(
    py: Python<'_>,
    sql: &str,
    obj: &Bound<'_, PyAny>,
    param_encoder: Option<&Py<PyAny>>,
) -> PyResult<(String, Vec<SnowflakeParameter>)> {
    let Some(enc) = param_encoder else {
        return Err(cursor_interface_err(py, NEED_ENCODER_MSG));
    };
    let encoded = enc.bind(py).call1((sql, obj))?;
    let (rewritten_sql, params_json): (String, Option<String>) =
        encoded.extract().map_err(|err| {
            cursor_interface_err(
                py,
                &format!("param_encoder must return (str, str | None): {err}"),
            )
        })?;
    let parsed = match params_json.as_deref() {
        Some(text) if !text.trim().is_empty() => {
            parse_parameters_json(text).map_err(|e| snowflake_error_to_py(py, e))?
        }
        _ => Vec::new(),
    };
    Ok((rewritten_sql, parsed))
}

/// Resolve Python query parameters via JSON parsing or the cursor's `param_encoder`.
pub(crate) fn resolve_params_json(
    py: Python<'_>,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    param_encoder: Option<&Py<PyAny>>,
) -> PyResult<(String, Vec<SnowflakeParameter>)> {
    let Some(obj) = params else {
        return Ok((sql.to_string(), Vec::new()));
    };
    if obj.is_none() {
        return Ok((sql.to_string(), Vec::new()));
    }
    if let Ok(tup) = obj.cast_exact::<PyTuple>() {
        if tup.is_empty() {
            return Ok((sql.to_string(), Vec::new()));
        }
        return encode_with_param_encoder(py, sql, obj, param_encoder);
    }
    if let Ok(list) = obj.cast_exact::<PyList>() {
        if list.is_empty() {
            return Ok((sql.to_string(), Vec::new()));
        }
        return encode_with_param_encoder(py, sql, obj, param_encoder);
    }
    if let Ok(dict) = obj.cast_exact::<PyDict>() {
        if dict.is_empty() {
            return Ok((sql.to_string(), Vec::new()));
        }
        return encode_with_param_encoder(py, sql, obj, param_encoder);
    }
    if let Ok(text_obj) = obj.cast::<PyString>() {
        let text = text_obj.to_str()?;
        if text.trim().is_empty() {
            return Ok((sql.to_string(), Vec::new()));
        }
        let parsed = parse_parameters_json(text).map_err(|e| snowflake_error_to_py(py, e))?;
        return Ok((sql.to_string(), parsed));
    }
    if let Ok(0) = obj.len() {
        return Ok((sql.to_string(), Vec::new()));
    }
    encode_with_param_encoder(py, sql, obj, param_encoder)
}

/// Encode every parameter set in `seq_of_params` for `executemany`.
pub(crate) fn resolve_executemany_params(
    py: Python<'_>,
    sql: &str,
    seq_of_params: &Bound<'_, PyAny>,
    param_encoder: Option<&Py<PyAny>>,
) -> PyResult<Vec<(String, Vec<SnowflakeParameter>)>> {
    let iter = seq_of_params.try_iter().map_err(|err| {
        if err.is_instance_of::<pyo3::exceptions::PyTypeError>(py)
            || err.is_instance_of::<pyo3::exceptions::PyValueError>(py)
        {
            cursor_interface_err(py, &err.to_string())
        } else {
            err
        }
    })?;
    let mut statements = Vec::new();
    for item in iter {
        let item = item?;
        statements.push(resolve_params_json(py, sql, Some(&item), param_encoder)?);
    }
    Ok(statements)
}

/// Execute a sequence of encoded statements on `client` and accumulate total row counts.
pub(crate) async fn run_executemany_statements(
    client: Arc<SnowflakeClient>,
    base_opts: SnowflakeQueryOptions,
    statements: Vec<(String, Vec<SnowflakeParameter>)>,
    cancel_ctx: Option<Arc<RequestCancelContext>>,
) -> Result<(i64, Option<SnowflakeQueryResult>), SnowflakeError> {
    let mut total: i64 = 0;
    let mut last_result: Option<SnowflakeQueryResult> = None;
    for (stmt_sql, stmt_params) in statements {
        if cancel_ctx
            .as_ref()
            .is_some_and(|ctx| ctx.signal.is_cancelled())
        {
            return Err(SnowflakeError::Cancelled(
                "Snowflake executemany was cancelled".to_string(),
            ));
        }
        let mut opts = base_opts.clone();
        opts.parameters = stmt_params;
        let res = client
            .execute_statement_with_cancel(&stmt_sql, &opts, cancel_ctx.clone())
            .await?;
        let per_call = res
            .num_dml_affected_rows
            .unwrap_or_else(|| i64::try_from(res.rows.len()).unwrap_or(i64::MAX));
        total = total.saturating_add(per_call);
        last_result = Some(res);
    }
    Ok((total, last_result))
}

/// Buffered result and PEP 249 state shared by `SyncSnowflakeCursor` and `AsyncSnowflakeCursor`.
pub(crate) struct CursorState {
    pub(crate) buf: BufferedCursorState,
    pub(crate) statement_handle: Option<String>,
    pub(crate) query_metadata: Option<Py<PyDict>>,
}

impl Deref for CursorState {
    type Target = BufferedCursorState;

    fn deref(&self) -> &Self::Target {
        &self.buf
    }
}

impl DerefMut for CursorState {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.buf
    }
}

impl CursorState {
    pub(crate) fn new() -> Self {
        Self {
            buf: BufferedCursorState::new(),
            statement_handle: None,
            query_metadata: None,
        }
    }

    pub(crate) fn store_query_result(
        &mut self,
        py: Python<'_>,
        result: &SnowflakeQueryResult,
    ) -> PyResult<()> {
        let meta = query_metadata_to_py(py, result)?;
        if result.schema.is_empty() {
            let rowcount = result.num_dml_affected_rows.unwrap_or(-1);
            self.store(None, Vec::new(), rowcount, None);
        } else {
            let desc = describe_columns(py, &result.schema)?;
            let rows = rows_to_tuples(py, result)?;
            let rowcount = result
                .num_dml_affected_rows
                .unwrap_or_else(|| i64::try_from(rows.len()).unwrap_or(i64::MAX));
            self.store(Some(desc), rows, rowcount, None);
        }
        self.query_metadata = Some(meta);
        self.statement_handle = result.statement_handle.clone();
        Ok(())
    }

    pub(crate) fn store_executemany_result(
        &mut self,
        py: Python<'_>,
        total_rows: i64,
        last_result: Option<&SnowflakeQueryResult>,
    ) -> PyResult<()> {
        let meta = last_result
            .map(|res| query_metadata_to_py(py, res))
            .transpose()?;
        let handle = last_result.and_then(|res| res.statement_handle.clone());
        self.store(None, Vec::new(), total_rows, None);
        self.query_metadata = meta;
        self.statement_handle = handle;
        Ok(())
    }

    pub(crate) fn clear_result(&mut self) {
        self.buf.clear_result();
        self.query_metadata = None;
        self.statement_handle = None;
    }

    pub(crate) fn close(&mut self) {
        self.buf.close();
        self.query_metadata = None;
        self.statement_handle = None;
    }
}

impl CursorResultState for CursorState {
    fn clear_result(&mut self) {
        CursorState::clear_result(self);
    }
}

/// Synchronous PEP 249 cursor backed by a native Snowflake client.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncSnowflakeCursor",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "SyncSnowflakeCursor",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type
    )
)]
pub struct SyncSnowflakeCursor {
    client: Arc<SnowflakeClient>,
    opts: SnowflakeQueryOptions,
    param_encoder: Option<Py<PyAny>>,
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
}

impl SyncSnowflakeCursor {
    pub(crate) fn new(
        client: Arc<SnowflakeClient>,
        opts: SnowflakeQueryOptions,
        param_encoder: Option<Py<PyAny>>,
    ) -> Self {
        Self {
            client,
            opts,
            param_encoder,
            state: Arc::new(Mutex::new(CursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl_sync_buffered_cursor_methods!(SyncSnowflakeCursor, state, {
    #[getter]
    fn query_metadata(&self, py: Python<'_>) -> Option<Py<PyDict>> {
        lock_state(&self.state)
            .query_metadata
            .as_ref()
            .map(|m| m.clone_ref(py))
    }

    #[getter]
    fn statement_handle(&self) -> Option<String> {
        lock_state(&self.state).statement_handle.clone()
    }

    #[getter]
    fn closed(&self) -> bool {
        lock_state(&self.state).closed
    }

    #[pyo3(signature = (sql, params=None))]
    fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        lock_state(&this.state).ensure_open(py)?;
        let guard = BufferedExecutingGuard::try_acquire(py, &this.state, &this.executing)?;
        let (resolved_sql, encoded_params) =
            resolve_params_json(py, sql, params, this.param_encoder.as_ref())?;
        let client = Arc::clone(&this.client);
        let mut exec_opts = this.opts.clone();
        exec_opts.parameters = encoded_params;

        let outcome = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&resolved_sql, &exec_opts).await
        });

        match outcome {
            Ok(result) => {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                        Ok(())
                    } else {
                        state.store_query_result(py, &result)
                    }
                })?;
                Ok(slf.clone())
            }
            Err(err) => {
                guard.clear_and_settle();
                Err(snowflake_error_to_py(py, err))
            }
        }
    }

    fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        lock_state(&this.state).ensure_open(py)?;
        let guard = BufferedExecutingGuard::try_acquire(py, &this.state, &this.executing)?;
        let statements =
            resolve_executemany_params(py, sql, seq_of_params, this.param_encoder.as_ref())?;
        if statements.is_empty() {
            guard.settle_with(|state| {
                if state.closed {
                    state.clear_result();
                    Ok(())
                } else {
                    state.store_executemany_result(py, 0, None)
                }
            })?;
            return Ok(slf.clone());
        }

        let client = Arc::clone(&this.client);
        let base_opts = this.opts.clone();
        let outcome = run_sync_with_completion_queue(
            py,
            run_executemany_statements(client, base_opts, statements, None),
        );

        match outcome {
            Ok((total, last_result)) => {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                        Ok(())
                    } else {
                        state.store_executemany_result(py, total, last_result.as_ref())
                    }
                })?;
                Ok(slf.clone())
            }
            Err(err) => {
                guard.clear_and_settle();
                Err(snowflake_error_to_py(py, err))
            }
        }
    }

    fn cancel(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.client);
        run_sync_with_completion_queue(py, async move { client.cancel_statement(None).await })
            .map_err(|e| snowflake_error_to_py(py, e))
    }

    fn setinputsizes(&self, sizes: &Bound<'_, PyAny>) {
        let _ = sizes;
    }

    #[pyo3(signature = (size, column=None))]
    fn setoutputsize(&self, size: i64, column: Option<i64>) {
        let _ = (size, column);
    }
});

/// Register `SyncSnowflakeCursor` on `vertebra.db.adapters.snowflake._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncSnowflakeCursor>()?;
    Ok(())
}
