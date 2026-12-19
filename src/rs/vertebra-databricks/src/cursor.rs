//! Shared PEP 249 cursor state, cell/row/metadata conversion helpers, and `SyncDatabricksCursor`.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use vertebra_db::py_async::run_sync_with_completion_queue;
use vertebra_db::py_cursor::{
    BufferedCursorState, BufferedExecutingGuard, CursorResultState, build_description_7tuple,
    lock_state, rows_to_tuples as shared_rows_to_tuples,
};
use vertebra_db::py_errors::cursor_interface_err;

use crate::client::DatabricksClient;
use crate::codec::{
    DatabricksCellValue, DatabricksColumnSchema, DatabricksParameter, DatabricksQueryOptions,
    DatabricksQueryResult, parse_parameters_json,
};
use crate::errors::{DatabricksError, databricks_error_to_py};

const NEED_ENCODER_MSG: &str = "Databricks cursor needs encoded parameters JSON or a param_encoder";

/// Convert a decoded [`DatabricksCellValue`] into a Python object.
pub(crate) fn cell_to_py(py: Python<'_>, cell: &DatabricksCellValue) -> PyResult<Py<PyAny>> {
    match cell {
        DatabricksCellValue::Null => Ok(py.None()),
        DatabricksCellValue::Bool(b) => Ok((*b).into_pyobject(py)?.to_owned().into_any().unbind()),
        DatabricksCellValue::Int64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        DatabricksCellValue::Float64(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        DatabricksCellValue::String(s) | DatabricksCellValue::Json(s) => {
            Ok(s.into_pyobject(py)?.into_any().unbind())
        }
        DatabricksCellValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
    }
}

/// Convert decoded query rows into Python row tuples.
pub(crate) fn rows_to_tuples(
    py: Python<'_>,
    result: &DatabricksQueryResult,
) -> PyResult<Vec<Py<PyTuple>>> {
    shared_rows_to_tuples(py, &result.rows, cell_to_py)
}

/// Convert decoded query rows into Python dictionaries preserving result column order.
pub(crate) fn rows_to_dicts(
    py: Python<'_>,
    result: &DatabricksQueryResult,
) -> PyResult<Vec<Py<PyDict>>> {
    let mut out = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let dict = PyDict::new(py);
        for (idx, cell) in row.iter().enumerate() {
            let value = cell_to_py(py, cell)?;
            if let Some(col_name) = result
                .columns
                .get(idx)
                .map(String::as_str)
                .or_else(|| result.schema.get(idx).map(|c| c.name.as_str()))
            {
                dict.set_item(col_name, value)?;
            } else {
                dict.set_item(format!("col_{idx}"), value)?;
            }
        }
        out.push(dict.unbind());
    }
    Ok(out)
}

/// Build the PEP 249 7-item `description` tuple `(name, type_name, None, None, None, None, nullable)`.
pub(crate) fn describe_columns(
    py: Python<'_>,
    schema: &[DatabricksColumnSchema],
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

/// Build the Python metadata dictionary for a [`DatabricksQueryResult`].
pub(crate) fn query_metadata_to_py(
    py: Python<'_>,
    result: &DatabricksQueryResult,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("statement_id", &result.statement_id)?;
    dict.set_item("total_rows", result.total_rows)?;
    dict.set_item("total_byte_count", result.total_byte_count)?;
    dict.set_item("truncated", result.truncated)?;
    dict.set_item("disposition", &result.disposition)?;
    dict.set_item("format", &result.format)?;
    dict.set_item("compression", &result.compression)?;
    dict.set_item("num_dml_affected_rows", result.num_dml_affected_rows)?;
    Ok(dict.unbind())
}

/// Convert a [`DatabricksColumnSchema`] into a Python dictionary matching `DatabricksColumnSchema`.
pub(crate) fn column_schema_to_py(
    py: Python<'_>,
    col: &DatabricksColumnSchema,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &col.name)?;
    dict.set_item("type_name", &col.type_name)?;
    dict.set_item("type_text", &col.type_text)?;
    dict.set_item("position", col.position)?;
    dict.set_item("type_precision", col.type_precision)?;
    dict.set_item("type_scale", col.type_scale)?;
    dict.set_item("nullable", col.nullable)?;
    Ok(dict.unbind())
}

/// Convert a [`DatabricksQueryResult`] into the Python `DatabricksQueryResult` payload dict.
pub(crate) fn query_result_to_py(
    py: Python<'_>,
    result: &DatabricksQueryResult,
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
) -> PyResult<(String, Vec<DatabricksParameter>)> {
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
            parse_parameters_json(text).map_err(|e| databricks_error_to_py(py, e))?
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
) -> PyResult<(String, Vec<DatabricksParameter>)> {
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
        let parsed = parse_parameters_json(text).map_err(|e| databricks_error_to_py(py, e))?;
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
) -> PyResult<Vec<(String, Vec<DatabricksParameter>)>> {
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
    client: Arc<DatabricksClient>,
    base_opts: DatabricksQueryOptions,
    statements: Vec<(String, Vec<DatabricksParameter>)>,
) -> Result<(i64, Option<DatabricksQueryResult>), DatabricksError> {
    let mut total: i64 = 0;
    let mut last_result: Option<DatabricksQueryResult> = None;
    for (stmt_sql, stmt_params) in statements {
        let mut opts = base_opts.clone();
        opts.parameters = stmt_params;
        let res = client.execute_statement(&stmt_sql, &opts).await?;
        let per_call = res
            .num_dml_affected_rows
            .unwrap_or_else(|| i64::try_from(res.rows.len()).unwrap_or(i64::MAX));
        total = total.saturating_add(per_call);
        last_result = Some(res);
    }
    Ok((total, last_result))
}

/// Buffered result and PEP 249 state shared by `SyncDatabricksCursor` and `AsyncDatabricksCursor`.
pub(crate) struct CursorState {
    pub(crate) buf: BufferedCursorState,
    pub(crate) statement_id: Option<String>,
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
    /// Construct a fresh, open cursor state with `rowcount = -1` and `arraysize = 1`.
    pub(crate) fn new() -> Self {
        Self {
            buf: BufferedCursorState::new(),
            statement_id: None,
            query_metadata: None,
        }
    }

    /// Store a decoded [`DatabricksQueryResult`] into buffered PEP 249 cursor state.
    pub(crate) fn store_query_result(
        &mut self,
        py: Python<'_>,
        result: &DatabricksQueryResult,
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
        self.statement_id = result.statement_id.clone();
        Ok(())
    }

    /// Store the aggregate outcome of `executemany`.
    pub(crate) fn store_executemany_result(
        &mut self,
        py: Python<'_>,
        total_rows: i64,
        last_result: Option<&DatabricksQueryResult>,
    ) -> PyResult<()> {
        let meta = last_result
            .map(|res| query_metadata_to_py(py, res))
            .transpose()?;
        let stmt_id = last_result.and_then(|res| res.statement_id.clone());
        self.store(None, Vec::new(), total_rows, None);
        self.query_metadata = meta;
        self.statement_id = stmt_id;
        Ok(())
    }

    /// Clear buffered rows and reset statement metadata after a failed call or close.
    pub(crate) fn clear_result(&mut self) {
        self.buf.clear_result();
        self.query_metadata = None;
        self.statement_id = None;
    }

    /// Close the cursor idempotently and release buffered rows and metadata.
    pub(crate) fn close(&mut self) {
        self.buf.close();
        self.query_metadata = None;
        self.statement_id = None;
    }
}

impl CursorResultState for CursorState {
    fn clear_result(&mut self) {
        CursorState::clear_result(self);
    }
}

/// Synchronous PEP 249 cursor backed by a native Databricks client.
#[pyclass(
    name = "SyncDatabricksCursor",
    frozen,
    immutable_type,
    module = "vertebra.db.adapters.databricks._native"
)]
pub struct SyncDatabricksCursor {
    client: Arc<DatabricksClient>,
    opts: DatabricksQueryOptions,
    param_encoder: Option<Py<PyAny>>,
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
}

impl SyncDatabricksCursor {
    pub(crate) fn new(
        client: Arc<DatabricksClient>,
        opts: DatabricksQueryOptions,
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

#[pymethods]
impl SyncDatabricksCursor {
    #[getter]
    fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        lock_state(&self.state).description(py)
    }

    #[getter]
    fn rowcount(&self) -> i64 {
        lock_state(&self.state).rowcount()
    }

    #[getter]
    fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        lock_state(&self.state).lastrowid(py)
    }

    #[getter]
    fn arraysize(&self) -> usize {
        lock_state(&self.state).arraysize()
    }

    #[setter]
    fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        lock_state(&self.state).set_arraysize(py, value)
    }

    #[getter]
    fn query_metadata(&self, py: Python<'_>) -> Option<Py<PyDict>> {
        lock_state(&self.state)
            .query_metadata
            .as_ref()
            .map(|m| m.clone_ref(py))
    }

    #[getter]
    fn statement_id(&self) -> Option<String> {
        lock_state(&self.state).statement_id.clone()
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
                Err(databricks_error_to_py(py, err))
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
            run_executemany_statements(client, base_opts, statements),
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
                Err(databricks_error_to_py(py, err))
            }
        }
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        lock_state(&self.state).fetchone(py)
    }

    #[pyo3(signature = (size=None))]
    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        lock_state(&self.state).fetchmany(py, size)
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        lock_state(&self.state).fetchall(py)
    }

    fn cancel(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.client);
        run_sync_with_completion_queue(py, async move { client.cancel_active(None).await })
            .map_err(|e| databricks_error_to_py(py, e))
    }

    fn close(&self) {
        lock_state(&self.state).close();
    }

    fn setinputsizes(&self, sizes: &Bound<'_, PyAny>) {
        let _ = sizes;
    }

    #[pyo3(signature = (size, column=None))]
    fn setoutputsize(&self, size: i64, column: Option<i64>) {
        let _ = (size, column);
    }

    fn __enter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    #[pyo3(signature = (exc_type=None, exc_value=None, traceback=None))]
    fn __exit__(
        &self,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_value: Option<&Bound<'_, PyAny>>,
        traceback: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        let _ = (exc_type, exc_value, traceback);
        self.close();
        false
    }

    fn __iter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        lock_state(&self.state).fetchone(py)
    }
}

/// Register `SyncDatabricksCursor` on `vertebra.db.adapters.databricks._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncDatabricksCursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pyo3::prelude::*;
    use pyo3::types::{PyBool, PyBytes, PyCFunction, PyList, PyTuple};
    use vertebra_db::py_errors::resolve_db_exceptions;

    use crate::client::{DatabricksClient, DatabricksClientConfig};
    use crate::codec::{
        DatabricksCellValue, DatabricksColumnSchema, DatabricksQueryOptions, DatabricksQueryResult,
    };
    use crate::token::TokenSource;

    use super::{
        CursorState, SyncDatabricksCursor, cell_to_py, resolve_params_json, rows_to_dicts,
    };

    fn sample_schema() -> Vec<DatabricksColumnSchema> {
        vec![
            DatabricksColumnSchema {
                name: "id".to_string(),
                type_name: "BIGINT".to_string(),
                type_text: "BIGINT".to_string(),
                position: 0,
                type_precision: Some(19),
                type_scale: Some(0),
                nullable: false,
            },
            DatabricksColumnSchema {
                name: "label".to_string(),
                type_name: "STRING".to_string(),
                type_text: "STRING".to_string(),
                position: 1,
                type_precision: None,
                type_scale: None,
                nullable: true,
            },
        ]
    }

    fn dummy_client() -> Arc<DatabricksClient> {
        let token = TokenSource::from_static("test-token".to_string()).expect("token");
        Arc::new(
            DatabricksClient::new(
                DatabricksClientConfig {
                    host: "http://127.0.0.1:9".to_string(),
                    http_path: "/sql/1.0/warehouses/wh1".to_string(),
                    ..Default::default()
                },
                token,
            )
            .expect("client"),
        )
    }

    #[test]
    fn store_query_result_sets_7tuple_description_rowcount_and_metadata() {
        Python::initialize();
        Python::attach(|py| {
            let result = DatabricksQueryResult {
                columns: vec!["id".to_string(), "label".to_string()],
                schema: sample_schema(),
                rows: vec![
                    vec![
                        DatabricksCellValue::Int64(1),
                        DatabricksCellValue::String("alpha".to_string()),
                    ],
                    vec![DatabricksCellValue::Int64(2), DatabricksCellValue::Null],
                ],
                total_rows: 2,
                total_byte_count: Some(128),
                truncated: false,
                statement_id: Some("stmt-123".to_string()),
                num_dml_affected_rows: None,
                disposition: "EXTERNAL_LINKS".to_string(),
                format: "ARROW_STREAM".to_string(),
                compression: Some("LZ4_FRAME".to_string()),
            };

            let mut state = CursorState::new();
            state
                .store_query_result(py, &result)
                .expect("store_query_result");

            assert_eq!(state.rowcount(), 2);
            assert_eq!(state.statement_id.as_deref(), Some("stmt-123"));

            let desc = state.description(py).expect("description");
            let desc_bound = desc.bind(py);
            assert_eq!(desc_bound.len(), 2);

            let col0 = desc_bound
                .get_item(0)
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            assert_eq!(col0.len(), 7);
            assert_eq!(col0.get_item(0).unwrap().extract::<String>().unwrap(), "id");
            assert_eq!(
                col0.get_item(1).unwrap().extract::<String>().unwrap(),
                "BIGINT"
            );
            assert!(col0.get_item(2).unwrap().is_none());
            assert!(col0.get_item(3).unwrap().is_none());
            assert!(col0.get_item(4).unwrap().is_none());
            assert!(col0.get_item(5).unwrap().is_none());
            assert!(!col0.get_item(6).unwrap().extract::<bool>().unwrap());

            let col1 = desc_bound
                .get_item(1)
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            assert_eq!(
                col1.get_item(0).unwrap().extract::<String>().unwrap(),
                "label"
            );
            assert_eq!(
                col1.get_item(1).unwrap().extract::<String>().unwrap(),
                "STRING"
            );
            assert!(col1.get_item(6).unwrap().extract::<bool>().unwrap());

            let meta = state.query_metadata.as_ref().expect("meta").bind(py);
            assert_eq!(
                meta.get_item("statement_id")
                    .unwrap()
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("stmt-123")
            );
            assert_eq!(
                meta.get_item("total_rows")
                    .unwrap()
                    .unwrap()
                    .extract::<u64>()
                    .unwrap(),
                2
            );
            assert_eq!(
                meta.get_item("total_byte_count")
                    .unwrap()
                    .unwrap()
                    .extract::<Option<u64>>()
                    .unwrap(),
                Some(128)
            );
            assert!(
                !meta
                    .get_item("truncated")
                    .unwrap()
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert_eq!(
                meta.get_item("disposition")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "EXTERNAL_LINKS"
            );
            assert_eq!(
                meta.get_item("format")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "ARROW_STREAM"
            );
            assert_eq!(
                meta.get_item("compression")
                    .unwrap()
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("LZ4_FRAME")
            );
            assert!(
                meta.get_item("num_dml_affected_rows")
                    .unwrap()
                    .unwrap()
                    .is_none()
            );

            state.clear_result();
            assert_eq!(state.rowcount(), -1);
            assert!(state.description(py).is_none());
            assert!(state.query_metadata.is_none());
            assert!(state.statement_id.is_none());
        });
    }

    #[test]
    fn store_query_result_with_empty_schema_and_dml_affected_rows() {
        Python::initialize();
        Python::attach(|py| {
            let result = DatabricksQueryResult {
                statement_id: Some("stmt-dml".to_string()),
                num_dml_affected_rows: Some(3),
                disposition: "INLINE".to_string(),
                format: "JSON_ARRAY".to_string(),
                ..Default::default()
            };

            let mut state = CursorState::new();
            state
                .store_query_result(py, &result)
                .expect("store dml result");

            assert!(state.description(py).is_none());
            assert_eq!(state.rowcount(), 3);
            assert_eq!(state.statement_id.as_deref(), Some("stmt-dml"));
            assert!(state.query_metadata.is_some());
        });
    }

    #[test]
    fn cell_to_py_converts_all_variants_and_rows_to_dicts_preserves_order() {
        Python::initialize();
        Python::attach(|py| {
            assert!(
                cell_to_py(py, &DatabricksCellValue::Null)
                    .unwrap()
                    .bind(py)
                    .is_none()
            );
            let b = cell_to_py(py, &DatabricksCellValue::Bool(true)).unwrap();
            assert!(b.bind(py).is_instance_of::<PyBool>());
            assert!(b.bind(py).extract::<bool>().unwrap());
            assert_eq!(
                cell_to_py(py, &DatabricksCellValue::Int64(-42))
                    .unwrap()
                    .bind(py)
                    .extract::<i64>()
                    .unwrap(),
                -42
            );
            assert_eq!(
                cell_to_py(py, &DatabricksCellValue::Float64(3.25))
                    .unwrap()
                    .bind(py)
                    .extract::<f64>()
                    .unwrap(),
                3.25
            );
            assert_eq!(
                cell_to_py(py, &DatabricksCellValue::String("hi".to_string()))
                    .unwrap()
                    .bind(py)
                    .extract::<String>()
                    .unwrap(),
                "hi"
            );
            let raw = cell_to_py(py, &DatabricksCellValue::Bytes(vec![1, 2, 3])).unwrap();
            assert_eq!(
                raw.bind(py).cast::<PyBytes>().unwrap().as_bytes(),
                &[1, 2, 3]
            );
            assert_eq!(
                cell_to_py(py, &DatabricksCellValue::Json("{\"k\":1}".to_string()))
                    .unwrap()
                    .bind(py)
                    .extract::<String>()
                    .unwrap(),
                "{\"k\":1}"
            );

            let res = DatabricksQueryResult {
                columns: vec![
                    "z_col".to_string(),
                    "a_col".to_string(),
                    "m_col".to_string(),
                ],
                rows: vec![vec![
                    DatabricksCellValue::Int64(1),
                    DatabricksCellValue::String("two".to_string()),
                    DatabricksCellValue::Bool(false),
                ]],
                ..Default::default()
            };
            let dicts = rows_to_dicts(py, &res).expect("rows_to_dicts");
            assert_eq!(dicts.len(), 1);
            let keys: Vec<String> = dicts[0]
                .bind(py)
                .keys()
                .iter()
                .map(|k| k.extract::<String>().unwrap())
                .collect();
            assert_eq!(keys, vec!["z_col", "a_col", "m_col"]);
        });
    }

    #[test]
    fn resolve_params_json_and_sync_cursor_lifecycle() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("db exceptions");

            let (sql_out, params_out) =
                resolve_params_json(py, "SELECT 1", None, None).expect("none params");
            assert_eq!(sql_out, "SELECT 1");
            assert!(params_out.is_empty());

            let json_str =
                r#"[{"name":"p","type":"INT","value":"7"}]"#.into_pyobject(py).unwrap().into_any();
            let (_, parsed) =
                resolve_params_json(py, "SELECT :p", Some(&json_str), None).expect("json params");
            assert_eq!(parsed.len(), 1);
            assert_eq!(parsed[0].name.as_deref(), Some("p"));

            let raw_list = PyList::new(py, [1_i64]).unwrap().into_any();
            let missing_enc = resolve_params_json(py, "SELECT ?", Some(&raw_list), None)
                .expect_err("requires encoder");
            assert!(missing_enc.is_instance(py, types.interface.bind(py)));

            let encoder =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    let sql: String = args.get_item(0)?.extract()?;
                    Ok::<(String, Option<String>), PyErr>((
                        format!("{sql} /*enc*/"),
                        Some(r#"[{"value":"1","type":"INT"}]"#.to_string()),
                    ))
                })
                .unwrap()
                .into_any()
                .unbind();
            let (enc_sql, enc_params) =
                resolve_params_json(py, "SELECT ?", Some(&raw_list), Some(&encoder))
                    .expect("encoded params");
            assert_eq!(enc_sql, "SELECT ? /*enc*/");
            assert_eq!(enc_params.len(), 1);

            let cursor = Bound::new(
                py,
                SyncDatabricksCursor::new(dummy_client(), DatabricksQueryOptions::default(), None),
            )
            .expect("sync cursor");
            assert_eq!(cursor.get().rowcount(), -1);
            assert!(!cursor.get().closed());
            assert!(cursor.get().description(py).is_none());

            let empty_seq = PyList::empty(py).into_any();
            SyncDatabricksCursor::executemany(&cursor, "INSERT INTO t VALUES (?)", &empty_seq)
                .expect("empty executemany");
            assert_eq!(cursor.get().rowcount(), 0);

            cursor.get().close();
            cursor.get().close();
            assert!(cursor.get().closed());
            let fetch_err = cursor.get().fetchone(py).expect_err("closed fetchone");
            assert!(fetch_err.is_instance(py, types.interface.bind(py)));
        });
    }
}
