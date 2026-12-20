use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyString, PyTuple};
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, raw_status, spawn_blocking_completion,
    spawn_blocking_completion_with_cancel, spawn_rust_db_task_with_attr,
};
use vertebra_db::py_cursor::names_to_py_list;
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::DUCKDB_COMPLETION_DRAINER_ATTR;
use crate::cursor::{
    AsyncDuckDBCursor, JsonDecodeMode, SyncDuckDBCursor, cell_to_py, names_to_py_tuple,
    outcome_to_dicts, outcome_to_dml, outcome_to_rows, outcome_to_rows_list_names,
    outcome_to_structs, outcome_to_value,
};
use crate::errors::DuckDBClientError;
use crate::inner::{DuckDBInner, PointColumnMode, PointQueryResult, StatementOutcome};
use crate::values::{
    arrow_result_payload_to_py_cursor, extract_bound_params, extract_bulk_load_source,
    extract_parameter_sets, shm_payloads_to_py_list,
};
use crate::wire_encode::{encode_duck_rows, extract_raw_json_value};

fn extract_strict_int(obj: &Bound<'_, PyAny>) -> PyResult<i64> {
    if obj.is_instance_of::<PyBool>() {
        return Err(DuckDBClientError::InvalidInput(
            "DuckDB integer pool parameter must not be a bool".to_string(),
        )
        .into_py_err(obj.py()));
    }
    obj.extract::<i64>().map_err(|_| {
        DuckDBClientError::InvalidInput(
            "DuckDB integer pool parameter must be an integer".to_string(),
        )
        .into_py_err(obj.py())
    })
}

fn extract_optional_strict_int(obj: &Bound<'_, PyAny>) -> PyResult<Option<i64>> {
    if obj.is_none() {
        return Ok(None);
    }
    extract_strict_int(obj).map(Some)
}

fn encode_wire_query(query: WireQuery, outcome: StatementOutcome) -> WireResult {
    let columns = outcome.columns.as_deref().unwrap_or_default();
    let row_count = if columns.is_empty() {
        outcome.rowcount.max(0) as u64
    } else {
        outcome.rows.len() as u64
    };
    let (format, payload) = match query {
        WireQuery::Rows(format) => (
            format,
            encode_duck_rows(columns, &outcome.rows, &outcome.column_hints, format).map(Some),
        ),
        WireQuery::JsonValue => (
            WireOutputFormat::JsonBytes,
            extract_raw_json_value(outcome.rows, columns.len()),
        ),
    };
    WireResult {
        payload,
        format,
        row_count,
    }
}

fn point_outcome_to_dict(py: Python<'_>, outcome: PointQueryResult) -> PyResult<Py<PyAny>> {
    let Some(row) = outcome.row else {
        return Ok(py.None());
    };
    let dict = PyDict::new(py);
    for (idx, (name, value)) in outcome.columns.iter().zip(row.iter()).enumerate() {
        dict.set_item(
            PyString::intern(py, name.as_str()),
            cell_to_py(py, &outcome.column_hints, idx, value)?,
        )?;
    }
    Ok(dict.into_any().unbind())
}

fn point_outcome_to_row(
    py: Python<'_>,
    outcome: PointQueryResult,
    list_names: bool,
) -> PyResult<Py<PyAny>> {
    let names: Py<PyAny> = if list_names {
        names_to_py_list(py, &outcome.columns)?.into_any().unbind()
    } else {
        names_to_py_tuple(py, &outcome.columns)?.into_any().unbind()
    };
    let row = match outcome.row {
        Some(values) => {
            let cells = values
                .iter()
                .enumerate()
                .map(|(idx, value)| {
                    JsonDecodeMode::Decode.cell(py, &outcome.column_hints, idx, value)
                })
                .collect::<PyResult<Vec<_>>>()?;
            Some(PyTuple::new(py, cells)?)
        }
        None => None,
    };
    Ok((row, names).into_pyobject(py)?.into_any().unbind())
}

fn point_outcome_to_value(py: Python<'_>, outcome: PointQueryResult) -> PyResult<Py<PyAny>> {
    let rows = outcome.row.into_iter().collect();
    outcome_to_value(
        py,
        StatementOutcome {
            columns: Some(outcome.columns),
            column_hints: outcome.column_hints,
            rows,
            rowcount: -1,
        },
    )
}

macro_rules! impl_duckdb_client_pymethods {
    (
        $client:ident,
        $cursor:ident,
        $result:ty,
        { $($extra:tt)* }
    ) => {
        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                database = ":memory:",
                *,
                read_only = false,
                max_connections = 4,
                min_connections = 1,
                pool_recycle_seconds = None,
                max_memory_bytes = None,
                threads = None,
                temp_directory = None,
                parquet_metadata_cache = false,
                httpfs_connection_caching = false,
                enable_http_metadata_cache = false,
                config = None,
                extensions = None,
                init_statements = None,
                statement_cache_size = 256,
            ))]
            pub fn new(
                py: Python<'_>,
                database: &str,
                read_only: bool,
                #[pyo3(from_py_with = extract_strict_int)]
                max_connections: i64,
                #[pyo3(from_py_with = extract_strict_int)]
                min_connections: i64,
                #[pyo3(from_py_with = extract_optional_strict_int)]
                pool_recycle_seconds: Option<i64>,
                max_memory_bytes: Option<u64>,
                threads: Option<usize>,
                temp_directory: Option<String>,
                parquet_metadata_cache: bool,
                httpfs_connection_caching: bool,
                enable_http_metadata_cache: bool,
                config: Option<HashMap<String, String>>,
                extensions: Option<Vec<String>>,
                init_statements: Option<Vec<String>>,
                statement_cache_size: usize,
            ) -> PyResult<Self> {
                if max_connections < 1 {
                    return Err(DuckDBClientError::InvalidInput(
                        "DuckDB max_connections must be >= 1".to_string(),
                    )
                    .into_py_err(py));
                }
                if min_connections < 1 {
                    return Err(DuckDBClientError::InvalidInput(
                        "DuckDB min_connections must be >= 1".to_string(),
                    )
                    .into_py_err(py));
                }
                let max_connections = usize::try_from(max_connections).map_err(|_| {
                    DuckDBClientError::InvalidInput(
                        "DuckDB max_connections out of range".to_string(),
                    )
                    .into_py_err(py)
                })?;
                let min_connections = usize::try_from(min_connections).map_err(|_| {
                    DuckDBClientError::InvalidInput(
                        "DuckDB min_connections out of range".to_string(),
                    )
                    .into_py_err(py)
                })?;
                let pool_recycle_seconds = match pool_recycle_seconds {
                    None => None,
                    Some(secs) if secs < 1 => {
                        return Err(DuckDBClientError::InvalidInput(
                            "DuckDB pool_recycle_seconds must be >= 1".to_string(),
                        )
                        .into_py_err(py));
                    }
                    Some(secs) => Some(u64::try_from(secs).map_err(|_| {
                        DuckDBClientError::InvalidInput(
                            "DuckDB pool_recycle_seconds out of range".to_string(),
                        )
                        .into_py_err(py)
                    })?),
                };
                let db_str = database.to_string();
                let inner = py
                    .detach(move || {
                        DuckDBInner::open_with_pool_options(
                            &db_str,
                            read_only,
                            max_connections,
                            max_memory_bytes,
                            threads,
                            temp_directory,
                            parquet_metadata_cache,
                            httpfs_connection_caching,
                            enable_http_metadata_cache,
                            config,
                            extensions,
                            init_statements,
                            statement_cache_size,
                            min_connections,
                            pool_recycle_seconds,
                        )
                    })
                    .map_err(|e| e.into_py_err(py))?;
                Ok(Self { inner })
            }

            #[getter]
            pub fn database(&self) -> &str {
                &self.inner.database
            }

            #[getter]
            pub fn read_only(&self) -> bool {
                self.inner.read_only
            }

            #[getter]
            pub fn is_in_memory(&self) -> bool {
                self.inner.is_in_memory
            }

            #[getter]
            pub fn max_connections(&self) -> usize {
                self.inner.max_connections
            }

            #[getter]
            pub fn min_connections(&self) -> usize {
                self.inner.min_connections
            }

            #[getter]
            pub fn pool_recycle_seconds(&self) -> Option<u64> {
                self.inner.pool_recycle_seconds
            }

            #[getter]
            pub fn open_connections(&self) -> usize {
                self.inner.open_connections()
            }

            #[getter]
            pub fn statement_cache_size(&self) -> usize {
                self.inner.statement_cache_size
            }

            #[getter]
            pub fn in_transaction(&self) -> bool {
                self.inner.in_transaction.load(Ordering::Acquire)
            }

            #[getter]
            pub fn closed(&self) -> bool {
                self.inner.closed.load(Ordering::Acquire)
            }

            #[getter]
            pub fn bootstrap_statements(&self) -> Vec<String> {
                self.inner.bootstrap_statements.clone()
            }

            pub fn interrupt(&self) {
                self.inner.interrupt_all();
            }

            pub fn cancel(&self) {
                self.inner.interrupt_all();
            }

            #[pyo3(signature = (*, lazy_begin = false))]
            pub fn cursor(&self, lazy_begin: bool) -> $cursor {
                $cursor::new(Arc::clone(&self.inner), lazy_begin)
            }

            pub fn __repr__(&self) -> String {
                format!(
                    "{}(database={:?}, read_only={}, max_connections={}, in_transaction={}, closed={})",
                    stringify!($client),
                    self.inner.database,
                    self.inner.read_only,
                    self.inner.max_connections,
                    self.in_transaction(),
                    self.closed()
                )
            }

            #[pyo3(signature = (sql, params=None, *, status=200))]
            pub fn fetch_json_bytes<'py>(
                &self,
                py: Python<'py>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
            ) -> PyResult<$result> {
                self.fetch_wire(py, sql, params, WireQuery::Rows(WireOutputFormat::JsonBytes), raw_status(status)?)
            }

            #[pyo3(signature = (sql, params=None, *, status=200))]
            pub fn fetch_msgpack_bytes<'py>(
                &self,
                py: Python<'py>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
            ) -> PyResult<$result> {
                self.fetch_wire(py, sql, params, WireQuery::Rows(WireOutputFormat::MsgPackBytes), raw_status(status)?)
            }

            #[pyo3(signature = (sql, params=None, *, status=200))]
            pub fn fetch_raw_json_value<'py>(
                &self,
                py: Python<'py>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
            ) -> PyResult<$result> {
                self.fetch_wire(py, sql, params, WireQuery::JsonValue, raw_status(status)?)
            }

            $($extra)*
        }
    };
}

/// Native synchronous DuckDB 2.0 client executed on the calling thread.
#[pyclass(frozen, immutable_type, weakref)]
pub struct SyncDuckDBClient {
    inner: Arc<DuckDBInner>,
}

impl SyncDuckDBClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        query: WireQuery,
        status: u16,
    ) -> PyResult<Py<PyAny>> {
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let cancel_flag = self.inner.register_cancel_flag();
        let encoded = py
            .detach(move || {
                self.inner
                    .run_statement(sql.to_owned(), bound, &cancel_flag)
                    .map(|outcome| encode_wire_query(query, outcome))
            })
            .map_err(|e| e.into_py_err(py))?;
        encoded.into_response(py, status)
    }

    fn run_once(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<StatementOutcome> {
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let sql_owned = sql.to_string();
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.run_statement(sql_owned, bound, &cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    fn run_point_once(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        column_mode: PointColumnMode,
    ) -> PyResult<PointQueryResult> {
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let sql_owned = sql.to_string();
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.run_point_statement(sql_owned, bound, &cancel_flag, column_mode))
            .map_err(|e| e.into_py_err(py))
    }
}

impl_duckdb_client_pymethods!(SyncDuckDBClient, SyncDuckDBCursor, Py<PyAny>, {
    #[pyo3(signature = (sql, parameters=None))]
    pub fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i64> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let sql_owned = sql.to_string();
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.execute_sql(sql_owned, bound, &cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        let bound_sets = extract_parameter_sets(parameter_sets).map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let sql_owned = sql.to_string();
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.execute_many_sql(sql_owned, bound_sets, &cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    #[pyo3(signature = (sql, parameters=None, *, batch_size=65536, threshold_rows=0))]
    pub fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
        threshold_rows: usize,
    ) -> PyResult<Py<PyAny>> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let sql_owned = sql.to_string();
        let cancel_flag = inner.register_cancel_flag();
        let payload = py
            .detach(move || {
                inner.query_arrow_payload(
                    sql_owned,
                    bound,
                    batch_size,
                    threshold_rows,
                    &cancel_flag,
                )
            })
            .map_err(|e| e.into_py_err(py))?;
        arrow_result_payload_to_py_cursor(py, payload)
    }

    #[pyo3(signature = (sql, parameters=None, *, batch_size=65536))]
    pub fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Py<PyAny>> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let sql_owned = sql.to_string();
        let cancel_flag = inner.register_cancel_flag();
        let payloads = py
            .detach(move || {
                inner.stream_arrow_shm_batches(sql_owned, bound, batch_size, &cancel_flag)
            })
            .map_err(|e| e.into_py_err(py))?;
        shm_payloads_to_py_list(py, payloads)
    }

    #[pyo3(signature = (table, source, *, columns=None, create_if_missing=true))]
    pub fn load_from_arrow(
        &self,
        py: Python<'_>,
        table: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
        create_if_missing: bool,
    ) -> PyResult<i64> {
        let load_source = extract_bulk_load_source(py, source, columns.as_deref())
            .map_err(|e| e.into_py_err(py))?;
        let inner = Arc::clone(&self.inner);
        let table_owned = table.to_string();
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || {
            inner.load_arrow_bulk(
                table_owned,
                load_source,
                columns,
                create_if_missing,
                &cancel_flag,
            )
        })
        .map_err(|e| e.into_py_err(py))
    }

    pub fn begin(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.begin_tx(&cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.commit_tx(&cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.rollback_tx(&cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let name_owned = name.to_string();
        py.detach(move || inner.savepoint_tx(&name_owned))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn rollback_to_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let name_owned = name.to_string();
        let cancel_flag = inner.register_cancel_flag();
        py.detach(move || inner.rollback_to_savepoint_tx(&name_owned, &cancel_flag))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn release_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        let name_owned = name.to_string();
        py.detach(move || inner.release_savepoint_tx(&name_owned))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn close(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.close_all());
    }

    pub fn to_async(&self) -> AsyncDuckDBClient {
        AsyncDuckDBClient {
            inner: Arc::clone(&self.inner),
        }
    }

    #[pyo3(signature = (sql, params=None, *, json_decode_mode="decode", list_names=false))]
    pub fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        json_decode_mode: &str,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        let mode = JsonDecodeMode::parse(json_decode_mode)?;
        let outcome = self.run_once(py, sql, params)?;
        if list_names {
            let (rows, names) = outcome_to_rows_list_names(py, outcome, mode)?;
            return Ok((rows, names).into_pyobject(py)?.into_any().unbind());
        }
        let (rows, names) = outcome_to_rows(py, outcome, mode)?;
        Ok((rows, names).into_pyobject(py)?.into_any().unbind())
    }

    #[pyo3(signature = (sql, params, schema_type, *, json_decode_mode="decode", return_raw_on_mismatch=false))]
    pub fn fetch_structs<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        schema_type: &Bound<'py, PyAny>,
        json_decode_mode: &str,
        return_raw_on_mismatch: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mode = JsonDecodeMode::parse(json_decode_mode)?;
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_structs(py, outcome, schema_type, mode, return_raw_on_mismatch)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_dicts<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_dicts(py, outcome)
    }

    #[pyo3(signature = (sql, params = None))]
    pub fn fetch_point_dict(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let outcome = self.run_point_once(py, sql, params, PointColumnMode::OnHit)?;
        point_outcome_to_dict(py, outcome)
    }

    #[pyo3(signature = (sql, params = None, *, list_names = false))]
    pub fn fetch_point_row<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        let outcome = self.run_point_once(py, sql, params, PointColumnMode::Always)?;
        point_outcome_to_row(py, outcome, list_names)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let outcome = self.run_point_once(py, sql, params, PointColumnMode::None)?;
        point_outcome_to_value(py, outcome)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(i64, Option<i64>)> {
        let outcome = self.run_once(py, sql, params)?;
        Ok(outcome_to_dml(&outcome))
    }

    pub fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc_val=None, _exc_tb=None))]
    pub fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) {
        self.close(py);
    }
});

/// Native asynchronous DuckDB 2.0 client bridged via [`AsyncCompletionQueue`] + [`Notifier`].
#[pyclass(frozen, immutable_type, weakref)]
pub struct AsyncDuckDBClient {
    inner: Arc<DuckDBInner>,
}

impl AsyncDuckDBClient {
    fn fetch_wire<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        query: WireQuery,
        status: u16,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let sql = sql.to_owned();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| {
                inner
                    .run_statement(sql, bound, &cancel_flag)
                    .map(|outcome| encode_wire_query(query, outcome))
            },
            move |py, encoded| encoded.into_response(py, status),
        )
    }

    fn spawn_cancellable<'py, T, W, M>(
        &self,
        py: Python<'py>,
        work: W,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        T: Send + 'static,
        W: FnOnce(Arc<DuckDBInner>, Arc<AtomicBool>) -> Result<T, DuckDBClientError>
            + Send
            + 'static,
        M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let cancel_flag = inner.register_cancel_flag();
        let cancel_inner = Arc::clone(&inner);
        let cancel = Arc::clone(&cancel_flag);
        spawn_blocking_completion_with_cancel(
            py,
            move || work(inner, cancel_flag),
            map_ok,
            |py, err| err.into_py_err(py),
            move || cancel_inner.interrupt_matching(&cancel),
            DUCKDB_COMPLETION_DRAINER_ATTR,
        )
    }

    fn spawn_blocking_op<T, W, M>(
        &self,
        py: Python<'_>,
        work: W,
        map_ok: M,
    ) -> PyResult<TaskAwaitable>
    where
        T: Send + 'static,
        W: FnOnce(Arc<DuckDBInner>) -> Result<T, DuckDBClientError> + Send + 'static,
        M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        spawn_blocking_completion(
            py,
            move || work(inner),
            map_ok,
            |py, err| err.into_py_err(py),
            DUCKDB_COMPLETION_DRAINER_ATTR,
        )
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
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| inner.run_statement(sql_owned, bound, &cancel_flag),
            map_ok,
        )
    }

    fn spawn_point_call<'py, M>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        column_mode: PointColumnMode,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        M: FnOnce(Python<'_>, PointQueryResult) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| {
                inner.run_point_statement(sql_owned, bound, &cancel_flag, column_mode)
            },
            map_ok,
        )
    }
}

type AsyncWire<'py> = Bound<'py, TaskAwaitable>;

impl_duckdb_client_pymethods!(AsyncDuckDBClient, AsyncDuckDBCursor, AsyncWire<'py>, {
    #[pyo3(signature = (sql, parameters=None))]
    pub fn execute<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| inner.execute_sql(sql_owned, bound, &cancel_flag),
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
    }

    pub fn execute_many<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound_sets = extract_parameter_sets(parameter_sets).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| inner.execute_many_sql(sql_owned, bound_sets, &cancel_flag),
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
    }

    #[pyo3(signature = (sql, parameters=None, *, batch_size=65536, threshold_rows=0))]
    pub fn select_to_arrow<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
        threshold_rows: usize,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| {
                inner.query_arrow_payload(
                    sql_owned,
                    bound,
                    batch_size,
                    threshold_rows,
                    &cancel_flag,
                )
            },
            arrow_result_payload_to_py_cursor,
        )
    }

    #[pyo3(signature = (sql, parameters=None, *, batch_size=65536))]
    pub fn stream_arrow_batches<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| {
                inner.stream_arrow_shm_batches(sql_owned, bound, batch_size, &cancel_flag)
            },
            shm_payloads_to_py_list,
        )
    }

    #[pyo3(signature = (table, source, *, columns=None, create_if_missing=true))]
    pub fn load_from_arrow<'py>(
        &self,
        py: Python<'py>,
        table: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
        create_if_missing: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let load_source = extract_bulk_load_source(py, source, columns.as_deref())
            .map_err(|e| e.into_py_err(py))?;
        let table_owned = table.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| {
                inner.load_arrow_bulk(
                    table_owned,
                    load_source,
                    columns,
                    create_if_missing,
                    &cancel_flag,
                )
            },
            |py, rows| Ok(rows.into_pyobject(py)?.into_any().unbind()),
        )
    }

    pub fn begin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cancellable(
            py,
            |inner, cancel_flag| inner.begin_tx(&cancel_flag),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cancellable(
            py,
            |inner, cancel_flag| inner.commit_tx(&cancel_flag),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn rollback<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_cancellable(
            py,
            |inner, cancel_flag| inner.rollback_tx(&cancel_flag),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn savepoint(&self, py: Python<'_>, name: &str) -> PyResult<TaskAwaitable> {
        let name_owned = name.to_string();
        self.spawn_blocking_op(
            py,
            move |inner| inner.savepoint_tx(&name_owned),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn rollback_to_savepoint<'py>(
        &self,
        py: Python<'py>,
        name: &str,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let name_owned = name.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| inner.rollback_to_savepoint_tx(&name_owned, &cancel_flag),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn release_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<TaskAwaitable> {
        let name_owned = name.to_string();
        self.spawn_blocking_op(
            py,
            move |inner| inner.release_savepoint_tx(&name_owned),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.spawn_blocking_op(
            py,
            |inner| {
                inner.close_all();
                Ok(())
            },
            |py, ()| Ok(py.None()),
        )
    }

    pub fn to_sync(&self) -> SyncDuckDBClient {
        SyncDuckDBClient {
            inner: Arc::clone(&self.inner),
        }
    }

    #[pyo3(signature = (sql, params=None, *, json_decode_mode="decode", list_names=false))]
    pub fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        json_decode_mode: &str,
        list_names: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let mode = JsonDecodeMode::parse(json_decode_mode)?;
        self.spawn_single_call(py, sql, params, move |py, outcome| {
            if list_names {
                let (rows, names) = outcome_to_rows_list_names(py, outcome, mode)?;
                return Ok((rows, names).into_pyobject(py)?.into_any().unbind());
            }
            let (rows, names) = outcome_to_rows(py, outcome, mode)?;
            Ok((rows, names).into_pyobject(py)?.into_any().unbind())
        })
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
        let mode = JsonDecodeMode::parse(json_decode_mode)?;
        self.spawn_single_call(py, sql, params, move |py, outcome| {
            Ok(outcome_to_structs(
                py,
                outcome,
                schema_type.bind(py),
                mode,
                return_raw_on_mismatch,
            )?
            .unbind())
        })
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_dicts<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dicts(py, outcome)?.into_any().unbind())
        })
    }

    #[pyo3(signature = (sql, params = None))]
    pub fn fetch_point_dict<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_point_call(
            py,
            sql,
            params,
            PointColumnMode::OnHit,
            point_outcome_to_dict,
        )
    }

    #[pyo3(signature = (sql, params = None, *, list_names = false))]
    pub fn fetch_point_row<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        list_names: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_point_call(
            py,
            sql,
            params,
            PointColumnMode::Always,
            move |py, outcome| point_outcome_to_row(py, outcome, list_names),
        )
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_value<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_point_call(
            py,
            sql,
            params,
            PointColumnMode::None,
            point_outcome_to_value,
        )
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute_dml<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dml(&outcome)
                .into_pyobject(py)?
                .into_any()
                .unbind())
        })
    }

    pub fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<TaskAwaitable> {
        spawn_rust_db_task_with_attr(
            py,
            async move { Ok::<Py<Self>, DuckDBClientError>(slf) },
            |_, obj| Ok(obj.into_any()),
            |py, err| err.into_py_err(py),
            DUCKDB_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (_exc_type=None, _exc_val=None, _exc_tb=None))]
    pub fn __aexit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        self.close(py)
    }
});
