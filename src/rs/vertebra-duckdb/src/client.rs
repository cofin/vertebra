use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};
use vertebra_db::py_async::{TaskAwaitable, spawn_rust_db_task_with_attr};

use crate::DUCKDB_COMPLETION_DRAINER_ATTR;
use crate::cursor::{
    AsyncDuckDBCursor, SyncDuckDBCursor, outcome_to_dicts, outcome_to_dml, outcome_to_rows,
    outcome_to_value,
};
use crate::errors::DuckDBClientError;
use crate::inner::{CancelOnDropGuard, DuckDBInner, StatementOutcome};
use crate::values::{
    arrow_result_payload_to_py_cursor, extract_bound_params, extract_bulk_load_source,
    extract_parameter_sets, shm_payloads_to_py_list,
};

macro_rules! impl_duckdb_client_pymethods {
    (
        $client:ident,
        $name:literal,
        $cursor:ident,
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
                max_memory_bytes = None,
                threads = None,
                temp_directory = None,
                parquet_metadata_cache = true,
                httpfs_connection_caching = true,
                enable_http_metadata_cache = true,
                config = None,
                extensions = None,
                init_statements = None,
            ))]
            #[allow(clippy::too_many_arguments)]
            pub fn new(
                py: Python<'_>,
                database: &str,
                read_only: bool,
                max_connections: usize,
                max_memory_bytes: Option<u64>,
                threads: Option<usize>,
                temp_directory: Option<String>,
                parquet_metadata_cache: bool,
                httpfs_connection_caching: bool,
                enable_http_metadata_cache: bool,
                config: Option<HashMap<String, String>>,
                extensions: Option<Vec<String>>,
                init_statements: Option<Vec<String>>,
            ) -> PyResult<Self> {
                let db_str = database.to_string();
                let inner = py
                    .detach(move || {
                        DuckDBInner::open(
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
                    $name,
                    self.inner.database,
                    self.inner.read_only,
                    self.inner.max_connections,
                    self.in_transaction(),
                    self.closed()
                )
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
}

impl_duckdb_client_pymethods!(SyncDuckDBClient, "SyncDuckDBClient", SyncDuckDBCursor, {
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

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<(Bound<'py, PyList>, Bound<'py, PyTuple>)> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_rows(py, outcome)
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

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_value(py, outcome)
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
    fn spawn_cancellable<T, W, M>(
        &self,
        py: Python<'_>,
        work: W,
        map_ok: M,
    ) -> PyResult<TaskAwaitable>
    where
        T: Send + 'static,
        W: FnOnce(Arc<DuckDBInner>, Arc<AtomicBool>) -> Result<T, DuckDBClientError>
            + Send
            + 'static,
        M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let cancel_flag = inner.register_cancel_flag();
        let mut drop_guard = CancelOnDropGuard::new(Arc::clone(&inner), Arc::clone(&cancel_flag));
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let res = tokio::task::spawn_blocking(move || work(inner, cancel_flag))
                    .await
                    .map_err(|e| DuckDBClientError::Operational(e.to_string()))?;
                drop_guard.mark_completed();
                res
            },
            map_ok,
            |py, err| err.into_py_err(py),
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
        spawn_rust_db_task_with_attr(
            py,
            async move {
                tokio::task::spawn_blocking(move || work(inner))
                    .await
                    .map_err(|e| DuckDBClientError::Operational(e.to_string()))?
            },
            map_ok,
            |py, err| err.into_py_err(py),
            DUCKDB_COMPLETION_DRAINER_ATTR,
        )
    }

    fn spawn_single_call<M>(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        map_ok: M,
    ) -> PyResult<TaskAwaitable>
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
}

impl_duckdb_client_pymethods!(AsyncDuckDBClient, "AsyncDuckDBClient", AsyncDuckDBCursor, {
    #[pyo3(signature = (sql, parameters=None))]
    pub fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let bound = extract_bound_params(parameters).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| inner.execute_sql(sql_owned, bound, &cancel_flag),
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
    }

    pub fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        let bound_sets = extract_parameter_sets(parameter_sets).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        self.spawn_cancellable(
            py,
            move |inner, cancel_flag| inner.execute_many_sql(sql_owned, bound_sets, &cancel_flag),
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
        )
    }

    #[pyo3(signature = (sql, parameters=None, *, batch_size=65536, threshold_rows=0))]
    pub fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
        threshold_rows: usize,
    ) -> PyResult<TaskAwaitable> {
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
    pub fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<TaskAwaitable> {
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
    pub fn load_from_arrow(
        &self,
        py: Python<'_>,
        table: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
        create_if_missing: bool,
    ) -> PyResult<TaskAwaitable> {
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

    pub fn begin(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.spawn_cancellable(
            py,
            |inner, cancel_flag| inner.begin_tx(&cancel_flag),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn commit(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.spawn_cancellable(
            py,
            |inner, cancel_flag| inner.commit_tx(&cancel_flag),
            |py, ()| Ok(py.None()),
        )
    }

    pub fn rollback(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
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

    pub fn rollback_to_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<TaskAwaitable> {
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
        let inner = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let _ = tokio::task::spawn_blocking(move || inner.close_all()).await;
                Ok::<(), DuckDBClientError>(())
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            DUCKDB_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn to_sync(&self) -> SyncDuckDBClient {
        SyncDuckDBClient {
            inner: Arc::clone(&self.inner),
        }
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            let (rows, names) = outcome_to_rows(py, outcome)?;
            Ok((rows, names).into_pyobject(py)?.into_any().unbind())
        })
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dicts(py, outcome)?.into_any().unbind())
        })
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        self.spawn_single_call(py, sql, params, outcome_to_value)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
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
