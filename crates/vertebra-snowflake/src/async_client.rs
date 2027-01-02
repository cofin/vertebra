//! Asynchronous PyO3 client (`AsyncSnowflakeClient`) backed by `SnowflakeClient`.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyList;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_delivery, db_runtime_handle, raw_status,
    spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::wire_encode::WireQuery;

use crate::SNOWFLAKE_COMPLETION_DRAINER_ATTR;
use crate::async_cursor::AsyncSnowflakeCursor;
use crate::client::{DEFAULT_ARROW_SHM_THRESHOLD_ROWS, RequestCancelContext, SnowflakeClient};
use crate::codec::{SnowflakeQueryOptions, SnowflakeQueryResult};
use crate::cursor::{query_result_to_py, rows_to_dicts, rows_to_tuples};
use crate::errors::{SnowflakeError, snowflake_error_to_py};
use crate::sync_client::{
    build_query_options, encode_snowflake_wire, extract_dml_outcome, extract_first_value,
    impl_snowflake_client_pymethods,
};

pub(crate) fn spawn_cancel_request(
    client: Arc<SnowflakeClient>,
    cancel_ctx: Arc<RequestCancelContext>,
) -> impl FnOnce() + Send + 'static {
    move || {
        cancel_ctx.trigger();
        db_runtime_handle().spawn(async move {
            if let Some(handle) = cancel_ctx.statement_handle() {
                let _ = client.cancel_statement(Some(&handle)).await;
            }
        });
    }
}

/// Asynchronous pure-Rust Snowflake SQL REST API v2 client.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncSnowflakeClient",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "AsyncSnowflakeClient",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type
    )
)]
pub struct AsyncSnowflakeClient {
    inner: Arc<SnowflakeClient>,
}

impl AsyncSnowflakeClient {
    fn run_statement(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
        map_ok: impl FnOnce(Python<'_>, SnowflakeQueryResult) -> PyResult<Py<PyAny>> + Send + 'static,
    ) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        let cancel_ctx = Arc::new(RequestCancelContext::new());
        let fut_cancel = Arc::clone(&cancel_ctx);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                client
                    .execute_statement_with_cancel(&sql, &opts, Some(fut_cancel))
                    .await
            },
            map_ok,
            snowflake_error_to_py,
            spawn_cancel_request(cancel_client, cancel_ctx),
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_query(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| query_result_to_py(py, &result))
    }

    fn run_query_arrow(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        let threshold = opts
            .threshold_rows
            .unwrap_or(DEFAULT_ARROW_SHM_THRESHOLD_ROWS);
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        let cancel_ctx = Arc::new(RequestCancelContext::new());
        let fut_cancel = Arc::clone(&cancel_ctx);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                client
                    .select_to_arrow_with_cancel(&sql, &opts, threshold, Some(fut_cancel))
                    .await
            },
            construct_py_arrow_delivery,
            snowflake_error_to_py,
            spawn_cancel_request(cancel_client, cancel_ctx),
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_fetch_rows(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| {
            let tuples = rows_to_tuples(py, &result)?;
            Ok(PyList::new(py, tuples)?.into_any().unbind())
        })
    }

    fn run_fetch_dicts(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| {
            Ok(rows_to_dicts(py, &result)?.into_any().unbind())
        })
    }

    fn run_fetch_value(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| extract_first_value(py, &result))
    }

    fn run_execute_dml(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| extract_dml_outcome(py, &result))
    }

    fn run_ping(&self, py: Python<'_>) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        let cancel_ctx = Arc::new(RequestCancelContext::new());
        let fut_cancel = Arc::clone(&cancel_ctx);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.ping_with_cancel(Some(fut_cancel)).await },
            |py, ok| Ok(ok.into_pyobject(py)?.to_owned().into_any().unbind()),
            snowflake_error_to_py,
            spawn_cancel_request(cancel_client, cancel_ctx),
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_cancel(
        &self,
        py: Python<'_>,
        statement_handle: Option<String>,
    ) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.cancel_statement(statement_handle.as_deref()).await },
            |py, ()| Ok(py.None()),
            snowflake_error_to_py,
            || {},
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_close(&self, py: Python<'_>) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        let ok_lease = Arc::clone(&self.inner);
        let err_lease = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.close().await },
            move |py, ()| {
                ok_lease.release_lease(py);
                Ok(py.None())
            },
            move |py, err| {
                err_lease.release_lease(py);
                snowflake_error_to_py(py, err)
            },
            || {},
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: String,
        parameters_json: Option<&str>,
        warehouse: Option<String>,
        role: Option<String>,
        database: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<TaskAwaitable>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| snowflake_error_to_py(py, e))?;
        let opts = build_query_options(
            py,
            parameters_json,
            warehouse,
            role,
            database,
            schema,
            None,
            query_timeout_ms,
            None,
        )?;
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        let cancel_ctx = Arc::new(RequestCancelContext::new());
        let fut_cancel = Arc::clone(&cancel_ctx);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                let result = client
                    .execute_statement_with_cancel(&sql, &opts, Some(fut_cancel))
                    .await?;
                Ok::<WireResult, SnowflakeError>(encode_snowflake_wire(&result, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            snowflake_error_to_py,
            spawn_cancel_request(cancel_client, cancel_ctx),
            SNOWFLAKE_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }
}

impl_snowflake_client_pymethods!(
    AsyncSnowflakeClient,
    cursor = AsyncSnowflakeCursor,
    any_ret = Py<TaskAwaitable>,
    list_ret = Py<TaskAwaitable>,
    bool_ret = Py<TaskAwaitable>,
    unit_ret = Py<TaskAwaitable>
);

/// Register `AsyncSnowflakeClient` on `vertebra.db.adapters.snowflake._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncSnowflakeClient>()?;
    Ok(())
}
