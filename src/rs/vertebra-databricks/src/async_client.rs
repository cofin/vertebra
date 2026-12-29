//! Asynchronous PyO3 client (`AsyncDatabricksClient`) backed by `DatabricksClient`.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyList;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_cursor, db_runtime_handle, raw_status,
    spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::wire_encode::WireQuery;

use crate::DATABRICKS_COMPLETION_DRAINER_ATTR;
use crate::async_cursor::AsyncDatabricksCursor;
use crate::client::DatabricksClient;
use crate::codec::DatabricksQueryOptions;
use crate::cursor::{query_result_to_py, rows_to_dicts, rows_to_tuples};
use crate::errors::{DatabricksError, databricks_error_to_py};
use crate::sync_client::{
    build_query_options, encode_databricks_wire, extract_dml_outcome, extract_first_value,
    impl_databricks_client_pymethods,
};

fn spawn_cancel_active(client: Arc<DatabricksClient>) -> impl FnOnce() + Send + 'static {
    move || {
        db_runtime_handle().spawn(async move {
            let _ = client.cancel_active(None).await;
        });
    }
}

/// Asynchronous pure-Rust Databricks SQL client over REST v2.0 and HiveServer2 Thrift.
#[pyclass(
    name = "AsyncDatabricksClient",
    frozen,
    immutable_type,
    module = "vertebra.db.adapters.databricks._native"
)]
pub struct AsyncDatabricksClient {
    inner: Arc<DatabricksClient>,
}

impl AsyncDatabricksClient {
    fn run_statement(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
        map_ok: impl FnOnce(Python<'_>, crate::codec::DatabricksQueryResult) -> PyResult<Py<PyAny>>
        + Send
        + 'static,
    ) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.execute_statement(&sql, &opts).await },
            map_ok,
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_query(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| query_result_to_py(py, &result))
    }

    fn run_query_arrow(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.execute_arrow_shm(&sql, &opts).await },
            |py, outcome| {
                construct_py_arrow_cursor(
                    py,
                    &outcome.shm_name,
                    outcome.byte_len,
                    outcome.row_count,
                    outcome.region,
                )
            },
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_fetch_rows(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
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
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| {
            let dicts = rows_to_dicts(py, &result)?;
            Ok(PyList::new(py, dicts)?.into_any().unbind())
        })
    }

    fn run_fetch_value(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| extract_first_value(py, &result))
    }

    fn run_execute_dml(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<TaskAwaitable>> {
        self.run_statement(py, sql, opts, |py, result| extract_dml_outcome(py, &result))
    }

    fn run_cancel(
        &self,
        py: Python<'_>,
        statement_id: Option<String>,
    ) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.cancel_active(statement_id.as_deref()).await },
            |py, ()| Ok(py.None()),
            databricks_error_to_py,
            || {},
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn run_close(&self, py: Python<'_>) -> PyResult<Py<TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        let ok_lease = Arc::clone(&self.inner);
        let err_lease = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.close_async().await },
            move |py, ()| {
                ok_lease.release_lease(py);
                Ok(py.None())
            },
            move |py, err| {
                err_lease.release_lease(py);
                databricks_error_to_py(py, err)
            },
            || {},
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<TaskAwaitable>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| databricks_error_to_py(py, e))?;
        let opts = build_query_options(
            py,
            parameters_json,
            catalog,
            schema,
            None,
            query_timeout_ms,
            None,
            None,
            None,
        )?;
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                let result = client.execute_statement(&sql, &opts).await?;
                Ok::<WireResult, DatabricksError>(encode_databricks_wire(&result, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
        .map(Bound::unbind)
    }
}

impl_databricks_client_pymethods!(
    AsyncDatabricksClient,
    cursor = AsyncDatabricksCursor,
    any_ret = Py<TaskAwaitable>,
    list_ret = Py<TaskAwaitable>,
    unit_ret = Py<TaskAwaitable>
);

/// Register `AsyncDatabricksClient` on `vertebra.db.adapters.databricks._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncDatabricksClient>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyDict, PyTuple};
    use vertebra_db::py_errors::resolve_db_exceptions;

    use super::AsyncDatabricksClient;

    #[test]
    fn async_client_properties_token_rule_cursor_and_close_lease() {
        Python::initialize();
        let released = Arc::new(AtomicUsize::new(0));
        let released_cb = Arc::clone(&released);

        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("db exceptions");
            let err = AsyncDatabricksClient::new(
                py,
                "https://adb-12345.azuredatabricks.net".to_string(),
                "/sql/1.0/warehouses/wh-1",
                None,
                None,
                None,
                None,
                None,
                "auto",
                30,
                None,
                "external_links",
                None,
                None,
                None,
                None,
                "compatible",
            )
            .err()
            .expect("missing token must fail");
            assert!(err.is_instance(py, types.interface.bind(py)));

            let client = AsyncDatabricksClient::new(
                py,
                "https://adb-12345.azuredatabricks.net".to_string(),
                "/sql/1.0/warehouses/wh-1",
                Some("static-tok".to_string()),
                None,
                None,
                None,
                None,
                "auto",
                30,
                None,
                "external_links",
                None,
                None,
                None,
                None,
                "compatible",
            )
            .expect("async client");
            assert_eq!(client.host(), "https://adb-12345.azuredatabricks.net");
            assert_eq!(client.http_path(), "/sql/1.0/warehouses/wh-1");
            assert_eq!(client.warehouse_id(), Some("wh-1"));
            assert_eq!(client.protocol(), "rest");
            assert!(!client.closed());

            let cb = PyCFunction::new_closure(py, None, None, move |_a: &Bound<'_, PyTuple>, _| {
                released_cb.fetch_add(1, Ordering::SeqCst);
                Ok::<(), PyErr>(())
            })
            .unwrap()
            .into_any();
            client.attach_lease(py, &cb).expect("attach_lease");
            let _cur = client
                .cursor(py, None, None, None, None, None, None, false)
                .expect("cursor");

            let py_client = Bound::new(py, client).expect("bound client");
            let globals = PyDict::new(py);
            globals.set_item("client", &py_client).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    await client.close()\n",
                "    await client.close()\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            assert!(py_client.get().closed());
        });

        assert_eq!(released.load(Ordering::SeqCst), 1);
    }
}
