//! Asynchronous PyO3 client (`AsyncDatabricksClient`) backed by `DatabricksClient`.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyList;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_cursor, db_runtime_handle, raw_status,
    spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::DATABRICKS_COMPLETION_DRAINER_ATTR;
use crate::async_cursor::AsyncDatabricksCursor;
use crate::client::DatabricksClient;
use crate::cursor::{query_result_to_py, rows_to_dicts, rows_to_tuples};
use crate::errors::{DatabricksError, databricks_error_to_py};
use crate::sync_client::{
    ClientArgs, attach_client_lease, build_client, build_cursor_options, build_query_options,
    encode_databricks_wire, extract_dml_outcome, extract_first_value,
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
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors Databricks PyO3 keyword-argument surface"
    )]
    fn fetch_wire<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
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
    }
}

#[pymethods]
impl AsyncDatabricksClient {
    #[new]
    #[pyo3(signature = (
        host,
        http_path="",
        *,
        token=None,
        token_provider=None,
        warehouse_id=None,
        catalog=None,
        schema=None,
        protocol="auto",
        wait_timeout_secs=30,
        query_timeout_ms=None,
        disposition="external_links",
        ca_pem=None,
        user_agent=None,
        client_cert_pem=None,
        client_key_pem=None,
        tls_profile="compatible"
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "matches the documented AsyncDatabricksClient constructor in _databricks.pyi"
    )]
    fn new(
        py: Python<'_>,
        host: String,
        http_path: &str,
        token: Option<String>,
        token_provider: Option<&Bound<'_, PyAny>>,
        warehouse_id: Option<String>,
        catalog: Option<String>,
        schema: Option<String>,
        protocol: &str,
        wait_timeout_secs: u64,
        query_timeout_ms: Option<u64>,
        disposition: &str,
        ca_pem: Option<&Bound<'_, PyAny>>,
        user_agent: Option<String>,
        client_cert_pem: Option<&Bound<'_, PyAny>>,
        client_key_pem: Option<&Bound<'_, PyAny>>,
        tls_profile: &str,
    ) -> PyResult<Self> {
        let inner = build_client(
            py,
            ClientArgs {
                host,
                http_path: http_path.to_string(),
                token,
                token_provider,
                warehouse_id,
                catalog,
                schema,
                protocol: protocol.to_string(),
                wait_timeout_secs,
                query_timeout_ms,
                disposition: disposition.to_string(),
                ca_pem,
                user_agent,
                client_cert_pem,
                client_key_pem,
                tls_profile: tls_profile.to_string(),
            },
        )?;
        Ok(Self { inner })
    }

    #[getter]
    fn host(&self) -> &str {
        self.inner.host()
    }

    #[getter]
    fn http_path(&self) -> &str {
        self.inner.http_path()
    }

    #[getter]
    fn warehouse_id(&self) -> Option<&str> {
        self.inner.warehouse_id()
    }

    #[getter]
    fn protocol(&self) -> &'static str {
        self.inner.protocol_name()
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        wait_timeout_secs=None,
        query_timeout_ms=None,
        disposition=None,
        byte_limit=None,
        row_limit=None
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "matches the documented AsyncDatabricksClient.query signature in _databricks.pyi"
    )]
    fn query<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        wait_timeout_secs: Option<u64>,
        query_timeout_ms: Option<u64>,
        disposition: Option<&str>,
        byte_limit: Option<u64>,
        row_limit: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.inner
            .ensure_open()
            .map_err(|e| databricks_error_to_py(py, e))?;
        let opts = build_query_options(
            py,
            parameters_json,
            catalog,
            schema,
            wait_timeout_secs,
            query_timeout_ms,
            disposition,
            byte_limit,
            row_limit,
        )?;
        let client = Arc::clone(&self.inner);
        let cancel_client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.execute_statement(&sql, &opts).await },
            |py, result| query_result_to_py(py, &result),
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        wait_timeout_secs=None,
        query_timeout_ms=None,
        disposition=None,
        byte_limit=None,
        row_limit=None
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "matches the documented AsyncDatabricksClient.query_arrow signature in _databricks.pyi"
    )]
    fn query_arrow<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        wait_timeout_secs: Option<u64>,
        query_timeout_ms: Option<u64>,
        disposition: Option<&str>,
        byte_limit: Option<u64>,
        row_limit: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.inner
            .ensure_open()
            .map_err(|e| databricks_error_to_py(py, e))?;
        let opts = build_query_options(
            py,
            parameters_json,
            catalog,
            schema,
            wait_timeout_secs,
            query_timeout_ms,
            disposition,
            byte_limit,
            row_limit,
        )?;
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
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None
    ))]
    fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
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
            async move { client.execute_statement(&sql, &opts).await },
            |py, result| {
                let tuples = rows_to_tuples(py, &result)?;
                Ok(PyList::new(py, tuples)?.into_any().unbind())
            },
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None,
        status=200
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors Databricks PyO3 keyword-argument surface"
    )]
    fn fetch_json_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.fetch_wire(
            py,
            sql,
            parameters_json,
            catalog,
            schema,
            query_timeout_ms,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None,
        status=200
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors Databricks PyO3 keyword-argument surface"
    )]
    fn fetch_msgpack_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.fetch_wire(
            py,
            sql,
            parameters_json,
            catalog,
            schema,
            query_timeout_ms,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None,
        status=200
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors Databricks PyO3 keyword-argument surface"
    )]
    fn fetch_raw_json_value<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.fetch_wire(
            py,
            sql,
            parameters_json,
            catalog,
            schema,
            query_timeout_ms,
            status,
            WireQuery::JsonValue,
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None
    ))]
    fn fetch_dicts<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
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
            async move { client.execute_statement(&sql, &opts).await },
            |py, result| {
                let dicts = rows_to_dicts(py, &result)?;
                Ok(PyList::new(py, dicts)?.into_any().unbind())
            },
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None
    ))]
    fn fetch_value<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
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
            async move { client.execute_statement(&sql, &opts).await },
            |py, result| extract_first_value(py, &result),
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (
        sql,
        *,
        parameters_json=None,
        catalog=None,
        schema=None,
        query_timeout_ms=None
    ))]
    fn execute_dml<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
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
            async move { client.execute_statement(&sql, &opts).await },
            |py, result| extract_dml_outcome(py, &result),
            databricks_error_to_py,
            spawn_cancel_active(cancel_client),
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (statement_id=None))]
    fn cancel<'py>(
        &self,
        py: Python<'py>,
        statement_id: Option<String>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.cancel_active(statement_id.as_deref()).await },
            |py, ()| Ok(py.None()),
            databricks_error_to_py,
            || {},
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    fn attach_lease(&self, py: Python<'_>, release: &Bound<'_, PyAny>) -> PyResult<()> {
        attach_client_lease(py, &self.inner, release)
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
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
    }

    #[pyo3(signature = (
        *,
        catalog=None,
        schema=None,
        wait_timeout_secs=None,
        query_timeout_ms=None,
        disposition=None,
        param_encoder=None,
        lazy_begin=false
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "matches the documented AsyncDatabricksClient.cursor signature in _databricks.pyi"
    )]
    fn cursor(
        &self,
        py: Python<'_>,
        catalog: Option<String>,
        schema: Option<String>,
        wait_timeout_secs: Option<u64>,
        query_timeout_ms: Option<u64>,
        disposition: Option<&str>,
        param_encoder: Option<&Bound<'_, PyAny>>,
        lazy_begin: bool,
    ) -> PyResult<AsyncDatabricksCursor> {
        let _ = lazy_begin;
        self.inner
            .ensure_open()
            .map_err(|e| databricks_error_to_py(py, e))?;
        let (opts, encoder) = build_cursor_options(
            py,
            catalog,
            schema,
            wait_timeout_secs,
            query_timeout_ms,
            disposition,
            param_encoder,
        )?;
        Ok(AsyncDatabricksCursor::new(
            Arc::clone(&self.inner),
            opts,
            encoder,
        ))
    }
}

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
