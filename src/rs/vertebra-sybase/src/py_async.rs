//! PyO3 asynchronous Sybase client (`vertebra.db.adapters.sybase._native.AsyncSybaseClient`).

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use vertebra_db::py_async::{TaskAwaitable, WireResult, raw_status, spawn_rust_db_task_with_attr};
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::client::SybaseClient;
use crate::config::SybaseIsolationLevel;
use crate::cursor_async::AsyncSybaseCursor;
use crate::cursor_common::prepare_sql_and_params_cached;
use crate::errors::{SybaseError, sybase_error_to_py};
use crate::py_params::prepare_many_sql_and_params;
use crate::py_sync::{
    build_client_config, encode_sybase_wire, format_client_repr, lease_stats_to_py,
    result_to_py_dicts, result_to_py_rows_and_cols, result_to_py_value,
    shm_part_to_py_arrow_cursor, shm_parts_to_py_arrow_list, stmt_cache_stats_to_py,
    tls_profile_as_str,
};
use crate::runtime::{LeaseGuard, SYBASE_COMPLETION_DRAINER_ATTR};

/// Asynchronous pure-Rust SAP ASE / Sybase (TDS 5.0) client (`vertebra.db.adapters.sybase._native.AsyncSybaseClient`).
#[pyclass(
    name = "AsyncSybaseClient",
    module = "vertebra.db.adapters.sybase._native",
    frozen,
    immutable_type
)]
pub struct AsyncSybaseClient {
    inner: Arc<SybaseClient>,
}

impl AsyncSybaseClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, params)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let res = client.execute_statement(&rewritten, &bound).await?;
                Ok::<WireResult, SybaseError>(encode_sybase_wire(&res, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[pymethods]
impl AsyncSybaseClient {
    #[new]
    #[pyo3(signature = (
        dsn = "sybase://127.0.0.1:5000/master",
        *,
        host = None,
        port = None,
        database = None,
        user = None,
        password = None,
        application_name = None,
        charset = None,
        packet_size = None,
        tls_mode = None,
        tls_profile = None,
        password_encryption = None,
        ca_pem = None,
        client_cert_pem = None,
        client_key_pem = None,
        server_name = None,
        connect_timeout_ms = None,
        query_timeout_ms = None,
        statement_cache_capacity = 128,
        enable_lowercase_column_names = None,
        allow_plaintext_login = None
    ))]
    #[allow(
        clippy::too_many_arguments,
        reason = "Matches the canonical PyO3 constructor keyword surface for AsyncSybaseClient"
    )]
    fn new(
        py: Python<'_>,
        dsn: &str,
        host: Option<String>,
        port: Option<i64>,
        database: Option<String>,
        user: Option<String>,
        password: Option<String>,
        application_name: Option<String>,
        charset: Option<String>,
        packet_size: Option<i64>,
        tls_mode: Option<&str>,
        tls_profile: Option<&str>,
        password_encryption: Option<&str>,
        ca_pem: Option<&Bound<'_, PyAny>>,
        client_cert_pem: Option<&Bound<'_, PyAny>>,
        client_key_pem: Option<&Bound<'_, PyAny>>,
        server_name: Option<String>,
        connect_timeout_ms: Option<i64>,
        query_timeout_ms: Option<i64>,
        statement_cache_capacity: usize,
        enable_lowercase_column_names: Option<bool>,
        allow_plaintext_login: Option<bool>,
    ) -> PyResult<Self> {
        let cfg = build_client_config(
            py,
            dsn,
            host,
            port,
            database,
            user,
            password,
            application_name,
            charset,
            packet_size,
            tls_mode,
            tls_profile,
            password_encryption,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            server_name,
            connect_timeout_ms,
            query_timeout_ms,
            statement_cache_capacity,
            enable_lowercase_column_names,
            allow_plaintext_login,
        )?;
        let inner = SybaseClient::new(cfg).map_err(|e| sybase_error_to_py(py, e))?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    #[getter]
    fn dsn(&self) -> String {
        self.inner.config().dsn.clone()
    }

    #[getter]
    fn host(&self) -> String {
        self.inner.config().host.clone()
    }

    #[getter]
    fn port(&self) -> u16 {
        self.inner.config().port
    }

    #[getter]
    fn database(&self) -> String {
        self.inner.config().database.clone()
    }

    #[getter]
    fn user(&self) -> String {
        self.inner.config().user.clone()
    }

    #[getter]
    fn application_name(&self) -> String {
        self.inner.config().application_name.clone()
    }

    #[getter]
    fn charset(&self) -> String {
        self.inner.config().charset.clone()
    }

    #[getter]
    fn packet_size(&self) -> u16 {
        self.inner.config().packet_size
    }

    #[getter]
    fn tls_mode(&self) -> &'static str {
        self.inner.config().tls_mode.as_str()
    }

    #[getter]
    fn tls_profile(&self) -> &'static str {
        tls_profile_as_str(self.inner.config().tls_profile)
    }

    #[getter]
    fn password_encryption(&self) -> &'static str {
        self.inner.config().password_encryption.as_str()
    }

    #[getter]
    fn server_name(&self) -> Option<String> {
        self.inner.config().server_name.clone()
    }

    #[getter]
    fn connect_timeout_ms(&self) -> u64 {
        self.inner.config().connect_timeout.as_millis() as u64
    }

    #[getter]
    fn query_timeout_ms(&self) -> u64 {
        self.inner.config().query_timeout.as_millis() as u64
    }

    #[getter]
    fn statement_cache_capacity(&self) -> usize {
        self.inner.config().statement_cache_capacity
    }

    #[getter]
    fn enable_lowercase_column_names(&self) -> bool {
        self.inner.config().enable_lowercase_column_names
    }

    #[getter]
    fn allow_plaintext_login(&self) -> bool {
        self.inner.config().allow_plaintext_login
    }

    #[getter]
    fn in_transaction(&self) -> bool {
        self.inner.in_transaction()
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner.is_closed()
    }

    fn __repr__(&self) -> String {
        format_client_repr("AsyncSybaseClient", self.inner.config())
    }

    fn connect(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.connect().await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn ping(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.ping().await },
            |py, ok| Ok(ok.into_pyobject(py)?.to_owned().into_any().unbind()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        let client_for_ok = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.close().await },
            move |py, ()| {
                client_for_ok.release_lease(py);
                Ok(py.None())
            },
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn use_database(&self, py: Python<'_>, database: &str) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        let db = database.to_string();
        spawn_rust_db_task_with_attr(
            py,
            async move { client.use_database(&db).await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn attach_lease(&self, py: Python<'_>, release: Py<PyAny>) {
        self.inner.attach_lease(py, LeaseGuard::new(release));
    }

    fn release_lease(&self, py: Python<'_>) {
        self.inner.release_lease(py);
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    fn cursor(&self, lazy_begin: bool) -> AsyncSybaseCursor {
        AsyncSybaseCursor::new(Arc::clone(&self.inner), lazy_begin)
    }

    fn cancel(&self) {
        self.inner.cancel();
    }

    #[pyo3(signature = (sql, parameters = None, *, list_names = false))]
    fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        list_names: bool,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_statement(&rewritten, &bound).await },
            move |py, res| result_to_py_rows_and_cols(py, &res, list_names),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_json_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<TaskAwaitable> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_msgpack_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<TaskAwaitable> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_raw_json_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<TaskAwaitable> {
        self.fetch_wire(py, sql, params, status, WireQuery::JsonValue)
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_statement(&rewritten, &bound).await },
            |py, res| Ok(result_to_py_dicts(py, &res)?.into_any()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_statement(&rewritten, &bound).await },
            |py, res| result_to_py_value(py, &res),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_statement(&rewritten, &bound).await },
            |py, res| {
                Ok((res.rows_affected, Option::<i64>::None)
                    .into_pyobject(py)?
                    .into_any()
                    .unbind())
            },
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_statement(&rewritten, &bound).await },
            |py, res| {
                Ok(res
                    .rows_affected
                    .max(0)
                    .into_pyobject(py)?
                    .into_any()
                    .unbind())
            },
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, sets) = prepare_many_sql_and_params(sql, parameter_sets)
            .map_err(|e| sybase_error_to_py(py, e))?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.execute_many(&rewritten, &sets).await },
            |py, total| Ok(total.into_pyobject(py)?.into_any().unbind()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (isolation_level = None))]
    fn begin(&self, py: Python<'_>, isolation_level: Option<&str>) -> PyResult<TaskAwaitable> {
        let parsed = match isolation_level {
            Some(raw) => {
                Some(SybaseIsolationLevel::parse(raw).map_err(|e| sybase_error_to_py(py, e))?)
            }
            None => None,
        };
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.begin(parsed).await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn commit(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.commit().await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.rollback().await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn savepoint(&self, py: Python<'_>, name: &str) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        let sp = name.to_string();
        spawn_rust_db_task_with_attr(
            py,
            async move { client.savepoint(&sp).await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn rollback_to_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<TaskAwaitable> {
        let client = Arc::clone(&self.inner);
        let sp = name.to_string();
        spawn_rust_db_task_with_attr(
            py,
            async move { client.rollback_to_savepoint(&sp).await },
            |py, ()| Ok(py.None()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move { client.select_to_arrow(&rewritten, &bound).await },
            shm_part_to_py_arrow_cursor,
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, parameters = None, batch_size = 1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<TaskAwaitable> {
        let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                client
                    .stream_arrow_batch_parts(&rewritten, &bound, batch_size)
                    .await
            },
            |py, parts| Ok(shm_parts_to_py_arrow_list(py, parts)?.into_any()),
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn lease_stats(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        lease_stats_to_py(py, &self.inner)
    }

    fn statement_cache_stats(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        stmt_cache_stats_to_py(py, &self.inner)
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use pyo3::types::PyDict;

    use super::*;

    fn make_async_client(py: Python<'_>, dsn: &str) -> AsyncSybaseClient {
        AsyncSybaseClient::new(
            py,
            dsn,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(50),
            Some(50),
            128,
            None,
            None,
        )
        .expect("async client")
    }

    #[test]
    fn repr_redacts_password() {
        Python::initialize();
        Python::attach(|py| {
            let client = make_async_client(py, "sybase://sa:s3cr3t@db.local:5000/master");
            let repr = client.__repr__();
            assert!(!repr.contains("s3cr3t"));
            assert!(repr.contains("AsyncSybaseClient"));
        });
    }

    #[test]
    fn fetch_rows_returns_awaitable_without_blocking() {
        Python::initialize();
        Python::attach(|py| {
            let client = Py::new(py, make_async_client(py, "sybase://127.0.0.1:1/master"))
                .expect("py client");
            let globals = PyDict::new(py);
            globals.set_item("client", client).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def run():\n",
                "    aw = client.fetch_rows('SELECT 1')\n",
                "    has_await = hasattr(aw, '__await__')\n",
                "    try:\n",
                "        await aw\n",
                "    except Exception:\n",
                "        pass\n",
                "    return has_await\n",
                "is_awaitable = asyncio.run(run())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let is_awaitable: bool = globals
                .get_item("is_awaitable")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(is_awaitable);
        });
    }

    #[test]
    fn cancel_is_synchronous_and_returns_immediately() {
        Python::initialize();
        Python::attach(|py| {
            let client = make_async_client(py, "sybase://127.0.0.1:5000/master");
            client.cancel();
            assert!(!client.closed());
        });
    }
}
