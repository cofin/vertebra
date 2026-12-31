//! PyO3 asynchronous Sybase client (`vertebra.db.adapters.sybase._native.AsyncSybaseClient`).

use std::sync::Arc;

use pyo3::prelude::*;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_delivery, raw_status,
    spawn_rust_db_task_with_attr,
};
use vertebra_db::wire_encode::WireQuery;

use crate::SYBASE_COMPLETION_DRAINER_ATTR;
use crate::client::SybaseClient;
use crate::config::SybaseIsolationLevel;
use crate::cursor_async::AsyncSybaseCursor;
use crate::cursor_common::prepare_sql_and_params_cached;
use crate::errors::{SybaseError, sybase_error_to_py};
use crate::py_params::prepare_many_sql_and_params;
use crate::py_sync::{
    arrow_parts_to_py_list, encode_sybase_wire, impl_sybase_client_pymethods, result_to_py_dicts,
    result_to_py_rows_and_cols, result_to_py_value,
};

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

impl_sybase_client_pymethods!(
    AsyncSybaseClient,
    repr = "AsyncSybaseClient",
    cursor = AsyncSybaseCursor,
    wire_ret = TaskAwaitable,
    {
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

        #[pyo3(signature = (sql, parameters = None, *, threshold_rows = 0))]
        fn select_to_arrow(
            &self,
            py: Python<'_>,
            sql: &str,
            parameters: Option<&Bound<'_, PyAny>>,
            threshold_rows: usize,
        ) -> PyResult<TaskAwaitable> {
            let (rewritten, bound) = prepare_sql_and_params_cached(py, sql, parameters)?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .select_to_arrow(&rewritten, &bound, threshold_rows)
                        .await
                },
                construct_py_arrow_delivery,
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
                |py, parts| Ok(arrow_parts_to_py_list(py, parts)?.into_any()),
                sybase_error_to_py,
                SYBASE_COMPLETION_DRAINER_ATTR,
            )
        }
    }
);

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
