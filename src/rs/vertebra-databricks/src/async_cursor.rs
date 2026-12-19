//! Asynchronous PEP 249 cursor (`AsyncDatabricksCursor`) backed by `DatabricksClient`.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, db_runtime_handle, ready_err, ready_ok,
    spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::py_cursor::{BufferedExecutingGuard, lock_state};

use crate::DATABRICKS_COMPLETION_DRAINER_ATTR;
use crate::client::DatabricksClient;
use crate::codec::{DatabricksQueryOptions, DatabricksQueryResult};
use crate::cursor::{
    CursorState, resolve_executemany_params, resolve_params_json, run_executemany_statements,
};
use crate::errors::{DatabricksError, databricks_error_to_py};

/// Asynchronous PEP 249 cursor backed by a native Databricks client.
#[pyclass(
    name = "AsyncDatabricksCursor",
    frozen,
    immutable_type,
    module = "vertebra.db.adapters.databricks._native"
)]
pub struct AsyncDatabricksCursor {
    client: Arc<DatabricksClient>,
    opts: DatabricksQueryOptions,
    param_encoder: Option<Py<PyAny>>,
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
}

impl AsyncDatabricksCursor {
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
impl AsyncDatabricksCursor {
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
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        lock_state(&this.state).ensure_open(py)?;
        let guard = BufferedExecutingGuard::try_acquire(py, &this.state, &this.executing)?;
        let (resolved_sql, encoded_params) =
            resolve_params_json(py, sql, params, this.param_encoder.as_ref())?;
        let client = Arc::clone(&this.client);
        let cancel_client = Arc::clone(&this.client);
        let mut exec_opts = this.opts.clone();
        exec_opts.parameters = encoded_params;
        let cursor = slf.clone().unbind();

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                match client.execute_statement(&resolved_sql, &exec_opts).await {
                    Ok(res) => Ok((res, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |py, (res, guard): (DatabricksQueryResult, BufferedExecutingGuard<CursorState>)| {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                        Ok(())
                    } else {
                        state.store_query_result(py, &res)
                    }
                })?;
                Ok(cursor.into_any())
            },
            |py, (err, guard): (DatabricksError, BufferedExecutingGuard<CursorState>)| {
                guard.clear_and_settle();
                databricks_error_to_py(py, err)
            },
            move || {
                db_runtime_handle().spawn(async move {
                    let _ = cancel_client.cancel_active(None).await;
                });
            },
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        lock_state(&this.state).ensure_open(py)?;
        let guard = BufferedExecutingGuard::try_acquire(py, &this.state, &this.executing)?;
        let statements =
            resolve_executemany_params(py, sql, seq_of_params, this.param_encoder.as_ref())?;
        let client = Arc::clone(&this.client);
        let cancel_client = Arc::clone(&this.client);
        let base_opts = this.opts.clone();
        let cursor = slf.clone().unbind();

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                if statements.is_empty() {
                    return Ok(((0_i64, None), guard));
                }
                match run_executemany_statements(client, base_opts, statements).await {
                    Ok(outcome) => Ok((outcome, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |py,
                  ((total, last_result), guard): (
                (i64, Option<DatabricksQueryResult>),
                BufferedExecutingGuard<CursorState>,
            )| {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                        Ok(())
                    } else {
                        state.store_executemany_result(py, total, last_result.as_ref())
                    }
                })?;
                Ok(cursor.into_any())
            },
            |py, (err, guard): (DatabricksError, BufferedExecutingGuard<CursorState>)| {
                guard.clear_and_settle();
                databricks_error_to_py(py, err)
            },
            move || {
                db_runtime_handle().spawn(async move {
                    let _ = cancel_client.cancel_active(None).await;
                });
            },
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let row = lock_state(&self.state).fetchone(py)?;
        ready_ok(py, row.map_or_else(|| py.None(), Py::into_any))
    }

    #[pyo3(signature = (size=None))]
    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<ReadyAwaitable>> {
        let rows = lock_state(&self.state).fetchmany(py, size)?;
        ready_ok(py, rows.into_any())
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let rows = lock_state(&self.state).fetchall(py)?;
        ready_ok(py, rows.into_any())
    }

    fn cancel<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let client = Arc::clone(&self.client);
        let cancel_client = Arc::clone(&self.client);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move { client.cancel_active(None).await },
            |py, ()| Ok(py.None()),
            databricks_error_to_py,
            move || {
                db_runtime_handle().spawn(async move {
                    let _ = cancel_client.cancel_active(None).await;
                });
            },
            DATABRICKS_COMPLETION_DRAINER_ATTR,
        )
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        lock_state(&self.state).close();
        ready_ok(py, py.None())
    }

    fn setinputsizes(&self, sizes: &Bound<'_, PyAny>) {
        let _ = sizes;
    }

    #[pyo3(signature = (size, column=None))]
    fn setoutputsize(&self, size: i64, column: Option<i64>) {
        let _ = (size, column);
    }

    fn __aenter__<'py>(slf: Bound<'py, Self>) -> PyResult<Py<ReadyAwaitable>> {
        let py = slf.py();
        ready_ok(py, slf.into_any().unbind())
    }

    #[pyo3(signature = (exc_type=None, exc_value=None, traceback=None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_value: Option<&Bound<'_, PyAny>>,
        traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<ReadyAwaitable>> {
        let _ = (exc_type, exc_value, traceback);
        lock_state(&self.state).close();
        ready_ok(py, false.into_pyobject(py)?.to_owned().into_any().unbind())
    }

    fn __aiter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match lock_state(&self.state).fetchone(py) {
            Ok(Some(row)) => ready_ok(py, row.into_any()),
            Ok(None) => ready_err(py, PyStopAsyncIteration::new_err(())),
            Err(err) => ready_err(py, err),
        }
    }
}

/// Register `AsyncDatabricksCursor` on `vertebra.db.adapters.databricks._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncDatabricksCursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::Arc;

    use pyo3::prelude::*;
    use pyo3::types::PyDict;
    use vertebra_db::py_errors::resolve_db_exceptions;

    use crate::client::{DatabricksClient, DatabricksClientConfig};
    use crate::codec::DatabricksQueryOptions;
    use crate::token::TokenSource;

    use super::AsyncDatabricksCursor;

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
    fn fresh_cursor_properties_fetch_before_execute_anext_and_idempotent_close() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("db exceptions");
            let cursor = Bound::new(
                py,
                AsyncDatabricksCursor::new(dummy_client(), DatabricksQueryOptions::default(), None),
            )
            .expect("async cursor");

            assert_eq!(cursor.get().rowcount(), -1);
            assert!(cursor.get().description(py).is_none());
            assert!(!cursor.get().closed());
            assert!(cursor.get().statement_id().is_none());
            assert!(cursor.get().query_metadata(py).is_none());

            let globals = PyDict::new(py);
            globals.set_item("cur", &cursor).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    first = await cur.fetchone()\n",
                "    stopped = False\n",
                "    try:\n",
                "        await cur.__anext__()\n",
                "    except StopAsyncIteration:\n",
                "        stopped = True\n",
                "    await cur.close()\n",
                "    await cur.close()\n",
                "    return (first is None, stopped, cur.closed)\n",
                "res = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let (first_none, stopped, is_closed): (bool, bool, bool) =
                globals.get_item("res").unwrap().unwrap().extract().unwrap();
            assert!(first_none);
            assert!(stopped);
            assert!(is_closed);

            let err = cursor
                .get()
                .fetchone(py)
                .expect_err("fetchone after close raises InterfaceError");
            assert!(err.is_instance(py, types.interface.bind(py)));
        });
    }
}
