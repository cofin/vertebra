//! Asynchronous PEP 249-shaped cursor (`vertebra.db.adapters.sybase._native.AsyncSybaseCursor`).

use std::sync::Arc;

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, ready_err, ready_ok, spawn_rust_db_task_with_attr,
};

use crate::client::SybaseClient;
use crate::cursor_common::{
    BufferedExecutingGuard, SybaseCursorCore, lock_state, run_cursor_executemany,
    run_cursor_statement,
};
use crate::errors::sybase_error_to_py;
use crate::runtime::SYBASE_COMPLETION_DRAINER_ATTR;

/// Asynchronous PEP 249-shaped cursor backed by a shared [`SybaseClient`] handle.
#[pyclass(
    name = "AsyncSybaseCursor",
    module = "vertebra.db.adapters.sybase._native",
    frozen,
    immutable_type
)]
pub struct AsyncSybaseCursor {
    core: SybaseCursorCore,
}

impl AsyncSybaseCursor {
    /// Construct a new asynchronous cursor over `client`.
    pub(crate) fn new(client: Arc<SybaseClient>, lazy_begin: bool) -> Self {
        Self {
            core: SybaseCursorCore::new(client, lazy_begin),
        }
    }
}

#[pymethods]
impl AsyncSybaseCursor {
    #[getter]
    fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        lock_state(&self.core.state).description(py)
    }

    #[getter]
    fn rowcount(&self) -> i64 {
        lock_state(&self.core.state).rowcount()
    }

    #[getter]
    fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        lock_state(&self.core.state).lastrowid(py)
    }

    #[getter]
    fn arraysize(&self) -> usize {
        lock_state(&self.core.state).arraysize()
    }

    #[setter]
    fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        lock_state(&self.core.state).set_arraysize(py, value)
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let core = slf.borrow(py).core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let (rewritten, bound) = core.prepare_execute(py, sql, params)?;

        let slf_for_ok = slf.clone_ref(py);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                match run_cursor_statement(
                    Arc::clone(&core.client),
                    core.lazy_begin,
                    rewritten,
                    bound,
                )
                .await
                {
                    Ok(query_res) => Ok((query_res, guard)),
                    Err(err) => {
                        guard.clear_and_settle();
                        Err(err)
                    }
                }
            },
            move |py, (query_res, guard)| {
                guard.settle_with(|st| SybaseCursorCore::store_query_result(st, py, &query_res))?;
                Ok(slf_for_ok.into_any())
            },
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn executemany(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        seq_of_params: &Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        let core = slf.borrow(py).core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let (rewritten, sets) = core.prepare_executemany(py, sql, seq_of_params)?;

        let slf_for_ok = slf.clone_ref(py);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                match run_cursor_executemany(
                    Arc::clone(&core.client),
                    core.lazy_begin,
                    rewritten,
                    sets,
                )
                .await
                {
                    Ok(total) => Ok((total, guard)),
                    Err(err) => {
                        guard.clear_and_settle();
                        Err(err)
                    }
                }
            },
            move |_py, (total, guard)| {
                guard.settle_with(|st| {
                    SybaseCursorCore::store_many_result(st, total);
                    Ok(())
                })?;
                Ok(slf_for_ok.into_any())
            },
            sybase_error_to_py,
            SYBASE_COMPLETION_DRAINER_ATTR,
        )
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match lock_state(&self.core.state).fetchone(py) {
            Ok(Some(row)) => ready_ok(py, row.into_any()),
            Ok(None) => ready_ok(py, py.None()),
            Err(err) => ready_err(py, err),
        }
    }

    #[pyo3(signature = (size = None))]
    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<ReadyAwaitable>> {
        match lock_state(&self.core.state).fetchmany(py, size) {
            Ok(rows) => ready_ok(py, rows.into_any()),
            Err(err) => ready_err(py, err),
        }
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match lock_state(&self.core.state).fetchall(py) {
            Ok(rows) => ready_ok(py, rows.into_any()),
            Err(err) => ready_err(py, err),
        }
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        lock_state(&self.core.state).close();
        ready_ok(py, py.None())
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        ready_ok(py, slf.into_any())
    }

    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: &Bound<'_, PyAny>,
        exc_val: &Bound<'_, PyAny>,
        exc_tb: &Bound<'_, PyAny>,
    ) -> PyResult<Py<ReadyAwaitable>> {
        let _ = (exc_type, exc_val, exc_tb);
        lock_state(&self.core.state).close();
        ready_ok(py, py.None())
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match lock_state(&self.core.state).fetchone(py) {
            Ok(Some(row)) => ready_ok(py, row.into_any()),
            Ok(None) => ready_err(py, PyStopAsyncIteration::new_err(())),
            Err(err) => ready_err(py, err),
        }
    }
}

/// Register `AsyncSybaseCursor` on `vertebra.db.adapters.sybase._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncSybaseCursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use pyo3::types::PyDict;
    use vertebra_db::py_errors::resolve_db_exceptions;

    use super::*;
    use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseQueryResult, SybaseTypeId};
    use crate::config::SybaseClientConfig;
    use crate::cursor_common::lock_state;

    fn make_async_cursor() -> AsyncSybaseCursor {
        let client = Arc::new(SybaseClient::new(SybaseClientConfig::default()).unwrap());
        AsyncSybaseCursor::new(client, false)
    }

    #[test]
    fn buffered_fetchone_returns_ready_awaitable() {
        Python::initialize();
        Python::attach(|py| {
            let cur = make_async_cursor();
            let res = SybaseQueryResult {
                columns: vec![SybaseColumnMeta {
                    name: "v".to_string(),
                    label: "v".to_string(),
                    catalog: String::new(),
                    schema: String::new(),
                    table: String::new(),
                    status: 0,
                    usertype: 0,
                    data_type: SybaseTypeId::Int4,
                    max_len: 4,
                    precision: 0,
                    scale: 0,
                    nullable: false,
                }],
                rows: vec![vec![SybaseCellValue::Int64(99)]],
                rows_affected: 1,
                return_status: None,
                warnings: Vec::new(),
            };
            {
                let mut st = lock_state(&cur.core.state);
                SybaseCursorCore::store_query_result(&mut st, py, &res).unwrap();
            }

            let aw = cur.fetchone(py).expect("ready awaitable");
            let globals = PyDict::new(py);
            globals.set_item("aw", aw).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def run(): return await aw\n",
                "out = asyncio.run(run())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let out: (i64,) = globals.get_item("out").unwrap().unwrap().extract().unwrap();
            assert_eq!(out, (99,));
        });
    }

    #[test]
    fn closed_async_cursor_raises_interface_error_on_fetchall() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            let cur = make_async_cursor();
            lock_state(&cur.core.state).close();

            let aw = cur.fetchall(py).expect("ready err awaitable");
            let globals = PyDict::new(py);
            globals.set_item("aw", aw).unwrap();
            globals
                .set_item("InterfaceError", types.interface.bind(py))
                .unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def run():\n",
                "    try:\n",
                "        await aw\n",
                "        return False\n",
                "    except InterfaceError:\n",
                "        return True\n",
                "raised = asyncio.run(run())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let raised: bool = globals
                .get_item("raised")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(raised);
        });
    }

    #[test]
    fn anext_raises_stop_async_iteration_when_exhausted() {
        Python::initialize();
        Python::attach(|py| {
            let cur = make_async_cursor();
            let empty = SybaseQueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: 0,
                return_status: None,
                warnings: Vec::new(),
            };
            {
                let mut st = lock_state(&cur.core.state);
                SybaseCursorCore::store_query_result(&mut st, py, &empty).unwrap();
            }

            let aw = cur.__anext__(py).expect("ready err awaitable");
            let globals = PyDict::new(py);
            globals.set_item("aw", aw).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def run():\n",
                "    try:\n",
                "        await aw\n",
                "        return False\n",
                "    except StopAsyncIteration:\n",
                "        return True\n",
                "stopped = asyncio.run(run())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let stopped: bool = globals
                .get_item("stopped")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(stopped);
        });
    }
}
