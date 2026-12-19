use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use pyo3::prelude::*;
use pyo3::types::{PyBool, PyTuple};
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, ready_ok, spawn_rust_db_task_with_attr,
};
use vertebra_db::py_cursor::BufferedExecutingGuard;

use super::binds::OracleOutBindVar;
use super::callable::{PreparedCallable, build_callfunc_result, build_callproc_result};
use super::reply::{PreparedExecute, store_rowcount_reply};
use super::{CursorState, OracleCursorCore};
use crate::client::{
    ORACLE_COMPLETION_DRAINER_ATTR, OracleWorkerHandle, WorkerCommand, WorkerReply,
};
use crate::errors::OracleError;
use crate::types::OracleValueOptions;

async fn dispatch_async_command(
    worker: Arc<OracleWorkerHandle>,
    lazy_begin: bool,
    cmd: WorkerCommand,
    guard: BufferedExecutingGuard<CursorState>,
) -> Result<
    (WorkerReply, BufferedExecutingGuard<CursorState>),
    (OracleError, BufferedExecutingGuard<CursorState>),
> {
    if lazy_begin
        && !worker.is_in_transaction()
        && let Err(err) = worker.dispatch_async_raw(WorkerCommand::Begin).await
    {
        return Err((err, guard));
    }
    match worker.dispatch_async_raw(cmd).await {
        Ok(reply) => Ok((reply, guard)),
        Err(err) => Err((err, guard)),
    }
}

/// Asynchronous PEP 249 cursor backed by [`OracleWorkerHandle`] and `vertebra_db::py_async`.
#[pyclass(
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncOracleCursor {
    pub(super) core: OracleCursorCore,
    executing: Arc<AtomicBool>,
}

impl AsyncOracleCursor {
    pub(crate) fn new(
        worker: Arc<OracleWorkerHandle>,
        options: OracleValueOptions,
        lowercase: bool,
        lazy_begin: bool,
    ) -> Self {
        Self {
            core: OracleCursorCore::new(worker, options, lowercase, lazy_begin),
            executing: Arc::new(AtomicBool::new(false)),
        }
    }

    fn acquire_guard(&self, py: Python<'_>) -> PyResult<BufferedExecutingGuard<CursorState>> {
        BufferedExecutingGuard::try_acquire(py, &self.core.state, &self.executing)
    }

    fn spawn_reply_task<F>(
        &self,
        py: Python<'_>,
        guard: BufferedExecutingGuard<CursorState>,
        prepared: PreparedExecute,
        finish: F,
    ) -> PyResult<TaskAwaitable>
    where
        F: FnOnce(Python<'_>, Option<Py<PyAny>>) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let (cmd, ctx) = prepared.into_parts();
        let worker = Arc::clone(&self.core.worker);
        let lazy_begin = self.core.lazy_begin;
        spawn_rust_db_task_with_attr(
            py,
            dispatch_async_command(worker, lazy_begin, cmd, guard),
            move |py, (reply, guard)| {
                let out_binds = OracleCursorCore::settle_async_reply(py, reply, guard, ctx)?;
                finish(py, out_binds)
            },
            |py, (err, guard)| {
                guard.clear_and_settle();
                err.to_py_err(py)
            },
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[pymethods]
impl AsyncOracleCursor {
    #[getter]
    pub fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        self.core.description(py)
    }

    #[getter]
    pub fn rowcount(&self) -> i64 {
        self.core.rowcount()
    }

    #[getter]
    pub fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.core.lastrowid(py)
    }

    #[getter]
    pub fn touches_session_context(&self) -> bool {
        self.core.touches_session_context()
    }

    #[getter]
    pub fn out_binds(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.core.out_binds(py)
    }

    #[getter]
    pub fn arraysize(&self) -> usize {
        self.core.arraysize()
    }

    #[setter]
    pub fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        self.core.set_arraysize(py, value)
    }

    #[getter]
    pub fn rowfactory(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.core.rowfactory(py)
    }

    #[setter]
    pub fn set_rowfactory(&self, value: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        self.core.set_rowfactory(value)
    }

    #[pyo3(
        signature = (sql, params = None, *, out_binds = None, suspend_on_success = false),
        text_signature = "($self, sql, params=(), *, out_binds=None, suspend_on_success=False)"
    )]
    pub fn execute(
        slf: &Bound<'_, Self>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        out_binds: Option<&Bound<'_, PyAny>>,
        suspend_on_success: bool,
    ) -> PyResult<TaskAwaitable> {
        let py = slf.py();
        let this = slf.get();
        this.core.begin_statement(py)?;
        let guard = this.acquire_guard(py)?;
        let prepared = this
            .core
            .prepare_execute(py, sql, params, out_binds, suspend_on_success)?;
        let cursor_obj = slf.clone().into_any().unbind();
        this.spawn_reply_task(py, guard, prepared, move |_py, _out_binds| Ok(cursor_obj))
    }

    pub fn executemany(
        slf: &Bound<'_, Self>,
        sql: &str,
        seq_of_params: &Bound<'_, PyAny>,
    ) -> PyResult<TaskAwaitable> {
        let py = slf.py();
        let this = slf.get();
        this.core.begin_statement(py)?;
        let guard = this.acquire_guard(py)?;
        let (params_seq, facts) = this.core.prepare_executemany(py, sql, seq_of_params)?;
        let cursor_obj = slf.clone().into_any().unbind();

        let finish_rowcount =
            move |_py: Python<'_>,
                  (reply, guard): (WorkerReply, BufferedExecutingGuard<CursorState>)| {
                guard.settle_with(|state| {
                    store_rowcount_reply(state, reply, facts);
                    Ok(())
                })?;
                Ok(cursor_obj)
            };
        let on_err =
            |py: Python<'_>, (err, guard): (OracleError, BufferedExecutingGuard<CursorState>)| {
                guard.clear_and_settle();
                err.to_py_err(py)
            };

        if params_seq.is_empty() {
            return spawn_rust_db_task_with_attr(
                py,
                async move { Ok((WorkerReply::RowCount(0), guard)) },
                finish_rowcount,
                on_err,
                ORACLE_COMPLETION_DRAINER_ATTR,
            );
        }

        let worker = Arc::clone(&this.core.worker);
        let lazy_begin = this.core.lazy_begin;
        let cmd = WorkerCommand::ExecuteMany {
            sql: sql.to_owned(),
            params_seq,
        };
        spawn_rust_db_task_with_attr(
            py,
            dispatch_async_command(worker, lazy_begin, cmd, guard),
            finish_rowcount,
            on_err,
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (name, parameters = None, keyword_parameters = None))]
    pub fn callproc(
        &self,
        py: Python<'_>,
        name: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        keyword_parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        self.core.begin_statement(py)?;
        let guard = self.acquire_guard(py)?;
        let PreparedCallable {
            prepared,
            positional_plan,
            ..
        } = self
            .core
            .prepare_callable(py, name, None, parameters, keyword_parameters)?;
        self.spawn_reply_task(py, guard, prepared, move |py, out_binds| {
            Ok(build_callproc_result(py, positional_plan, out_binds.as_ref())?.into_any())
        })
    }

    #[pyo3(signature = (name, return_type, parameters = None, keyword_parameters = None))]
    pub fn callfunc(
        &self,
        py: Python<'_>,
        name: &str,
        return_type: &Bound<'_, PyAny>,
        parameters: Option<&Bound<'_, PyAny>>,
        keyword_parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        self.core.begin_statement(py)?;
        let guard = self.acquire_guard(py)?;
        let PreparedCallable {
            prepared,
            return_var,
            ..
        } = self.core.prepare_callable(
            py,
            name,
            Some(return_type),
            parameters,
            keyword_parameters,
        )?;
        let ret_var = return_var.expect("callfunc always prepares a return variable");
        self.spawn_reply_task(py, guard, prepared, move |py, out_binds| {
            build_callfunc_result(py, &ret_var, out_binds.as_ref())
        })
    }

    pub fn fetchone(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let value = self.core.fetchone(py)?.unwrap_or_else(|| py.None());
        ready_ok(py, value)
    }

    #[pyo3(signature = (size = None))]
    pub fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<ReadyAwaitable>> {
        let mapped = self.core.fetchmany(py, size)?;
        ready_ok(py, mapped.into_any())
    }

    pub fn fetchall(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let mapped = self.core.fetchall(py)?;
        ready_ok(py, mapped.into_any())
    }

    #[pyo3(signature = (type_code, size = 0, arraysize = 1, outconverter = None))]
    pub fn var(
        &self,
        py: Python<'_>,
        type_code: Py<PyAny>,
        size: i64,
        arraysize: i64,
        outconverter: Option<Py<PyAny>>,
    ) -> PyResult<OracleOutBindVar> {
        self.core.var(py, type_code, size, arraysize, outconverter)
    }

    #[pyo3(signature = (*sizes))]
    pub fn setinputsizes(&self, sizes: &Bound<'_, PyTuple>) {
        let _ = sizes;
    }

    #[pyo3(signature = (size, column = None))]
    pub fn setoutputsize(&self, size: &Bound<'_, PyAny>, column: Option<&Bound<'_, PyAny>>) {
        let _ = (size, column);
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        self.core.close();
        ready_ok(py, py.None())
    }

    pub fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        ready_ok(py, slf.into_any())
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    pub fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<ReadyAwaitable>> {
        let _ = (exc_type, exc_val, exc_tb);
        let _ = self.close(py)?;
        ready_ok(py, PyBool::new(py, false).to_owned().into_any().unbind())
    }
}
