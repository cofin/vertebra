use std::sync::{Arc, Mutex, PoisonError};

use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use super::OracleCursorCore;
use super::binds::OracleOutBindVar;
use super::callable::{PreparedCallable, build_callfunc_result, build_callproc_result};
use super::reply::PreparedExecute;
use crate::client::{OracleWorkerHandle, WorkerCommand, WorkerReply};
use crate::errors::OracleError;
use crate::types::OracleValueOptions;

/// Synchronous PEP 249 cursor backed by [`OracleWorkerHandle`].
#[pyclass(
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncOracleCursor {
    pub(super) core: OracleCursorCore,
    execute_lock: Mutex<()>,
}

impl SyncOracleCursor {
    pub(crate) fn new(
        worker: Arc<OracleWorkerHandle>,
        options: OracleValueOptions,
        lowercase: bool,
        lazy_begin: bool,
    ) -> Self {
        Self {
            core: OracleCursorCore::new(worker, options, lowercase, lazy_begin),
            execute_lock: Mutex::new(()),
        }
    }

    fn dispatch_sync(
        &self,
        py: Python<'_>,
        cmd: WorkerCommand,
    ) -> Result<WorkerReply, OracleError> {
        let worker = Arc::clone(&self.core.worker);
        let lazy_begin = self.core.lazy_begin;
        let execute_lock = &self.execute_lock;
        py.detach(|| {
            let _gate = execute_lock.lock().unwrap_or_else(PoisonError::into_inner);
            if lazy_begin && !worker.is_in_transaction() {
                worker.dispatch_sync(WorkerCommand::Begin)?;
            }
            worker.dispatch_sync(cmd)
        })
    }

    fn run_prepared(
        &self,
        py: Python<'_>,
        prepared: PreparedExecute,
    ) -> PyResult<Option<Py<PyAny>>> {
        let (cmd, ctx) = prepared.into_parts();
        let result = self.dispatch_sync(py, cmd);
        self.core.settle_sync_reply(py, result, ctx)
    }
}

#[pymethods]
impl SyncOracleCursor {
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
    pub fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
        out_binds: Option<&Bound<'py, PyAny>>,
        suspend_on_success: bool,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        this.core.begin_statement(py)?;
        let prepared = this
            .core
            .prepare_execute(py, sql, params, out_binds, suspend_on_success)?;
        this.run_prepared(py, prepared)?;
        Ok(slf.clone())
    }

    pub fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        this.core.begin_statement(py)?;
        let (params_seq, facts) = this.core.prepare_executemany(py, sql, seq_of_params)?;

        if params_seq.is_empty() {
            this.core.store_empty_executemany(py, facts)?;
            return Ok(slf.clone());
        }

        let result = this.dispatch_sync(
            py,
            WorkerCommand::ExecuteMany {
                sql: sql.to_owned(),
                params_seq,
            },
        );
        this.core.settle_sync_executemany(py, result, facts)?;
        Ok(slf.clone())
    }

    #[pyo3(signature = (name, parameters = None, keyword_parameters = None))]
    pub fn callproc(
        &self,
        py: Python<'_>,
        name: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        keyword_parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyList>> {
        self.core.begin_statement(py)?;
        let PreparedCallable {
            prepared,
            positional_plan,
            ..
        } = self
            .core
            .prepare_callable(py, name, None, parameters, keyword_parameters)?;
        let out_binds = self.run_prepared(py, prepared)?;
        build_callproc_result(py, positional_plan, out_binds.as_ref())
    }

    #[pyo3(signature = (name, return_type, parameters = None, keyword_parameters = None))]
    pub fn callfunc(
        &self,
        py: Python<'_>,
        name: &str,
        return_type: &Bound<'_, PyAny>,
        parameters: Option<&Bound<'_, PyAny>>,
        keyword_parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.core.begin_statement(py)?;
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
        let out_binds = self.run_prepared(py, prepared)?;
        let ret_var = return_var.expect("callfunc always prepares a return variable");
        build_callfunc_result(py, &ret_var, out_binds.as_ref())
    }

    pub fn fetchone(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.core.fetchone(py)
    }

    #[pyo3(signature = (size = None))]
    pub fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        self.core.fetchmany(py, size)
    }

    pub fn fetchall(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        self.core.fetchall(py)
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

    pub fn close(&self) {
        self.core.close();
    }

    pub fn __enter__<'py>(slf: &Bound<'py, Self>) -> Bound<'py, Self> {
        slf.clone()
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    pub fn __exit__(
        &self,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        let _ = (exc_type, exc_val, exc_tb);
        self.close();
        false
    }
}
