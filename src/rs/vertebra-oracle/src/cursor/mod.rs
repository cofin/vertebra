//! Shared PEP 249 cursor state, description and tuple builders, state-error helpers, and
//! `SyncOracleCursor` / `AsyncOracleCursor` for `vertebra-oracle`.

/// Generate shared PEP 249 and Oracle-specific `#[pymethods]` delegating to `self.core`.
macro_rules! impl_oracle_cursor_methods {
    ($ty:ty, { $($extra:tt)* }) => {
        #[::pyo3::pymethods]
        impl $ty {
            #[getter]
            pub fn description(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::types::PyTuple>> {
                ::vertebra_db::py_cursor::lock_state(&self.core.state).description(py)
            }

            #[getter]
            pub fn rowcount(&self) -> i64 {
                ::vertebra_db::py_cursor::lock_state(&self.core.state).rowcount()
            }

            #[getter]
            pub fn lastrowid(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::PyAny>> {
                ::vertebra_db::py_cursor::lock_state(&self.core.state).lastrowid(py)
            }

            #[getter]
            pub fn touches_session_context(&self) -> bool {
                ::vertebra_db::py_cursor::lock_state(&self.core.state).touches_session_context
            }

            #[getter]
            pub fn out_binds(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::PyAny>> {
                ::vertebra_db::py_cursor::lock_state(&self.core.state)
                    .out_binds
                    .as_ref()
                    .map(|ob| ob.clone_ref(py))
            }

            #[getter]
            pub fn arraysize(&self) -> usize {
                ::vertebra_db::py_cursor::lock_state(&self.core.state).arraysize()
            }

            #[setter]
            pub fn set_arraysize(
                &self,
                py: ::pyo3::Python<'_>,
                value: i64,
            ) -> ::pyo3::PyResult<()> {
                ::vertebra_db::py_cursor::lock_state(&self.core.state).set_arraysize(py, value)
            }

            #[getter]
            pub fn rowfactory(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::PyAny>> {
                ::vertebra_db::py_cursor::lock_state(&self.core.state)
                    .rowfactory
                    .as_ref()
                    .map(|rf| rf.clone_ref(py))
            }

            #[setter]
            pub fn set_rowfactory(
                &self,
                value: Option<::pyo3::Bound<'_, ::pyo3::PyAny>>,
            ) -> ::pyo3::PyResult<()> {
                self.core.set_rowfactory(value)
            }

            #[pyo3(signature = (type_code, size = 0, arraysize = 1, outconverter = None))]
            pub fn var(
                &self,
                py: ::pyo3::Python<'_>,
                type_code: ::pyo3::Py<::pyo3::PyAny>,
                size: i64,
                arraysize: i64,
                outconverter: Option<::pyo3::Py<::pyo3::PyAny>>,
            ) -> ::pyo3::PyResult<super::binds::OracleOutBindVar> {
                self.core.var(py, type_code, size, arraysize, outconverter)
            }

            #[pyo3(signature = (*sizes))]
            pub fn setinputsizes(&self, sizes: &::pyo3::Bound<'_, ::pyo3::types::PyTuple>) {
                let _ = sizes;
            }

            #[pyo3(signature = (size, column = None))]
            pub fn setoutputsize(
                &self,
                size: &::pyo3::Bound<'_, ::pyo3::PyAny>,
                column: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
            ) {
                let _ = (size, column);
            }

            $($extra)*
        }
    };
}

mod asynch;
mod binds;
mod callable;
mod reply;
mod sync;
#[cfg(test)]
mod tests;

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};
#[cfg(test)]
use vertebra_db::py_cursor::rows_to_tuples;
use vertebra_db::py_cursor::{
    BufferedCursorState, BufferedExecutingGuard, CursorResultState, lock_state,
};
#[cfg(test)]
use vertebra_db::py_errors::cursor_programming_err;
pub(crate) use vertebra_db::py_errors::{cursor_interface_err, cursor_not_supported_err};
use vertebra_db::py_errors::{instantiate_db_exc, resolve_db_exceptions};

pub use asynch::AsyncOracleCursor;
pub use binds::OracleOutBindVar;
use binds::coerce_bind_seq;
#[cfg(test)]
use binds::{OutBindVars, coerce_bind_args, prepare_bind_args_and_out_binds};
use callable::{PreparedCallable, prepare_callable};
#[cfg(test)]
use callable::{build_callfunc_result, build_callproc_result, validate_oracle_callable_name};
#[cfg(test)]
pub(crate) use reply::{
    BuiltReply, build_reply, reply_dicts, reply_dml, reply_first_value, reply_rows_and_names,
};
pub(crate) use reply::{
    PreparedExecute, ReplyShape, prepare_execute, prepare_execute_with_suspend,
    run_single_call_sync, shape_reply, spawn_single_call,
};
use reply::{ReplyContext, store_built_reply, store_rowcount_reply};
#[cfg(test)]
use reply::{build_execute_command, cells_to_tuple, describe_columns, store_reply};
pub use sync::SyncOracleCursor;

use crate::client::{BindArgs, OracleWorkerHandle, StatementFacts, WorkerReply, statement_facts};
use crate::errors::OracleError;
use crate::types::OracleValueOptions;

/// Build a `NotFoundError` from the shared exception cache in `vertebra_db::py_errors`.
pub(crate) fn cursor_not_found_err(py: Python<'_>, message: &str) -> PyErr {
    match resolve_db_exceptions(py) {
        Ok(types) => instantiate_db_exc(py, &types.not_found, message, None, None, false),
        Err(py_err) => py_err,
    }
}

/// Buffered result and PEP 249 state shared by `SyncOracleCursor` and `AsyncOracleCursor`.
pub(crate) struct CursorState {
    pub(crate) buf: BufferedCursorState,
    pub(crate) touches_session_context: bool,
    pub(crate) out_binds: Option<Py<PyAny>>,
    pub(crate) rowfactory: Option<Py<PyAny>>,
}

impl Deref for CursorState {
    type Target = BufferedCursorState;

    fn deref(&self) -> &Self::Target {
        &self.buf
    }
}

impl DerefMut for CursorState {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.buf
    }
}

impl CursorState {
    /// Construct a fresh, open cursor state with `rowcount = -1` and `arraysize = 1`.
    pub(crate) fn new() -> Self {
        Self {
            buf: BufferedCursorState::new(),
            touches_session_context: false,
            out_binds: None,
            rowfactory: None,
        }
    }

    /// Clear buffered rows and reset statement metadata after a failed call or `close()`.
    pub(crate) fn clear_result(&mut self) {
        self.buf.clear_result();
        self.touches_session_context = false;
        self.out_binds = None;
    }

    /// Replace the buffered result set and update statement attributes.
    pub(crate) fn store(
        &mut self,
        description: Option<Py<PyTuple>>,
        rows: Vec<Py<PyTuple>>,
        rowcount: i64,
        lastrowid: Option<Py<PyAny>>,
    ) {
        self.buf.store(description, rows, rowcount, lastrowid);
        self.out_binds = None;
    }

    /// Close the cursor idempotently and release buffered rows.
    pub(crate) fn close(&mut self) {
        self.buf.close();
        self.touches_session_context = false;
        self.out_binds = None;
        self.rowfactory = None;
    }
}

impl CursorResultState for CursorState {
    fn clear_result(&mut self) {
        CursorState::clear_result(self);
    }
}

fn apply_rowfactory_to_list(
    py: Python<'_>,
    rows: Py<PyList>,
    factory: Option<Py<PyAny>>,
) -> PyResult<Py<PyList>> {
    let Some(rf) = factory else {
        return Ok(rows);
    };
    let rf_bound = rf.bind(py);
    let list_bound = rows.bind(py);
    let mut mapped = Vec::with_capacity(list_bound.len());
    for item in list_bound.iter() {
        let tuple = item.cast::<PyTuple>()?;
        mapped.push(rf_bound.call1(tuple)?);
    }
    Ok(PyList::new(py, mapped)?.unbind())
}

/// Shared non-I/O cursor state, PEP 249 accessors, bind preparation, and reply settling
/// owned by both [`SyncOracleCursor`] and [`AsyncOracleCursor`].
struct OracleCursorCore {
    worker: Arc<OracleWorkerHandle>,
    options: OracleValueOptions,
    lowercase: bool,
    lazy_begin: bool,
    state: Arc<Mutex<CursorState>>,
}

impl OracleCursorCore {
    fn new(
        worker: Arc<OracleWorkerHandle>,
        options: OracleValueOptions,
        lowercase: bool,
        lazy_begin: bool,
    ) -> Self {
        Self {
            worker,
            options,
            lowercase,
            lazy_begin,
            state: Arc::new(Mutex::new(CursorState::new())),
        }
    }

    fn ensure_open(&self, py: Python<'_>) -> PyResult<()> {
        lock_state(&self.state).ensure_open(py)
    }

    fn clear_on_error(&self, err: PyErr) -> PyErr {
        lock_state(&self.state).clear_result();
        err
    }

    fn set_rowfactory(&self, value: Option<Bound<'_, PyAny>>) -> PyResult<()> {
        match value {
            None => {
                lock_state(&self.state).rowfactory = None;
                Ok(())
            }
            Some(cb) => {
                if !cb.is_callable() {
                    return Err(PyTypeError::new_err("rowfactory must be callable or None"));
                }
                lock_state(&self.state).rowfactory = Some(cb.unbind());
                Ok(())
            }
        }
    }

    fn begin_statement(&self, py: Python<'_>) -> PyResult<()> {
        let mut state = lock_state(&self.state);
        state.ensure_open(py)?;
        state.rowfactory = None;
        Ok(())
    }

    fn prepare_execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        out_binds: Option<&Bound<'_, PyAny>>,
        suspend_on_success: bool,
    ) -> PyResult<PreparedExecute> {
        prepare_execute_with_suspend(
            py,
            sql,
            params,
            out_binds,
            self.options,
            self.lowercase,
            suspend_on_success,
        )
        .map_err(|err| self.clear_on_error(err))
    }

    fn prepare_executemany(
        &self,
        py: Python<'_>,
        sql: &str,
        seq_of_params: &Bound<'_, PyAny>,
    ) -> PyResult<(Vec<BindArgs>, StatementFacts)> {
        let params_seq = coerce_bind_seq(py, seq_of_params, self.options)
            .map_err(|err| self.clear_on_error(err))?;
        Ok((params_seq, statement_facts(sql)))
    }

    fn prepare_callable(
        &self,
        py: Python<'_>,
        name: &str,
        return_type: Option<&Bound<'_, PyAny>>,
        parameters: Option<&Bound<'_, PyAny>>,
        keyword_parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PreparedCallable> {
        prepare_callable(
            py,
            name,
            return_type,
            parameters,
            keyword_parameters,
            self.options,
            self.lowercase,
        )
        .map_err(|err| self.clear_on_error(err))
    }

    fn store_empty_executemany(&self, py: Python<'_>, facts: StatementFacts) -> PyResult<()> {
        let mut state = lock_state(&self.state);
        state.ensure_open(py)?;
        state.store(None, Vec::new(), 0, None);
        state.touches_session_context = facts.touches_session_context;
        Ok(())
    }

    fn settle_sync_reply(
        &self,
        py: Python<'_>,
        result: Result<WorkerReply, OracleError>,
        ctx: ReplyContext,
    ) -> PyResult<Option<Py<PyAny>>> {
        let reply = match result {
            Ok(reply) => reply,
            Err(err) => {
                lock_state(&self.state).clear_result();
                return Err(err.to_py_err(py));
            }
        };
        let closed = {
            let mut state = lock_state(&self.state);
            if state.closed {
                state.clear_result();
                true
            } else {
                false
            }
        };
        if closed {
            return Ok(None);
        }
        let built = match ctx.build(py, reply) {
            Ok(built) => built,
            Err(err) => {
                lock_state(&self.state).clear_result();
                return Err(err);
            }
        };
        let mut state = lock_state(&self.state);
        if state.closed {
            state.clear_result();
            Ok(None)
        } else {
            store_built_reply(&mut state, built);
            Ok(state.out_binds.as_ref().map(|ob| ob.clone_ref(py)))
        }
    }

    fn settle_sync_executemany(
        &self,
        py: Python<'_>,
        result: Result<WorkerReply, OracleError>,
        facts: StatementFacts,
    ) -> PyResult<()> {
        let mut state = lock_state(&self.state);
        match result {
            Ok(reply) => {
                store_rowcount_reply(&mut state, reply, facts);
                Ok(())
            }
            Err(err) => {
                state.clear_result();
                Err(err.to_py_err(py))
            }
        }
    }

    fn settle_async_reply(
        py: Python<'_>,
        reply: WorkerReply,
        guard: BufferedExecutingGuard<CursorState>,
        ctx: ReplyContext,
    ) -> PyResult<Option<Py<PyAny>>> {
        if guard.with_state(|s| s.closed) {
            guard.clear_and_settle();
            return Ok(None);
        }
        let built = match ctx.build(py, reply) {
            Ok(built) => built,
            Err(err) => {
                guard.clear_and_settle();
                return Err(err);
            }
        };
        let mut out_binds_snapshot = None;
        guard.settle_with(|state| {
            if state.closed {
                state.clear_result();
            } else {
                store_built_reply(state, built);
                out_binds_snapshot = state.out_binds.as_ref().map(|ob| ob.clone_ref(py));
            }
            Ok(())
        })?;
        Ok(out_binds_snapshot)
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let (row_opt, factory) = {
            let mut state = lock_state(&self.state);
            let row = state.fetchone(py)?;
            let factory = state.rowfactory.as_ref().map(|rf| rf.clone_ref(py));
            (row, factory)
        };
        match (row_opt, factory) {
            (Some(row), Some(rf)) => Ok(Some(rf.bind(py).call1(row.bind(py))?.unbind())),
            (Some(row), None) => Ok(Some(row.into_any())),
            (None, _) => Ok(None),
        }
    }

    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        let (rows, factory) = {
            let mut state = lock_state(&self.state);
            let rows = state.fetchmany(py, size)?;
            let factory = state.rowfactory.as_ref().map(|rf| rf.clone_ref(py));
            (rows, factory)
        };
        apply_rowfactory_to_list(py, rows, factory)
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let (rows, factory) = {
            let mut state = lock_state(&self.state);
            let rows = state.fetchall(py)?;
            let factory = state.rowfactory.as_ref().map(|rf| rf.clone_ref(py));
            (rows, factory)
        };
        apply_rowfactory_to_list(py, rows, factory)
    }

    fn var(
        &self,
        py: Python<'_>,
        type_code: Py<PyAny>,
        size: i64,
        arraysize: i64,
        outconverter: Option<Py<PyAny>>,
    ) -> PyResult<OracleOutBindVar> {
        self.ensure_open(py)?;
        OracleOutBindVar::new(py, type_code, size, arraysize, outconverter)
    }

    fn close(&self) {
        lock_state(&self.state).close();
    }
}

/// Register cursor classes on the `vertebra.db.adapters.oracle._native` Python module.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncOracleCursor>()?;
    m.add_class::<AsyncOracleCursor>()?;
    Ok(())
}
