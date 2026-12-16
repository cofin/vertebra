//! PyO3 cursor bindings for `SyncSQLiteCursor` and `AsyncSQLiteCursor`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, ready_ok, spawn_blocking_completion_with_cancel,
};

use crate::client::{SQLITE_COMPLETION_DRAINER_ATTR, extract_params_sequence};
use crate::errors::SqliteClientError;
use crate::value::{BoundParams, SqliteValue, StatementOutcome};
use crate::worker::SqlitePool;

/// Reason a cursor rejects a call because of its own state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CursorStateError {
    Closed,
    InvalidArraysize,
    NegativeFetchSize,
}

/// Buffered result and PEP 249 attributes shared by the sync and async cursors.
struct CursorState {
    closed: bool,
    columns: Option<Arc<[String]>>,
    description: Option<Py<PyTuple>>,
    rows: VecDeque<Vec<SqliteValue>>,
    rowcount: i64,
    lastrowid: Option<i64>,
    arraysize: usize,
}

impl CursorState {
    fn new() -> Self {
        Self {
            closed: false,
            columns: None,
            description: None,
            rows: VecDeque::new(),
            rowcount: -1,
            lastrowid: None,
            arraysize: 1,
        }
    }

    fn require_open(&self) -> Result<(), CursorStateError> {
        if self.closed {
            Err(CursorStateError::Closed)
        } else {
            Ok(())
        }
    }

    /// Replace the buffered result with `outcome` and drop the cached description.
    fn install(&mut self, outcome: StatementOutcome) {
        self.columns = outcome.columns;
        self.description = None;
        self.rows = VecDeque::from(outcome.rows);
        self.rowcount = outcome.rowcount;
        self.lastrowid = outcome.lastrowid;
    }

    /// Drop the buffered result and reset the statement attributes.
    fn clear_result(&mut self) {
        self.columns = None;
        self.description = None;
        self.rows = VecDeque::new();
        self.rowcount = -1;
        self.lastrowid = None;
    }

    fn take_one(&mut self) -> Result<Option<Vec<SqliteValue>>, CursorStateError> {
        self.require_open()?;
        Ok(self.rows.pop_front())
    }

    fn take_many(&mut self, size: Option<i64>) -> Result<Vec<Vec<SqliteValue>>, CursorStateError> {
        self.require_open()?;
        let wanted = match size {
            None => self.arraysize,
            Some(n) => usize::try_from(n).map_err(|_| CursorStateError::NegativeFetchSize)?,
        };
        let count = wanted.min(self.rows.len());
        Ok(self.rows.drain(..count).collect())
    }

    fn take_all(&mut self) -> Result<Vec<Vec<SqliteValue>>, CursorStateError> {
        self.require_open()?;
        Ok(std::mem::take(&mut self.rows).into())
    }

    fn set_arraysize(&mut self, value: i64) -> Result<(), CursorStateError> {
        match usize::try_from(value) {
            Ok(size) if size >= 1 => {
                self.arraysize = size;
                Ok(())
            }
            _ => Err(CursorStateError::InvalidArraysize),
        }
    }

    /// Close the cursor; a second call changes nothing.
    fn close(&mut self) {
        self.closed = true;
        self.clear_result();
    }
}

fn cursor_state_err(py: Python<'_>, err: CursorStateError) -> PyErr {
    let programming = |message: &str| SqliteClientError::programming_with_state(message, None);
    let client_err = match err {
        CursorStateError::Closed => SqliteClientError::InvalidInput("cursor is closed".to_string()),
        CursorStateError::InvalidArraysize => programming("arraysize must be at least 1"),
        CursorStateError::NegativeFetchSize => programming("fetchmany size must not be negative"),
    };
    client_err.into_py_err(py)
}

fn row_to_py_tuple<'py>(py: Python<'py>, row: Vec<SqliteValue>) -> PyResult<Bound<'py, PyTuple>> {
    PyTuple::new(py, row.into_iter().map(|value| value.into_py(py)))
}

pub(crate) fn rows_to_py_list<'py>(
    py: Python<'py>,
    rows: Vec<Vec<SqliteValue>>,
) -> PyResult<Bound<'py, PyList>> {
    let tuples = rows
        .into_iter()
        .map(|row| row_to_py_tuple(py, row))
        .collect::<PyResult<Vec<_>>>()?;
    PyList::new(py, tuples)
}

fn description_tuple<'py>(py: Python<'py>, columns: &[String]) -> PyResult<Bound<'py, PyTuple>> {
    let entries = columns
        .iter()
        .map(|name| {
            let name_obj = name.as_str().into_pyobject(py)?.into_any().unbind();
            PyTuple::new(
                py,
                [
                    name_obj,
                    py.None(),
                    py.None(),
                    py.None(),
                    py.None(),
                    py.None(),
                    py.None(),
                ],
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    PyTuple::new(py, entries)
}

/// Held execute lock that can cross the `py.detach` boundary.
///
/// A `parking_lot` guard is not `Send`, so it cannot be returned from a detached closure.
/// This gate takes the lock while detached and releases it on drop, after the caller has
/// installed or cleared the result with the interpreter attached.
struct ExecuteGate<'a>(&'a Mutex<()>);

impl<'a> ExecuteGate<'a> {
    fn acquire(lock: &'a Mutex<()>) -> Self {
        std::mem::forget(lock.lock());
        Self(lock)
    }
}

impl Drop for ExecuteGate<'_> {
    fn drop(&mut self) {
        // SAFETY: `acquire` locked this mutex and forgot its guard, so this gate owns the lock.
        unsafe { self.0.force_unlock() }
    }
}

/// Synchronous PEP 249 cursor over a native SQLite worker pool.
#[pyclass(name = "SyncSQLiteCursor", frozen, immutable_type, weakref)]
pub struct SyncSQLiteCursor {
    pool: Arc<SqlitePool>,
    state: Mutex<CursorState>,
    execute_lock: Mutex<()>,
    lazy_begin: bool,
}

impl SyncSQLiteCursor {
    pub(crate) fn new(pool: Arc<SqlitePool>, lazy_begin: bool) -> Self {
        Self {
            pool,
            state: Mutex::new(CursorState::new()),
            execute_lock: Mutex::new(()),
            lazy_begin,
        }
    }

    fn require_open(&self, py: Python<'_>) -> PyResult<()> {
        self.state
            .lock()
            .require_open()
            .map_err(|e| cursor_state_err(py, e))
    }

    /// Clear the buffered result and convert `err` for raising.
    fn fail(&self, py: Python<'_>, err: SqliteClientError) -> PyErr {
        self.state.lock().clear_result();
        err.into_py_err(py)
    }

    /// Run one statement call under the execute lock and leave its outcome on the cursor.
    ///
    /// The execute lock is taken with the interpreter detached and released after the
    /// result is installed or cleared. The state lock is taken only after re-attaching.
    fn run_and_install<F>(&self, py: Python<'_>, begin: bool, run: F) -> PyResult<()>
    where
        F: FnOnce(&SqlitePool) -> Result<StatementOutcome, SqliteClientError> + Send,
    {
        let pool = &self.pool;
        let execute_lock = &self.execute_lock;
        let (gate, result) = py.detach(move || {
            let gate = ExecuteGate::acquire(execute_lock);
            let result = if begin && !pool.in_transaction() {
                pool.begin("IMMEDIATE".to_string()).and_then(|()| run(pool))
            } else {
                run(pool)
            };
            (gate, result)
        });
        let mut state = self.state.lock();
        let raised = match result {
            Ok(outcome) => {
                if state.closed {
                    state.clear_result();
                } else {
                    state.install(outcome);
                }
                None
            }
            Err(err) => {
                state.clear_result();
                Some(err)
            }
        };
        drop(state);
        drop(gate);
        raised.map_or(Ok(()), |err| Err(err.into_py_err(py)))
    }
}

#[pymethods]
impl SyncSQLiteCursor {
    #[getter]
    pub fn description(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        let columns = {
            let state = self.state.lock();
            if let Some(cached) = &state.description {
                return Ok(Some(cached.clone_ref(py)));
            }
            match &state.columns {
                Some(columns) => columns.clone(),
                None => return Ok(None),
            }
        };
        let built = description_tuple(py, &columns)?.unbind();
        let mut state = self.state.lock();
        if let Some(cached) = &state.description {
            return Ok(Some(cached.clone_ref(py)));
        }
        if state.columns.as_deref() == Some(&*columns) {
            state.description = Some(built.clone_ref(py));
        }
        Ok(Some(built))
    }

    #[getter]
    pub fn rowcount(&self) -> i64 {
        self.state.lock().rowcount
    }

    #[getter]
    pub fn lastrowid(&self) -> Option<i64> {
        self.state.lock().lastrowid
    }

    #[getter]
    pub fn arraysize(&self) -> usize {
        self.state.lock().arraysize
    }

    #[setter]
    pub fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        self.state
            .lock()
            .set_arraysize(value)
            .map_err(|e| cursor_state_err(py, e))
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        this.require_open(py)?;
        let bound = BoundParams::from_py(params).map_err(|e| this.fail(py, e))?;
        let begin = this.lazy_begin && this.pool.statement_facts(sql).needs_lazy_begin;
        this.run_and_install(py, begin, move |pool| pool.run(sql, bound))?;
        Ok(slf.clone())
    }

    pub fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        this.require_open(py)?;
        let params_seq = extract_params_sequence(seq_of_params).map_err(|e| this.fail(py, e))?;
        let begin = this.lazy_begin && !params_seq.is_empty();
        let sql_owned = sql.to_string();
        this.run_and_install(py, begin, move |pool| pool.run_many(sql_owned, params_seq))?;
        Ok(slf.clone())
    }

    pub fn fetchone<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let row = self
            .state
            .lock()
            .take_one()
            .map_err(|e| cursor_state_err(py, e))?;
        row.map(|values| row_to_py_tuple(py, values)).transpose()
    }

    #[pyo3(signature = (size = None))]
    pub fn fetchmany<'py>(
        &self,
        py: Python<'py>,
        size: Option<i64>,
    ) -> PyResult<Bound<'py, PyList>> {
        let rows = self
            .state
            .lock()
            .take_many(size)
            .map_err(|e| cursor_state_err(py, e))?;
        rows_to_py_list(py, rows)
    }

    pub fn fetchall<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let rows = self
            .state
            .lock()
            .take_all()
            .map_err(|e| cursor_state_err(py, e))?;
        rows_to_py_list(py, rows)
    }

    pub fn close(&self) {
        self.state.lock().close();
    }

    pub fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __exit__(
        &self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        self.close();
        false
    }
}

/// In-flight marker of one async cursor statement.
///
/// The guard travels with the task output into the completion mapper, which installs or
/// clears the result through `settle_with`. A guard dropped unsettled (cancelled awaitable,
/// panicked task, failed bind, or failed spawn) clears the result itself. The in-flight flag
/// is released last, so a later statement never races this one for the cursor state.
struct ExecutingGuard {
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
    settled: AtomicBool,
}

impl ExecutingGuard {
    fn settle_with(&self, apply: impl FnOnce(&mut CursorState)) {
        let mut state = self.state.lock();
        // Cancellation and completion race to settle one statement. A late completion
        // must never overwrite a result from a subsequent execute on the same cursor.
        if !self.settled.swap(true, Ordering::AcqRel) {
            apply(&mut state);
            self.executing.store(false, Ordering::Release);
        }
    }
}

impl Drop for ExecutingGuard {
    fn drop(&mut self) {
        if !self.settled.load(Ordering::Acquire) {
            self.settle_with(CursorState::clear_result);
        }
    }
}

/// Awaitable PEP 249-shaped cursor over a native SQLite worker pool.
#[pyclass(name = "AsyncSQLiteCursor", frozen, immutable_type, weakref)]
pub struct AsyncSQLiteCursor {
    pool: Arc<SqlitePool>,
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
    lazy_begin: bool,
}

impl AsyncSQLiteCursor {
    pub(crate) fn new(pool: Arc<SqlitePool>, lazy_begin: bool) -> Self {
        Self {
            pool,
            state: Arc::new(Mutex::new(CursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
            lazy_begin,
        }
    }

    /// Check that the cursor is open and idle, then mark it in flight.
    fn begin_statement(&self, py: Python<'_>) -> PyResult<ExecutingGuard> {
        self.state
            .lock()
            .require_open()
            .map_err(|e| cursor_state_err(py, e))?;
        if self
            .executing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(
                SqliteClientError::InvalidInput("cursor is already executing".to_string())
                    .into_py_err(py),
            );
        }
        Ok(ExecutingGuard {
            state: Arc::clone(&self.state),
            executing: Arc::clone(&self.executing),
            settled: AtomicBool::new(false),
        })
    }

    /// Spawn one statement call and resolve its awaitable to the cursor object.
    ///
    /// Cancelling the awaitable interrupts the operation and clears the result at once;
    /// the completion mapper does not run for a cancelled awaitable.
    fn spawn_statement<'py, F>(
        slf: &Bound<'py, Self>,
        guard: ExecutingGuard,
        begin: bool,
        run: F,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        F: FnOnce(&SqlitePool, u64) -> Result<StatementOutcome, SqliteClientError> + Send + 'static,
    {
        let this = slf.get();
        let pool = Arc::clone(&this.pool);
        // BEGIN and the statement each claim a worker slot. Keep the statement
        // cancellable across the handoff even when BEGIN has already returned.
        let begin_id = begin.then(|| pool.next_op_id());
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);
        let cursor = slf.clone().unbind();
        let guard = Arc::new(guard);
        let cancel_guard = Arc::clone(&guard);
        spawn_blocking_completion_with_cancel(
            slf.py(),
            move || {
                let result = (|| {
                    if let Some(id) = begin_id {
                        if pool.in_transaction() {
                            pool.discard_op(id);
                        } else {
                            pool.begin_with_op_id(id, "IMMEDIATE".to_string())
                                .inspect_err(|_| pool.discard_op(op_id))?;
                        }
                    }
                    run(&pool, op_id)
                })();
                match result {
                    Ok(outcome) => Ok((outcome, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |_py, (outcome, guard): (StatementOutcome, Arc<ExecutingGuard>)| {
                guard.settle_with(|state| {
                    if state.closed {
                        state.clear_result();
                    } else {
                        state.install(outcome);
                    }
                });
                Ok(cursor.into_any())
            },
            |py, (err, guard): (SqliteClientError, Arc<ExecutingGuard>)| {
                guard.settle_with(CursorState::clear_result);
                err.into_py_err(py)
            },
            move || {
                cancel_pool.cancel_operation(op_id);
                if let Some(id) = begin_id {
                    cancel_pool.cancel_operation(id);
                }
                cancel_guard.settle_with(CursorState::clear_result);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
        .inspect_err(|_| {
            this.pool.discard_op(op_id);
            if let Some(id) = begin_id {
                this.pool.discard_op(id);
            }
        })
    }
}

#[pymethods]
impl AsyncSQLiteCursor {
    #[getter]
    pub fn description(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        let columns = {
            let state = self.state.lock();
            if let Some(cached) = &state.description {
                return Ok(Some(cached.clone_ref(py)));
            }
            match &state.columns {
                Some(columns) => columns.clone(),
                None => return Ok(None),
            }
        };
        let built = description_tuple(py, &columns)?.unbind();
        let mut state = self.state.lock();
        if let Some(cached) = &state.description {
            return Ok(Some(cached.clone_ref(py)));
        }
        if state.columns.as_deref() == Some(&*columns) {
            state.description = Some(built.clone_ref(py));
        }
        Ok(Some(built))
    }

    #[getter]
    pub fn rowcount(&self) -> i64 {
        self.state.lock().rowcount
    }

    #[getter]
    pub fn lastrowid(&self) -> Option<i64> {
        self.state.lock().lastrowid
    }

    #[getter]
    pub fn arraysize(&self) -> usize {
        self.state.lock().arraysize
    }

    #[setter]
    pub fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        self.state
            .lock()
            .set_arraysize(value)
            .map_err(|e| cursor_state_err(py, e))
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        let guard = this.begin_statement(py)?;
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let begin = this.lazy_begin && this.pool.statement_facts(sql).needs_lazy_begin;
        let sql_owned = sql.to_string();
        Self::spawn_statement(slf, guard, begin, move |pool, op_id| {
            pool.run_with_op_id(op_id, &sql_owned, bound)
        })
    }

    pub fn executemany<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        let guard = this.begin_statement(py)?;
        let params_seq = extract_params_sequence(seq_of_params).map_err(|e| e.into_py_err(py))?;
        let begin = this.lazy_begin && !params_seq.is_empty();
        let sql_owned = sql.to_string();
        Self::spawn_statement(slf, guard, begin, move |pool, op_id| {
            pool.run_many_with_op_id(op_id, sql_owned, params_seq)
        })
    }

    pub fn fetchone(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let row = self
            .state
            .lock()
            .take_one()
            .map_err(|e| cursor_state_err(py, e))?;
        let value = match row {
            Some(values) => row_to_py_tuple(py, values)?.into_any().unbind(),
            None => py.None(),
        };
        ready_ok(py, value)
    }

    #[pyo3(signature = (size = None))]
    pub fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<ReadyAwaitable>> {
        let rows = self
            .state
            .lock()
            .take_many(size)
            .map_err(|e| cursor_state_err(py, e))?;
        let value = rows_to_py_list(py, rows)?.into_any().unbind();
        ready_ok(py, value)
    }

    pub fn fetchall(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let rows = self
            .state
            .lock()
            .take_all()
            .map_err(|e| cursor_state_err(py, e))?;
        let value = rows_to_py_list(py, rows)?.into_any().unbind();
        ready_ok(py, value)
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        self.state.lock().close();
        ready_ok(py, py.None())
    }

    pub fn __aenter__(slf: &Bound<'_, Self>) -> PyResult<Py<ReadyAwaitable>> {
        ready_ok(slf.py(), slf.clone().into_any().unbind())
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __aexit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<ReadyAwaitable>> {
        self.close(py)
    }
}
