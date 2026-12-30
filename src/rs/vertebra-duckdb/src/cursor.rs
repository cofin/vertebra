//! PEP 249 cursors over the native DuckDB worker pool.
//!
//! [`SyncDuckDBCursor`] buffers one statement result at a time and serializes
//! `execute` / `executemany` calls behind an execute lock taken with the
//! interpreter detached.
//!
//! [`AsyncDuckDBCursor`] shares the same buffered state, returns awaitables from
//! its six methods, and rejects a statement call while another is in flight.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use duckdb::types::Value as DuckValue;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, ready_ok, spawn_blocking_completion_with_cancel,
};
pub(crate) use vertebra_db::py_cursor::names_to_py_tuple;
use vertebra_db::py_cursor::{
    build_description_7tuple, lock_state, names_to_py_list, rows_to_structs_or_raw,
};
use vertebra_db::py_errors::{cursor_interface_err, cursor_programming_err};
use vertebra_db::wire_encode::validate_json;

use crate::DUCKDB_COMPLETION_DRAINER_ATTR;
use crate::errors::DuckDBClientError;
use crate::inner::{CancelFlag, ColumnHint, DuckDBInner, StatementOutcome};
use crate::values::{
    DuckPyTypes, duck_py_types, duck_value_to_py_with_hint_and_types, duck_value_to_py_with_types,
    extract_bound_params, extract_parameter_sets,
};

/// Reason a cursor rejects a call because of its own state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CursorStateError {
    Closed,
    InvalidArraysize,
    NegativeFetchSize,
}

type SharedColumnHints = Option<Arc<[ColumnHint]>>;

/// Buffered result and PEP 249 attributes of one cursor.
pub(crate) struct CursorState {
    closed: bool,
    columns: Option<Vec<String>>,
    column_hints: SharedColumnHints,
    description: Option<Py<PyTuple>>,
    rows: VecDeque<Vec<DuckValue>>,
    rowcount: i64,
    arraysize: usize,
}

impl CursorState {
    pub(crate) const fn new() -> Self {
        Self {
            closed: false,
            columns: None,
            column_hints: None,
            description: None,
            rows: VecDeque::new(),
            rowcount: -1,
            arraysize: 1,
        }
    }

    pub(crate) const fn require_open(&self) -> Result<(), CursorStateError> {
        if self.closed {
            Err(CursorStateError::Closed)
        } else {
            Ok(())
        }
    }

    /// Replace the buffered result with `outcome` and drop the cached description.
    pub(crate) fn install(&mut self, outcome: StatementOutcome) {
        self.columns = outcome.columns;
        self.column_hints = if outcome.column_hints.is_empty() {
            None
        } else {
            Some(Arc::from(outcome.column_hints))
        };
        self.description = None;
        self.rows = VecDeque::from(outcome.rows);
        self.rowcount = outcome.rowcount;
    }

    /// Drop the buffered result and reset the statement attributes.
    pub(crate) fn clear_result(&mut self) {
        self.columns = None;
        self.column_hints = None;
        self.description = None;
        self.rows = VecDeque::new();
        self.rowcount = -1;
    }

    pub(crate) fn take_one(
        &mut self,
    ) -> Result<(Option<Vec<DuckValue>>, SharedColumnHints), CursorStateError> {
        self.require_open()?;
        Ok((self.rows.pop_front(), self.column_hints.clone()))
    }

    pub(crate) fn take_many(
        &mut self,
        size: Option<i64>,
    ) -> Result<(Vec<Vec<DuckValue>>, SharedColumnHints), CursorStateError> {
        self.require_open()?;
        let wanted = match size {
            None => self.arraysize,
            Some(n) => usize::try_from(n).map_err(|_| CursorStateError::NegativeFetchSize)?,
        };
        let count = wanted.min(self.rows.len());
        Ok((
            self.rows.drain(..count).collect(),
            self.column_hints.clone(),
        ))
    }

    pub(crate) fn take_all(
        &mut self,
    ) -> Result<(Vec<Vec<DuckValue>>, SharedColumnHints), CursorStateError> {
        self.require_open()?;
        Ok((
            std::mem::take(&mut self.rows).into(),
            self.column_hints.clone(),
        ))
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
    pub(crate) fn close(&mut self) {
        self.closed = true;
        self.clear_result();
    }
}

pub(crate) fn cursor_state_err(py: Python<'_>, err: CursorStateError) -> PyErr {
    match err {
        CursorStateError::Closed => cursor_interface_err(py, "cursor is closed"),
        CursorStateError::InvalidArraysize => {
            cursor_programming_err(py, "arraysize must be at least 1")
        }
        CursorStateError::NegativeFetchSize => {
            cursor_programming_err(py, "fetchmany size must not be negative")
        }
    }
}

pub(crate) fn cell_to_py(
    py: Python<'_>,
    column_hints: &[ColumnHint],
    idx: usize,
    value: &DuckValue,
) -> PyResult<Py<PyAny>> {
    let types = duck_py_types(py)?;
    cell_to_py_with_types(py, column_hints, idx, value, types)
}

fn cell_to_py_with_types(
    py: Python<'_>,
    column_hints: &[ColumnHint],
    idx: usize,
    value: &DuckValue,
    types: &DuckPyTypes,
) -> PyResult<Py<PyAny>> {
    static UUID_TYPE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    match column_hints.get(idx).unwrap_or(&ColumnHint::Plain) {
        ColumnHint::Uuid => match value {
            DuckValue::Text(text) => {
                let uuid_cls = UUID_TYPE.import(py, "uuid", "UUID")?;
                Ok(uuid_cls.call1((text.as_str(),))?.unbind())
            }
            DuckValue::Blob(bytes) if bytes.len() == 16 => {
                let uuid_cls = UUID_TYPE.import(py, "uuid", "UUID")?;
                let kwargs = PyDict::new(py);
                kwargs.set_item("bytes", PyBytes::new(py, bytes))?;
                Ok(uuid_cls.call((), Some(&kwargs))?.unbind())
            }
            _ => duck_value_to_py_with_types(py, value, false, types),
        },
        hint => duck_value_to_py_with_hint_and_types(py, value, hint, types),
    }
}

pub(crate) fn row_to_py_tuple<'py>(
    py: Python<'py>,
    row: Vec<DuckValue>,
    column_hints: &[ColumnHint],
) -> PyResult<Bound<'py, PyTuple>> {
    let types = duck_py_types(py)?;
    row_to_py_tuple_with_types(py, row, column_hints, types)
}

fn row_to_py_tuple_with_types<'py>(
    py: Python<'py>,
    row: Vec<DuckValue>,
    column_hints: &[ColumnHint],
    types: &DuckPyTypes,
) -> PyResult<Bound<'py, PyTuple>> {
    let values = row
        .iter()
        .enumerate()
        .map(|(idx, value)| cell_to_py_with_types(py, column_hints, idx, value, types))
        .collect::<PyResult<Vec<_>>>()?;
    PyTuple::new(py, values)
}

pub(crate) fn rows_to_py_list<'py>(
    py: Python<'py>,
    rows: Vec<Vec<DuckValue>>,
    column_hints: &[ColumnHint],
) -> PyResult<Bound<'py, PyList>> {
    let types = duck_py_types(py)?;
    let tuples = rows
        .into_iter()
        .map(|row| row_to_py_tuple_with_types(py, row, column_hints, types))
        .collect::<PyResult<Vec<_>>>()?;
    PyList::new(py, tuples)
}

#[derive(Clone, Copy)]
pub(crate) enum JsonDecodeMode {
    Decode,
    Raw,
}

impl JsonDecodeMode {
    pub(crate) fn parse(mode: &str) -> PyResult<Self> {
        match mode {
            "decode" => Ok(Self::Decode),
            "raw" => Ok(Self::Raw),
            _ => Err(PyValueError::new_err(
                "json_decode_mode must be 'decode' or 'raw'",
            )),
        }
    }

    pub(crate) fn cell(
        self,
        py: Python<'_>,
        column_hints: &[ColumnHint],
        idx: usize,
        value: &DuckValue,
    ) -> PyResult<Py<PyAny>> {
        let types = duck_py_types(py)?;
        self.cell_with_types(py, column_hints, idx, value, types)
    }

    fn cell_with_types(
        self,
        py: Python<'_>,
        column_hints: &[ColumnHint],
        idx: usize,
        value: &DuckValue,
        types: &DuckPyTypes,
    ) -> PyResult<Py<PyAny>> {
        static RAW: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        static DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        if let DuckValue::Text(text) = value
            && column_hints.get(idx) == Some(&ColumnHint::Json)
        {
            let convert = match self {
                Self::Decode => DECODE.import(py, "vertebra.utils.serializers", "decode_json")?,
                Self::Raw => {
                    validate_json(text.as_bytes()).map_err(PyValueError::new_err)?;
                    RAW.import(py, "msgspec", "Raw")?
                }
            };
            return Ok(convert.call1((text.as_bytes(),))?.unbind());
        }
        cell_to_py_with_types(py, column_hints, idx, value, types)
    }
}

pub(crate) fn outcome_to_structs<'py>(
    py: Python<'py>,
    outcome: StatementOutcome,
    schema_type: &Bound<'py, PyAny>,
    mode: JsonDecodeMode,
    return_raw_on_mismatch: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let types = duck_py_types(py)?;
    rows_to_structs_or_raw(
        py,
        outcome.columns.as_deref().unwrap_or_default(),
        &outcome.rows,
        schema_type,
        return_raw_on_mismatch,
        |py, idx, value| mode.cell_with_types(py, &outcome.column_hints, idx, value, types),
    )
}

fn outcome_rows_to_py_list<'py>(
    py: Python<'py>,
    column_count: usize,
    column_hints: &[ColumnHint],
    rows: Vec<Vec<DuckValue>>,
    mode: JsonDecodeMode,
) -> PyResult<Bound<'py, PyList>> {
    if column_hints.is_empty() {
        return rows_to_py_list(py, rows, &[]);
    }
    let types = duck_py_types(py)?;
    let out = PyList::empty(py);
    let mut cells = Vec::with_capacity(column_count);
    for row in rows {
        for (idx, value) in row.iter().enumerate() {
            cells.push(mode.cell_with_types(py, column_hints, idx, value, types)?);
        }
        out.append(PyTuple::new(py, cells.drain(..))?)?;
    }
    Ok(out)
}

pub(crate) fn outcome_to_rows<'py>(
    py: Python<'py>,
    outcome: StatementOutcome,
    mode: JsonDecodeMode,
) -> PyResult<(Bound<'py, PyList>, Bound<'py, PyTuple>)> {
    let Some(columns) = outcome.columns else {
        return Ok((PyList::empty(py), PyTuple::empty(py)));
    };
    let names = names_to_py_tuple(py, &columns)?;
    let rows =
        outcome_rows_to_py_list(py, columns.len(), &outcome.column_hints, outcome.rows, mode)?;
    Ok((rows, names))
}

pub(crate) fn outcome_to_rows_list_names<'py>(
    py: Python<'py>,
    outcome: StatementOutcome,
    mode: JsonDecodeMode,
) -> PyResult<(Bound<'py, PyList>, Bound<'py, PyList>)> {
    let Some(columns) = outcome.columns else {
        return Ok((PyList::empty(py), PyList::empty(py)));
    };
    let names = names_to_py_list(py, &columns)?;
    let rows =
        outcome_rows_to_py_list(py, columns.len(), &outcome.column_hints, outcome.rows, mode)?;
    Ok((rows, names))
}

pub(crate) fn outcome_to_dicts<'py>(
    py: Python<'py>,
    outcome: StatementOutcome,
) -> PyResult<Bound<'py, PyList>> {
    let Some(columns) = outcome.columns else {
        return Ok(PyList::empty(py));
    };
    if outcome.rows.is_empty() {
        return Ok(PyList::empty(py));
    }
    let types = duck_py_types(py)?;
    let keys: Vec<Bound<'py, PyString>> = columns
        .iter()
        .map(|name| PyString::intern(py, name.as_str()))
        .collect();
    let mut dicts = Vec::with_capacity(outcome.rows.len());
    for row in &outcome.rows {
        let dict = PyDict::new(py);
        for (idx, (key, value)) in keys.iter().zip(row.iter()).enumerate() {
            dict.set_item(
                key,
                cell_to_py_with_types(py, &outcome.column_hints, idx, value, types)?,
            )?;
        }
        dicts.push(dict);
    }
    PyList::new(py, dicts)
}

pub(crate) fn outcome_to_value(py: Python<'_>, outcome: StatementOutcome) -> PyResult<Py<PyAny>> {
    if outcome.columns.is_none() {
        return Err(
            DuckDBClientError::NotFound("Query returned no rows".to_string()).into_py_err(py),
        );
    }
    let Some(first_row) = outcome.rows.into_iter().next() else {
        return Err(
            DuckDBClientError::NotFound("Query returned no rows".to_string()).into_py_err(py),
        );
    };
    match first_row.first() {
        Some(value) => cell_to_py(py, &outcome.column_hints, 0, value),
        None => Ok(py.None()),
    }
}

pub(crate) const fn outcome_to_dml(outcome: &StatementOutcome) -> (i64, Option<i64>) {
    let rowcount = if outcome.rowcount < 0 {
        0
    } else {
        outcome.rowcount
    };
    (rowcount, None)
}

pub(crate) fn description_tuple(py: Python<'_>, columns: &[String]) -> PyResult<Py<PyTuple>> {
    build_description_7tuple(py, columns.iter().map(|name| (name.as_str(), None, None)))
}

/// Synchronous PEP 249 cursor over a native DuckDB worker pool.
#[pyclass(name = "SyncDuckDBCursor", frozen, immutable_type, weakref)]
pub struct SyncDuckDBCursor {
    inner: Arc<DuckDBInner>,
    state: Mutex<CursorState>,
    execute_lock: Mutex<()>,
    lazy_begin: bool,
}

impl SyncDuckDBCursor {
    pub(crate) const fn new(inner: Arc<DuckDBInner>, lazy_begin: bool) -> Self {
        Self {
            inner,
            state: Mutex::new(CursorState::new()),
            execute_lock: Mutex::new(()),
            lazy_begin,
        }
    }

    fn state(&self) -> MutexGuard<'_, CursorState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn require_open(&self, py: Python<'_>) -> PyResult<()> {
        self.state()
            .require_open()
            .map_err(|e| cursor_state_err(py, e))
    }

    /// Clear the buffered result and convert `err` for raising.
    fn fail(&self, py: Python<'_>, err: DuckDBClientError) -> PyErr {
        self.state().clear_result();
        err.into_py_err(py)
    }

    /// Run one statement call under the execute lock and leave its outcome on the cursor.
    ///
    /// The execute lock is taken with the interpreter detached and held until the result
    /// is installed or cleared. The cached description is moved out of the state while
    /// detached and dropped only after the interpreter is attached again.
    fn run_and_install<F>(&self, py: Python<'_>, begin: bool, run: F) -> PyResult<()>
    where
        F: FnOnce(&DuckDBInner, &Arc<CancelFlag>) -> Result<StatementOutcome, DuckDBClientError>
            + Send,
    {
        let inner = &self.inner;
        let state_lock = &self.state;
        let execute_lock = &self.execute_lock;
        let cancel_flag = inner.register_cancel_flag();
        let (stale_description, raised) = py.detach(move || {
            let _serial = execute_lock.lock().unwrap_or_else(PoisonError::into_inner);
            let result = if begin && !inner.in_transaction.load(Ordering::Acquire) {
                inner
                    .begin_tx(&cancel_flag)
                    .and_then(|()| run(inner, &cancel_flag))
            } else {
                run(inner, &cancel_flag)
            };
            let mut state = state_lock.lock().unwrap_or_else(PoisonError::into_inner);
            let stale_description = state.description.take();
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
            (stale_description, raised)
        });
        drop(stale_description);
        raised.map_or(Ok(()), |err| Err(err.into_py_err(py)))
    }
}

macro_rules! impl_duckdb_cursor_methods {
    ($ty:ty, { $($extra:tt)* }) => {
        #[pymethods]
        impl $ty {
            #[getter]
            pub fn description(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
                let columns = {
                    let state = self.state();
                    if let Some(cached) = &state.description {
                        return Ok(Some(cached.clone_ref(py)));
                    }
                    match &state.columns {
                        Some(columns) => columns.clone(),
                        None => return Ok(None),
                    }
                };
                let built = description_tuple(py, &columns)?;
                let mut state = self.state();
                if let Some(cached) = &state.description {
                    return Ok(Some(cached.clone_ref(py)));
                }
                if state.columns.as_deref() == Some(columns.as_slice()) {
                    state.description = Some(built.clone_ref(py));
                }
                Ok(Some(built))
            }

            #[getter]
            pub fn rowcount(&self) -> i64 {
                self.state().rowcount
            }

            #[getter]
            pub fn lastrowid(&self) -> Option<i64> {
                None
            }

            #[getter]
            pub fn arraysize(&self) -> usize {
                self.state().arraysize
            }

            #[setter]
            pub fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
                self.state()
                    .set_arraysize(value)
                    .map_err(|e| cursor_state_err(py, e))
            }

            $($extra)*
        }
    };
}

impl_duckdb_cursor_methods!(SyncDuckDBCursor, {
    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, Self>> {
        let py = slf.py();
        let this = slf.get();
        this.require_open(py)?;
        let bound = extract_bound_params(params).map_err(|e| this.fail(py, e))?;
        let sql_owned = sql.to_string();
        this.run_and_install(py, this.lazy_begin, move |inner, cancel_flag| {
            inner.run_statement(sql_owned, bound, cancel_flag)
        })?;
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
        let param_sets = extract_parameter_sets(seq_of_params).map_err(|e| this.fail(py, e))?;
        let begin = this.lazy_begin && !param_sets.is_empty();
        let sql_owned = sql.to_string();
        this.run_and_install(py, begin, move |inner, cancel_flag| {
            if param_sets.is_empty() {
                return Ok(StatementOutcome {
                    columns: None,
                    column_hints: Vec::new(),
                    rows: Vec::new(),
                    rowcount: 0,
                });
            }
            inner.run_statement_many(sql_owned, param_sets, cancel_flag)
        })?;
        Ok(slf.clone())
    }

    pub fn fetchone<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let (row, column_hints) = self
            .state()
            .take_one()
            .map_err(|e| cursor_state_err(py, e))?;
        let hints = column_hints.as_deref().unwrap_or(&[]);
        row.map(|values| row_to_py_tuple(py, values, hints))
            .transpose()
    }

    #[pyo3(signature = (size = None))]
    pub fn fetchmany<'py>(
        &self,
        py: Python<'py>,
        size: Option<i64>,
    ) -> PyResult<Bound<'py, PyList>> {
        let (rows, column_hints) = self
            .state()
            .take_many(size)
            .map_err(|e| cursor_state_err(py, e))?;
        let hints = column_hints.as_deref().unwrap_or(&[]);
        rows_to_py_list(py, rows, hints)
    }

    pub fn fetchall<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let (rows, column_hints) = self
            .state()
            .take_all()
            .map_err(|e| cursor_state_err(py, e))?;
        let hints = column_hints.as_deref().unwrap_or(&[]);
        rows_to_py_list(py, rows, hints)
    }

    pub fn close(&self) {
        self.state().close();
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
});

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
        let mut state = lock_state(&self.state);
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

/// Awaitable PEP 249-shaped cursor over a native DuckDB worker pool.
#[pyclass(name = "AsyncDuckDBCursor", frozen, immutable_type, weakref)]
pub struct AsyncDuckDBCursor {
    inner: Arc<DuckDBInner>,
    state: Arc<Mutex<CursorState>>,
    executing: Arc<AtomicBool>,
    lazy_begin: bool,
}

impl AsyncDuckDBCursor {
    pub(crate) fn new(inner: Arc<DuckDBInner>, lazy_begin: bool) -> Self {
        Self {
            inner,
            state: Arc::new(Mutex::new(CursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
            lazy_begin,
        }
    }

    fn state(&self) -> MutexGuard<'_, CursorState> {
        lock_state(&self.state)
    }

    /// Check that the cursor is open and idle, then mark it in flight.
    fn begin_statement(&self, py: Python<'_>) -> PyResult<ExecutingGuard> {
        self.state()
            .require_open()
            .map_err(|e| cursor_state_err(py, e))?;
        if self
            .executing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(cursor_interface_err(py, "cursor is already executing"));
        }
        Ok(ExecutingGuard {
            state: Arc::clone(&self.state),
            executing: Arc::clone(&self.executing),
            settled: AtomicBool::new(false),
        })
    }

    /// Spawn one statement call and resolve its awaitable to the cursor object.
    ///
    /// Cancelling or dropping the awaitable interrupts only the matching statement.
    fn spawn_statement<'py, F>(
        slf: &Bound<'py, Self>,
        guard: ExecutingGuard,
        begin: bool,
        run: F,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        F: FnOnce(&DuckDBInner, &Arc<CancelFlag>) -> Result<StatementOutcome, DuckDBClientError>
            + Send
            + 'static,
    {
        let inner = Arc::clone(&slf.get().inner);
        let cancel_flag = inner.register_cancel_flag();
        let cancel_inner = Arc::clone(&inner);
        let cancel = Arc::clone(&cancel_flag);
        let cursor = slf.clone().unbind();
        let guard = Arc::new(guard);
        let cancel_guard = Arc::clone(&guard);
        spawn_blocking_completion_with_cancel(
            slf.py(),
            move || {
                let result = (|| {
                    if begin && !inner.in_transaction.load(Ordering::Acquire) {
                        inner.begin_tx(&cancel_flag)?;
                    }
                    run(&inner, &cancel_flag)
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
            |py, (err, guard): (DuckDBClientError, Arc<ExecutingGuard>)| {
                guard.settle_with(CursorState::clear_result);
                err.into_py_err(py)
            },
            move || {
                cancel_inner.interrupt_matching(&cancel);
                cancel_guard.settle_with(CursorState::clear_result);
            },
            DUCKDB_COMPLETION_DRAINER_ATTR,
        )
    }
}

impl_duckdb_cursor_methods!(AsyncDuckDBCursor, {
    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute<'py>(
        slf: &Bound<'py, Self>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py = slf.py();
        let this = slf.get();
        let guard = this.begin_statement(py)?;
        let bound = extract_bound_params(params).map_err(|e| e.into_py_err(py))?;
        let sql_owned = sql.to_string();
        Self::spawn_statement(slf, guard, this.lazy_begin, move |inner, cancel_flag| {
            inner.run_statement(sql_owned, bound, cancel_flag)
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
        let param_sets = extract_parameter_sets(seq_of_params).map_err(|e| e.into_py_err(py))?;
        let begin = this.lazy_begin && !param_sets.is_empty();
        let sql_owned = sql.to_string();
        Self::spawn_statement(slf, guard, begin, move |inner, cancel_flag| {
            if param_sets.is_empty() {
                return Ok(StatementOutcome {
                    columns: None,
                    column_hints: Vec::new(),
                    rows: Vec::new(),
                    rowcount: 0,
                });
            }
            inner.run_statement_many(sql_owned, param_sets, cancel_flag)
        })
    }

    pub fn fetchone(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let (row, column_hints) = self
            .state()
            .take_one()
            .map_err(|e| cursor_state_err(py, e))?;
        let hints = column_hints.as_deref().unwrap_or(&[]);
        let value = match row {
            Some(values) => row_to_py_tuple(py, values, hints)?.into_any().unbind(),
            None => py.None(),
        };
        ready_ok(py, value)
    }

    #[pyo3(signature = (size = None))]
    pub fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<ReadyAwaitable>> {
        let (rows, column_hints) = self
            .state()
            .take_many(size)
            .map_err(|e| cursor_state_err(py, e))?;
        let hints = column_hints.as_deref().unwrap_or(&[]);
        let value = rows_to_py_list(py, rows, hints)?.into_any().unbind();
        ready_ok(py, value)
    }

    pub fn fetchall(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        let (rows, column_hints) = self
            .state()
            .take_all()
            .map_err(|e| cursor_state_err(py, e))?;
        let hints = column_hints.as_deref().unwrap_or(&[]);
        let value = rows_to_py_list(py, rows, hints)?.into_any().unbind();
        ready_ok(py, value)
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        self.state().close();
        ready_ok(py, py.None())
    }

    pub fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        ready_ok(py, slf.into_any())
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _exc_tb = None))]
    pub fn __aexit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<ReadyAwaitable>> {
        let _ = self.close(py)?;
        let ret = false.into_pyobject(py)?.to_owned().into_any().unbind();
        ready_ok(py, ret)
    }
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcome_to_rows_preserves_tuple_and_opt_in_list_names_returns_pylist() {
        Python::initialize();
        Python::attach(|py| {
            let make_outcome = || StatementOutcome {
                columns: Some(vec!["id".to_string(), "label".to_string()]),
                column_hints: Vec::new(),
                rows: vec![vec![
                    DuckValue::BigInt(1),
                    DuckValue::Text("alpha".to_string()),
                ]],
                rowcount: 1,
            };

            let (rows_tup, names_tup) =
                outcome_to_rows(py, make_outcome(), JsonDecodeMode::Decode).expect("tuple names");
            assert_eq!(rows_tup.len(), 1);
            assert_eq!(
                names_tup.extract::<(String, String)>().expect("tuple"),
                ("id".to_string(), "label".to_string())
            );

            let (rows_list, names_list) =
                outcome_to_rows_list_names(py, make_outcome(), JsonDecodeMode::Decode)
                    .expect("list names");
            assert_eq!(rows_list.len(), 1);
            assert_eq!(
                names_list.extract::<Vec<String>>().expect("list"),
                vec!["id".to_string(), "label".to_string()]
            );
        });
    }
}
