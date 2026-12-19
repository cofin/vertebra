//! Native immutable PEP 249 `SyncDB2Cursor` and `AsyncDB2Cursor` backed by `Db2StatementRunner`
//! and `vertebra_db::py_cursor` shared guards.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, ready_err, ready_ok, run_sync_with_completion_queue,
    spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::py_cursor::{BufferedCursorState, BufferedExecutingGuard, lock_state};
use vertebra_db::py_errors::cursor_interface_err;

use crate::codecs::{Db2ColumnMeta, Db2Param};
use crate::config::Db2ClientConfig;
use crate::connection::Db2Connection;
use crate::errors::{Db2Error, db2_error_to_py};
use crate::py_codecs::{extract_py_param_sets, extract_py_params, row_to_py_tuple};
use crate::runner::{Db2StatementOutcome, Db2StatementRunner};
use crate::secrets::Db2StagedSecrets;
use crate::streaming::Db2OwnedConn;
use crate::transport::Db2CancelHandle;

/// Event-loop attribute hosting the `vertebra.db.adapters.db2._native` completion drainer ring.
pub const DB2_COMPLETION_DRAINER_ATTR: &str = "_vertebra_db2_completion_drainer";

/// Shared async connection slot owned by a Db2 client and borrowed by its cursors.
pub type SharedConnection = Arc<tokio::sync::Mutex<Option<Db2OwnedConn>>>;

/// Thread-safe slot holding the active session's DRDA interrupt handle.
pub type SharedCancelSlot = Arc<Mutex<Option<Db2CancelHandle>>>;

/// Build a PEP 249 `description` tuple of 7-tuples:
/// `(name, type_name, display_size, None, precision, scale, nullable)`.
pub(crate) fn build_db2_description(
    py: Python<'_>,
    columns: &[Db2ColumnMeta],
) -> PyResult<Option<Py<PyTuple>>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let mut entries = Vec::with_capacity(columns.len());
    for col in columns {
        let name = col.name.as_str().into_pyobject(py)?.into_any().unbind();
        let type_name = col
            .sql_type
            .type_name()
            .into_pyobject(py)?
            .into_any()
            .unbind();
        let display_size = match col.display_size {
            Some(v) => v.into_pyobject(py)?.into_any().unbind(),
            None => py.None(),
        };
        let internal_size = py.None();
        let precision = match col.precision {
            Some(v) => v.into_pyobject(py)?.into_any().unbind(),
            None => py.None(),
        };
        let scale = match col.scale {
            Some(v) => v.into_pyobject(py)?.into_any().unbind(),
            None => py.None(),
        };
        let nullable = col
            .nullable
            .into_pyobject(py)?
            .to_owned()
            .into_any()
            .unbind();
        let entry = PyTuple::new(
            py,
            [
                name,
                type_name,
                display_size,
                internal_size,
                precision,
                scale,
                nullable,
            ],
        )?;
        entries.push(entry);
    }
    Ok(Some(PyTuple::new(py, entries)?.unbind()))
}

fn apply_statement_outcome(
    py: Python<'_>,
    state: &mut BufferedCursorState,
    outcome: Db2StatementOutcome,
) -> PyResult<()> {
    let description = if outcome.has_result_set {
        build_db2_description(py, &outcome.columns)?
    } else {
        None
    };
    let mut rows = Vec::with_capacity(outcome.rows.len());
    for row in &outcome.rows {
        rows.push(row_to_py_tuple(py, row)?);
    }
    let lastrowid = match outcome.lastrowid {
        Some(id) => Some(id.into_pyobject(py)?.into_any().unbind()),
        None => None,
    };
    state.store(description, rows, outcome.rowcount, lastrowid);
    Ok(())
}

/// Shared non-I/O cursor state, PEP 249 accessors, and connection plumbing owned by both
/// [`SyncDB2Cursor`] and [`AsyncDB2Cursor`].
#[derive(Clone)]
struct Db2CursorCore {
    conn: SharedConnection,
    config: Option<Arc<Db2ClientConfig>>,
    secrets: Option<Arc<Db2StagedSecrets>>,
    cancel_slot: SharedCancelSlot,
    in_transaction: Arc<AtomicBool>,
    client_closed: Arc<AtomicBool>,
    stream_active: Arc<AtomicBool>,
    is_pooled: bool,
    state: Arc<Mutex<BufferedCursorState>>,
    executing: Arc<AtomicBool>,
    lazy_begin: bool,
}

impl Db2CursorCore {
    #[allow(
        clippy::too_many_arguments,
        reason = "cursor core bundles client-owned shared Arcs for lock-free state and cancel coordination"
    )]
    fn new(
        conn: SharedConnection,
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
        cancel_slot: SharedCancelSlot,
        in_transaction: Arc<AtomicBool>,
        client_closed: Arc<AtomicBool>,
        stream_active: Arc<AtomicBool>,
        is_pooled: bool,
        lazy_begin: bool,
    ) -> Self {
        Self {
            conn,
            config: Some(config),
            secrets: Some(secrets),
            cancel_slot,
            in_transaction,
            client_closed,
            stream_active,
            is_pooled,
            state: Arc::new(Mutex::new(BufferedCursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
            lazy_begin,
        }
    }

    #[cfg(test)]
    fn for_unit_test(conn: SharedConnection, lazy_begin: bool) -> Self {
        Self {
            conn,
            config: None,
            secrets: None,
            cancel_slot: Arc::new(Mutex::new(None)),
            in_transaction: Arc::new(AtomicBool::new(false)),
            client_closed: Arc::new(AtomicBool::new(false)),
            stream_active: Arc::new(AtomicBool::new(false)),
            is_pooled: false,
            state: Arc::new(Mutex::new(BufferedCursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
            lazy_begin,
        }
    }

    fn ensure_open(&self, py: Python<'_>) -> PyResult<()> {
        lock_state(&self.state).ensure_open(py)
    }

    fn arraysize(&self) -> usize {
        lock_state(&self.state).arraysize()
    }

    fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        let mut state = lock_state(&self.state);
        state.ensure_open(py)?;
        match usize::try_from(value) {
            Ok(size) if size >= 1 => {
                state.arraysize = size;
                Ok(())
            }
            _ => Err(cursor_interface_err(
                py,
                "arraysize must be a positive integer",
            )),
        }
    }

    fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        lock_state(&self.state).description(py)
    }

    fn rowcount(&self) -> i64 {
        lock_state(&self.state).rowcount()
    }

    fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        lock_state(&self.state).lastrowid(py)
    }

    fn closed(&self) -> bool {
        lock_state(&self.state).closed
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        let mut state = lock_state(&self.state);
        state.ensure_open(py)?;
        if state.description.is_none() {
            return Err(cursor_interface_err(py, "no result set available"));
        }
        state.fetchone(py)
    }

    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        let mut state = lock_state(&self.state);
        state.ensure_open(py)?;
        if state.description.is_none() {
            return Err(cursor_interface_err(py, "no result set available"));
        }
        match size {
            Some(n) if n <= 0 => Ok(PyList::empty(py).unbind()),
            _ => state.fetchmany(py, size),
        }
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut state = lock_state(&self.state);
        state.ensure_open(py)?;
        if state.description.is_none() {
            return Err(cursor_interface_err(py, "no result set available"));
        }
        state.fetchall(py)
    }

    fn close(&self) {
        lock_state(&self.state).close();
    }

    async fn ensure_connected_guard<'a>(
        &'a self,
        guard: &mut tokio::sync::MutexGuard<'a, Option<Db2OwnedConn>>,
    ) -> Result<(), Db2Error> {
        if self.client_closed.load(Ordering::Acquire) {
            return Err(Db2Error::config("client is closed"));
        }
        if self.stream_active.load(Ordering::Acquire) {
            return Err(Db2Error::config("stream in progress"));
        }
        if guard.is_some() {
            return Ok(());
        }
        if self.is_pooled {
            return Err(Db2Error::config("client is closed"));
        }
        let (Some(cfg), Some(secrets)) = (&self.config, &self.secrets) else {
            return Err(Db2Error::config("client is not connected"));
        };
        let conn = Db2Connection::open(Arc::clone(cfg), Arc::clone(secrets)).await?;
        let cancel_handle = conn.cancel.clone();
        self.in_transaction
            .store(conn.in_transaction, Ordering::Release);
        *lock_state(&self.cancel_slot) = Some(cancel_handle);
        **guard = Some(Db2OwnedConn::Direct(conn));
        Ok(())
    }

    async fn execute_async(
        self,
        sql: String,
        params: Vec<Db2Param>,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        if self.client_closed.load(Ordering::Acquire) {
            return Err(Db2Error::config("client is closed"));
        }
        if self.stream_active.load(Ordering::Acquire) {
            return Err(Db2Error::config("stream in progress"));
        }
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = Db2StatementRunner::run_statement(owned, &sql, &params, self.lazy_begin).await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }

    async fn executemany_async(
        self,
        sql: String,
        param_sets: Vec<Vec<Db2Param>>,
    ) -> Result<i64, Db2Error> {
        if self.client_closed.load(Ordering::Acquire) {
            return Err(Db2Error::config("client is closed"));
        }
        if self.stream_active.load(Ordering::Acquire) {
            return Err(Db2Error::config("stream in progress"));
        }
        let mut guard = self.conn.lock().await;
        self.ensure_connected_guard(&mut guard).await?;
        let Some(ref mut owned) = *guard else {
            return Err(Db2Error::config("client is closed"));
        };
        let res = Db2StatementRunner::run_many(owned, &sql, &param_sets, self.lazy_begin).await;
        self.in_transaction
            .store(owned.in_transaction, Ordering::Release);
        res
    }
}

/// Synchronous PEP 249 cursor backed by [`Db2StatementRunner`] (`vertebra.db.adapters.db2._native.SyncDB2Cursor`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct SyncDB2Cursor {
    core: Db2CursorCore,
}

impl SyncDB2Cursor {
    #[allow(
        clippy::too_many_arguments,
        reason = "cursor constructor receives client-owned shared Arcs for lock-free state and cancel coordination"
    )]
    pub(crate) fn new(
        conn: SharedConnection,
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
        cancel_slot: SharedCancelSlot,
        in_transaction: Arc<AtomicBool>,
        client_closed: Arc<AtomicBool>,
        stream_active: Arc<AtomicBool>,
        is_pooled: bool,
        lazy_begin: bool,
    ) -> Self {
        Self {
            core: Db2CursorCore::new(
                conn,
                config,
                secrets,
                cancel_slot,
                in_transaction,
                client_closed,
                stream_active,
                is_pooled,
                lazy_begin,
            ),
        }
    }
}

#[pymethods]
impl SyncDB2Cursor {
    #[getter]
    fn arraysize(&self) -> usize {
        self.core.arraysize()
    }

    #[setter]
    fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        self.core.set_arraysize(py, value)
    }

    #[getter]
    fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        self.core.description(py)
    }

    #[getter]
    fn rowcount(&self) -> i64 {
        self.core.rowcount()
    }

    #[getter]
    fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.core.lastrowid(py)
    }

    #[getter]
    fn closed(&self) -> bool {
        self.core.closed()
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<Self>> {
        let core = slf.get().core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let bound_params = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let sql_owned = sql.to_string();

        let res = run_sync_with_completion_queue(py, core.execute_async(sql_owned, bound_params));
        match res {
            Ok(outcome) => {
                guard.settle_with(|state| apply_statement_outcome(py, state, outcome))?;
                Ok(slf)
            }
            Err(err) => {
                guard.clear_and_settle();
                Err(db2_error_to_py(py, err))
            }
        }
    }

    fn executemany(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        seq_of_params: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        let core = slf.get().core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let param_sets =
            extract_py_param_sets(py, seq_of_params).map_err(|err| db2_error_to_py(py, err))?;
        let sql_owned = sql.to_string();

        let res = run_sync_with_completion_queue(py, core.executemany_async(sql_owned, param_sets));
        match res {
            Ok(affected) => {
                guard.settle_with(|state| {
                    state.store(None, Vec::new(), affected, None);
                    Ok(())
                })?;
                Ok(slf)
            }
            Err(err) => {
                guard.clear_and_settle();
                Err(db2_error_to_py(py, err))
            }
        }
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        self.core.fetchone(py)
    }

    #[pyo3(signature = (size = None))]
    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        self.core.fetchmany(py, size)
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        self.core.fetchall(py)
    }

    fn close(&self) {
        self.core.close();
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.get().core.ensure_open(py)?;
        Ok(slf)
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __exit__(
        &self,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        let _ = (exc_type, exc_val, exc_tb);
        self.core.close();
        false
    }

    fn __iter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.get().core.ensure_open(py)?;
        Ok(slf)
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        self.core.fetchone(py)
    }
}

/// Asynchronous PEP 249 cursor backed by [`Db2StatementRunner`] (`vertebra.db.adapters.db2._native.AsyncDB2Cursor`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct AsyncDB2Cursor {
    core: Db2CursorCore,
}

impl AsyncDB2Cursor {
    #[allow(
        clippy::too_many_arguments,
        reason = "cursor constructor receives client-owned shared Arcs for lock-free state and cancel coordination"
    )]
    pub(crate) fn new(
        conn: SharedConnection,
        config: Arc<Db2ClientConfig>,
        secrets: Arc<Db2StagedSecrets>,
        cancel_slot: SharedCancelSlot,
        in_transaction: Arc<AtomicBool>,
        client_closed: Arc<AtomicBool>,
        stream_active: Arc<AtomicBool>,
        is_pooled: bool,
        lazy_begin: bool,
    ) -> Self {
        Self {
            core: Db2CursorCore::new(
                conn,
                config,
                secrets,
                cancel_slot,
                in_transaction,
                client_closed,
                stream_active,
                is_pooled,
                lazy_begin,
            ),
        }
    }
}

#[pymethods]
impl AsyncDB2Cursor {
    #[getter]
    fn arraysize(&self) -> usize {
        self.core.arraysize()
    }

    #[setter]
    fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        self.core.set_arraysize(py, value)
    }

    #[getter]
    fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        self.core.description(py)
    }

    #[getter]
    fn rowcount(&self) -> i64 {
        self.core.rowcount()
    }

    #[getter]
    fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.core.lastrowid(py)
    }

    #[getter]
    fn closed(&self) -> bool {
        self.core.closed()
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute<'py>(
        slf: Py<Self>,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let core = slf.get().core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let bound_params = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let sql_owned = sql.to_string();
        let cancel_slot = Arc::clone(&core.cancel_slot);
        let slf_for_ok = slf.clone_ref(py);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                match core.execute_async(sql_owned, bound_params).await {
                    Ok(outcome) => Ok((outcome, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |py, (outcome, guard)| {
                guard.settle_with(|state| apply_statement_outcome(py, state, outcome))?;
                Ok(slf_for_ok.into_any())
            },
            |py, (err, guard)| {
                guard.clear_and_settle();
                db2_error_to_py(py, err)
            },
            move || {
                let handle = lock_state(&cancel_slot).clone();
                if let Some(h) = handle {
                    let _ = h.cancel();
                }
            },
            DB2_COMPLETION_DRAINER_ATTR,
        )
    }

    fn executemany<'py>(
        slf: Py<Self>,
        py: Python<'py>,
        sql: &str,
        seq_of_params: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let core = slf.get().core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let param_sets =
            extract_py_param_sets(py, seq_of_params).map_err(|err| db2_error_to_py(py, err))?;
        let sql_owned = sql.to_string();
        let cancel_slot = Arc::clone(&core.cancel_slot);
        let slf_for_ok = slf.clone_ref(py);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                match core.executemany_async(sql_owned, param_sets).await {
                    Ok(affected) => Ok((affected, guard)),
                    Err(err) => Err((err, guard)),
                }
            },
            move |_py, (affected, guard)| {
                guard.settle_with(|state| {
                    state.store(None, Vec::new(), affected, None);
                    Ok(())
                })?;
                Ok(slf_for_ok.into_any())
            },
            |py, (err, guard)| {
                guard.clear_and_settle();
                db2_error_to_py(py, err)
            },
            move || {
                let handle = lock_state(&cancel_slot).clone();
                if let Some(h) = handle {
                    let _ = h.cancel();
                }
            },
            DB2_COMPLETION_DRAINER_ATTR,
        )
    }

    fn fetchone(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match self.core.fetchone(py) {
            Ok(Some(row)) => ready_ok(py, row.into_any()),
            Ok(None) => ready_ok(py, py.None()),
            Err(err) => ready_err(py, err),
        }
    }

    #[pyo3(signature = (size = None))]
    fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<ReadyAwaitable>> {
        match self.core.fetchmany(py, size) {
            Ok(rows) => ready_ok(py, rows.into_any()),
            Err(err) => ready_err(py, err),
        }
    }

    fn fetchall(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match self.core.fetchall(py) {
            Ok(rows) => ready_ok(py, rows.into_any()),
            Err(err) => ready_err(py, err),
        }
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        self.core.close();
        ready_ok(py, py.None())
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match slf.get().core.ensure_open(py) {
            Ok(()) => ready_ok(py, slf.into_any()),
            Err(err) => ready_err(py, err),
        }
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<ReadyAwaitable>> {
        let _ = (exc_type, exc_val, exc_tb);
        self.core.close();
        let ret = false.into_pyobject(py)?.to_owned().into_any().unbind();
        ready_ok(py, ret)
    }
}

/// Register `SyncDB2Cursor` and `AsyncDB2Cursor` on `vertebra.db.adapters.db2._native`.
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncDB2Cursor>()?;
    m.add_class::<AsyncDB2Cursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codecs::{Db2CellValue, Db2SqlType};

    fn make_core() -> Db2CursorCore {
        Db2CursorCore::for_unit_test(Arc::new(tokio::sync::Mutex::new(None)), false)
    }

    fn sample_outcome() -> Db2StatementOutcome {
        Db2StatementOutcome {
            columns: vec![
                Db2ColumnMeta {
                    name: "ID".to_string(),
                    sql_type: Db2SqlType::Integer,
                    nullable: false,
                    display_size: Some(4),
                    precision: Some(10),
                    scale: Some(0),
                },
                Db2ColumnMeta {
                    name: "LABEL".to_string(),
                    sql_type: Db2SqlType::VarChar,
                    nullable: true,
                    display_size: Some(32),
                    precision: None,
                    scale: None,
                },
            ],
            rows: vec![
                vec![
                    Db2CellValue::Int64(1),
                    Db2CellValue::String("a".to_string()),
                ],
                vec![
                    Db2CellValue::Int64(2),
                    Db2CellValue::String("b".to_string()),
                ],
                vec![
                    Db2CellValue::Int64(3),
                    Db2CellValue::String("c".to_string()),
                ],
            ],
            rowcount: -1,
            lastrowid: None,
            has_result_set: true,
        }
    }

    #[test]
    fn test_cursor_core_initial_state_and_description_shape() {
        Python::initialize();
        Python::attach(|py| {
            let core = make_core();
            assert_eq!(core.arraysize(), 1);
            assert_eq!(core.rowcount(), -1);
            assert!(core.description(py).is_none());
            assert!(core.lastrowid(py).is_none());
            assert!(!core.closed());

            let no_rs = core.fetchone(py).expect_err("no result set");
            assert_eq!(
                no_rs.value(py).get_type().name().expect("name").to_string(),
                "InterfaceError"
            );

            {
                let mut state = lock_state(&core.state);
                apply_statement_outcome(py, &mut state, sample_outcome()).expect("apply");
            }

            let desc = core.description(py).expect("description");
            let bound = desc.bind(py);
            assert_eq!(bound.len(), 2);
            let col0 = bound.get_item(0).expect("col0");
            let col0_tuple = col0.cast::<PyTuple>().expect("tuple");
            assert_eq!(col0_tuple.len(), 7);
            assert_eq!(
                col0_tuple.get_item(0).unwrap().extract::<String>().unwrap(),
                "ID"
            );
            assert_eq!(
                col0_tuple.get_item(1).unwrap().extract::<String>().unwrap(),
                "INTEGER"
            );
            assert_eq!(
                col0_tuple.get_item(2).unwrap().extract::<usize>().unwrap(),
                4
            );
            assert!(col0_tuple.get_item(3).unwrap().is_none());
            assert_eq!(col0_tuple.get_item(4).unwrap().extract::<u8>().unwrap(), 10);
            assert_eq!(col0_tuple.get_item(5).unwrap().extract::<u8>().unwrap(), 0);
            assert!(!col0_tuple.get_item(6).unwrap().extract::<bool>().unwrap());
        });
    }

    #[test]
    fn test_cursor_core_fetch_progression() {
        Python::initialize();
        Python::attach(|py| {
            let core = make_core();
            {
                let mut state = lock_state(&core.state);
                apply_statement_outcome(py, &mut state, sample_outcome()).expect("apply");
            }

            let r1 = core
                .fetchone(py)
                .expect("fetchone")
                .expect("row 1")
                .bind(py)
                .extract::<(i64, String)>()
                .expect("extract");
            assert_eq!(r1, (1, "a".to_string()));

            let batch = core
                .fetchmany(py, Some(1))
                .expect("fetchmany")
                .bind(py)
                .extract::<Vec<(i64, String)>>()
                .expect("extract");
            assert_eq!(batch, vec![(2, "b".to_string())]);

            let rest = core
                .fetchall(py)
                .expect("fetchall")
                .bind(py)
                .extract::<Vec<(i64, String)>>()
                .expect("extract");
            assert_eq!(rest, vec![(3, "c".to_string())]);

            assert!(core.fetchone(py).expect("eof").is_none());
            assert!(core.fetchall(py).expect("eof list").bind(py).is_empty());
        });
    }

    #[test]
    fn test_cursor_core_zero_and_negative_fetchmany_returns_empty() {
        Python::initialize();
        Python::attach(|py| {
            let core = make_core();
            {
                let mut state = lock_state(&core.state);
                apply_statement_outcome(py, &mut state, sample_outcome()).expect("apply");
            }
            assert!(
                core.fetchmany(py, Some(0))
                    .expect("zero")
                    .bind(py)
                    .is_empty()
            );
            assert!(
                core.fetchmany(py, Some(-5))
                    .expect("negative")
                    .bind(py)
                    .is_empty()
            );
            assert_eq!(core.fetchall(py).expect("remaining").bind(py).len(), 3);
        });
    }

    #[test]
    fn test_cursor_core_rejects_non_positive_arraysize() {
        Python::initialize();
        Python::attach(|py| {
            let core = make_core();
            for bad in [0, -1, -100] {
                let err = core
                    .set_arraysize(py, bad)
                    .expect_err("reject non-positive");
                assert_eq!(
                    err.value(py).get_type().name().expect("name").to_string(),
                    "InterfaceError"
                );
            }
            core.set_arraysize(py, 50).expect("valid arraysize");
            assert_eq!(core.arraysize(), 50);
        });
    }

    #[test]
    fn test_cursor_core_closed_raises_interface_error() {
        Python::initialize();
        Python::attach(|py| {
            let core = make_core();
            core.close();
            assert!(core.closed());
            assert!(core.description(py).is_none());
            assert_eq!(core.rowcount(), -1);
            for err in [
                core.ensure_open(py).expect_err("ensure_open"),
                core.fetchone(py).expect_err("fetchone"),
                core.fetchmany(py, Some(1)).expect_err("fetchmany"),
                core.fetchall(py).expect_err("fetchall"),
                core.set_arraysize(py, 2).expect_err("set_arraysize"),
            ] {
                assert_eq!(
                    err.value(py).get_type().name().expect("name").to_string(),
                    "InterfaceError"
                );
            }
        });
    }

    #[test]
    fn test_cursor_core_failed_or_cancelled_execute_clears_rows_and_resets_guard() {
        Python::initialize();
        Python::attach(|py| {
            let core = make_core();
            {
                let mut state = lock_state(&core.state);
                apply_statement_outcome(py, &mut state, sample_outcome()).expect("apply");
            }
            assert!(core.description(py).is_some());

            let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)
                .expect("acquire");
            let busy = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing);
            assert!(busy.is_err());

            let handle = std::thread::spawn(move || drop(guard));
            handle.join().expect("cross-thread drop without GIL");

            assert!(!core.executing.load(Ordering::Acquire));
            assert!(core.description(py).is_none());
            assert_eq!(core.rowcount(), -1);

            let guard2 = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)
                .expect("reacquire after cancel");
            guard2.clear_and_settle();
            assert!(!core.executing.load(Ordering::Acquire));
        });
    }
}
