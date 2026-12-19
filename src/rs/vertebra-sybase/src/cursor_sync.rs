//! Synchronous PEP 249 cursor (`vertebra.db.adapters.sybase._native.SyncSybaseCursor`).

use std::sync::Arc;

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use crate::client::SybaseClient;
use crate::cursor_common::{
    BufferedExecutingGuard, SybaseCursorCore, run_cursor_executemany, run_cursor_statement,
};
use crate::errors::sybase_error_to_py;
use crate::runtime::run_sync_with_completion_queue;

/// Synchronous PEP 249 cursor backed by a shared [`SybaseClient`] handle.
#[pyclass(
    name = "SyncSybaseCursor",
    module = "vertebra.db.adapters.sybase._native",
    frozen,
    immutable_type
)]
pub struct SyncSybaseCursor {
    core: SybaseCursorCore,
}

impl SyncSybaseCursor {
    /// Construct a new synchronous cursor over `client`.
    pub(crate) fn new(client: Arc<SybaseClient>, lazy_begin: bool) -> Self {
        Self {
            core: SybaseCursorCore::new(client, lazy_begin),
        }
    }
}

#[pymethods]
impl SyncSybaseCursor {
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
    fn arraysize(&self) -> usize {
        self.core.arraysize()
    }

    #[setter]
    fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        self.core.set_arraysize(py, value)
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<Self>> {
        let core = slf.borrow(py).core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let (rewritten, bound) = core.prepare_execute(py, sql, params)?;

        let res = run_sync_with_completion_queue(
            py,
            run_cursor_statement(Arc::clone(&core.client), core.lazy_begin, rewritten, bound),
        );

        match res {
            Ok(query_res) => {
                guard.settle_with(|st| SybaseCursorCore::store_query_result(st, py, &query_res))?;
                Ok(slf)
            }
            Err(err) => {
                guard.clear_and_settle();
                Err(sybase_error_to_py(py, err))
            }
        }
    }

    fn executemany(
        slf: Py<Self>,
        py: Python<'_>,
        sql: &str,
        seq_of_params: &Bound<'_, PyAny>,
    ) -> PyResult<Py<Self>> {
        let core = slf.borrow(py).core.clone();
        let guard = BufferedExecutingGuard::try_acquire(py, &core.state, &core.executing)?;
        core.ensure_open(py)?;
        let (rewritten, sets) = core.prepare_executemany(py, sql, seq_of_params)?;

        let res = run_sync_with_completion_queue(
            py,
            run_cursor_executemany(Arc::clone(&core.client), core.lazy_begin, rewritten, sets),
        );

        match res {
            Ok(total) => {
                guard.settle_with(|st| {
                    SybaseCursorCore::store_many_result(st, total);
                    Ok(())
                })?;
                Ok(slf)
            }
            Err(err) => {
                guard.clear_and_settle();
                Err(sybase_error_to_py(py, err))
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

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &self,
        exc_type: &Bound<'_, PyAny>,
        exc_val: &Bound<'_, PyAny>,
        exc_tb: &Bound<'_, PyAny>,
    ) {
        let _ = (exc_type, exc_val, exc_tb);
        self.close();
    }

    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        match self.core.fetchone(py)? {
            Some(row) => Ok(row),
            None => Err(PyStopIteration::new_err(())),
        }
    }
}

/// Register `SyncSybaseCursor` on `vertebra.db.adapters.sybase._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncSybaseCursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use vertebra_db::py_errors::resolve_db_exceptions;

    use super::*;
    use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseQueryResult, SybaseTypeId};
    use crate::config::SybaseClientConfig;
    use crate::cursor_common::lock_state;

    fn make_cursor() -> SyncSybaseCursor {
        let client = Arc::new(SybaseClient::new(SybaseClientConfig::default()).unwrap());
        SyncSybaseCursor::new(client, false)
    }

    #[test]
    fn closed_cursor_raises_interface_error_on_fetchone() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            let cur = make_cursor();
            cur.close();
            let err = cur.fetchone(py).unwrap_err();
            assert!(err.is_instance(py, types.interface.bind(py)));
        });
    }

    #[test]
    fn dml_result_sets_none_description_and_rowcount() {
        Python::initialize();
        Python::attach(|py| {
            let cur = make_cursor();
            let dml = SybaseQueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: 3,
                return_status: None,
                warnings: Vec::new(),
            };
            {
                let mut st = lock_state(&cur.core.state);
                SybaseCursorCore::store_query_result(&mut st, py, &dml).unwrap();
            }
            assert!(cur.description(py).is_none());
            assert_eq!(cur.rowcount(), 3);
            assert!(cur.lastrowid(py).is_none());
        });
    }

    #[test]
    fn fetchmany_uses_arraysize_for_paginated_chunks() {
        Python::initialize();
        Python::attach(|py| {
            let cur = make_cursor();
            cur.set_arraysize(py, 2).unwrap();
            assert_eq!(cur.arraysize(), 2);

            let res = SybaseQueryResult {
                columns: vec![SybaseColumnMeta {
                    name: "id".to_string(),
                    label: "id".to_string(),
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
                rows: vec![
                    vec![SybaseCellValue::Int64(1)],
                    vec![SybaseCellValue::Int64(2)],
                    vec![SybaseCellValue::Int64(3)],
                ],
                rows_affected: 3,
                return_status: None,
                warnings: Vec::new(),
            };
            {
                let mut st = lock_state(&cur.core.state);
                SybaseCursorCore::store_query_result(&mut st, py, &res).unwrap();
            }

            assert_eq!(cur.fetchmany(py, None).unwrap().bind(py).len(), 2);
            assert_eq!(cur.fetchmany(py, None).unwrap().bind(py).len(), 1);
            assert!(cur.fetchmany(py, None).unwrap().bind(py).is_empty());
        });
    }

    #[test]
    fn bad_arraysize_raises_interface_error() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).unwrap();
            let cur = make_cursor();
            let err = cur.set_arraysize(py, 0).unwrap_err();
            assert!(err.is_instance(py, types.interface.bind(py)));
        });
    }
}
