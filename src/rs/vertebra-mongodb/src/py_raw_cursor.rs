//! Raw BSON PyO3 cursor classes (`SyncMongoDBRawCursor`, `AsyncMongoDBRawCursor`).

use std::sync::Arc;

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};
use vertebra_db::py_async::{ReadyAwaitable, TaskAwaitable, block_on_db, ready_ok};

use crate::arrow_schema::parse_schema_specs;
use crate::cursor::MongoCursorHandle;
use crate::error::MongoError;
use crate::py_cursor::{arrow_part_to_py, exec_mongo_sync, parse_max_docs, spawn_mongo_task};

fn raw_docs_to_bytes_list(py: Python<'_>, raw_docs: &[Vec<u8>]) -> PyResult<Py<PyList>> {
    let list = PyList::empty(py);
    for raw in raw_docs {
        list.append(PyBytes::new(py, raw))?;
    }
    Ok(list.unbind())
}

/// Synchronous raw BSON MongoDB cursor yielding unparsed BSON document `bytes`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncMongoDBRawCursor",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "SyncMongoDBRawCursor",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct SyncMongoDBRawCursor {
    handle: Arc<MongoCursorHandle>,
}

impl SyncMongoDBRawCursor {
    /// Wrap a [`MongoCursorHandle`] (crate-internal constructor only).
    pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>) -> Self {
        Self { handle }
    }
}

#[pymethods]
impl SyncMongoDBRawCursor {
    #[getter]
    pub fn closed(&self) -> bool {
        self.handle.is_closed()
    }

    pub fn fetch_one(&self, py: Python<'_>) -> PyResult<Option<Py<PyBytes>>> {
        let handle = Arc::clone(&self.handle);
        let raw_opt = exec_mongo_sync(py, async move { handle.next_raw_doc().await })?;
        Ok(raw_opt.map(|raw| PyBytes::new(py, &raw).unbind()))
    }

    #[pyo3(signature = (max_docs = None))]
    pub fn fetch_batch(&self, py: Python<'_>, max_docs: Option<isize>) -> PyResult<Py<PyList>> {
        let limit = parse_max_docs(py, max_docs)?;
        let handle = Arc::clone(&self.handle);
        let raw_docs = exec_mongo_sync(py, async move { handle.next_raw_batch(limit).await })?;
        raw_docs_to_bytes_list(py, &raw_docs)
    }

    pub fn fetch_all(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let handle = Arc::clone(&self.handle);
        let raw_docs = exec_mongo_sync(py, async move { handle.drain_all_raw().await })?;
        raw_docs_to_bytes_list(py, &raw_docs)
    }

    #[pyo3(signature = (schema = None))]
    pub fn to_arrow(
        &self,
        py: Python<'_>,
        schema: Option<Vec<(String, String)>>,
    ) -> PyResult<Py<PyAny>> {
        if let Some(ref raw_specs) = schema {
            parse_schema_specs(raw_specs).map_err(|e| e.to_py_err(py))?;
        }
        let handle = Arc::clone(&self.handle);
        let part = exec_mongo_sync(
            py,
            async move { handle.to_shm_arrow(schema.as_deref()).await },
        )?;
        arrow_part_to_py(py, part)
    }

    pub fn close(&self, py: Python<'_>) {
        let handle = Arc::clone(&self.handle);
        py.detach(|| block_on_db(async move { handle.close().await }));
    }

    pub fn __iter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    pub fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyBytes>>> {
        self.fetch_one(py)
    }

    pub fn __enter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    pub fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        let _ = (exc_type, exc_val, exc_tb);
        self.close(py);
        false
    }
}

/// Asynchronous raw BSON MongoDB cursor yielding unparsed BSON document `bytes`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncMongoDBRawCursor",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "AsyncMongoDBRawCursor",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct AsyncMongoDBRawCursor {
    handle: Arc<MongoCursorHandle>,
}

impl AsyncMongoDBRawCursor {
    /// Wrap a [`MongoCursorHandle`] (crate-internal constructor only).
    pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>) -> Self {
        Self { handle }
    }
}

#[pymethods]
impl AsyncMongoDBRawCursor {
    #[getter]
    pub fn closed(&self) -> bool {
        self.handle.is_closed()
    }

    pub fn fetch_one(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move { handle.next_raw_doc().await },
            |py, raw_opt| match raw_opt {
                Some(raw) => Ok(PyBytes::new(py, &raw).into_any().unbind()),
                None => Ok(py.None()),
            },
        )
    }

    #[pyo3(signature = (max_docs = None))]
    pub fn fetch_batch(&self, py: Python<'_>, max_docs: Option<isize>) -> PyResult<TaskAwaitable> {
        let limit = parse_max_docs(py, max_docs)?;
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move { handle.next_raw_batch(limit).await },
            |py, raw_docs| Ok(raw_docs_to_bytes_list(py, &raw_docs)?.into_any()),
        )
    }

    pub fn fetch_all(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move { handle.drain_all_raw().await },
            |py, raw_docs| Ok(raw_docs_to_bytes_list(py, &raw_docs)?.into_any()),
        )
    }

    #[pyo3(signature = (schema = None))]
    pub fn to_arrow(
        &self,
        py: Python<'_>,
        schema: Option<Vec<(String, String)>>,
    ) -> PyResult<TaskAwaitable> {
        if let Some(ref raw_specs) = schema {
            parse_schema_specs(raw_specs).map_err(|e| e.to_py_err(py))?;
        }
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move { handle.to_shm_arrow(schema.as_deref()).await },
            arrow_part_to_py,
        )
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move {
                handle.close().await;
                Ok::<(), MongoError>(())
            },
            |py, ()| Ok(py.None()),
        )
    }

    pub fn aclose(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.close(py)
    }

    pub fn __aiter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
        slf
    }

    pub fn __anext__(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move { handle.next_raw_doc().await },
            |py, raw_opt| match raw_opt {
                Some(raw) => Ok(PyBytes::new(py, &raw).into_any().unbind()),
                None => Err(PyStopAsyncIteration::new_err(())),
            },
        )
    }

    pub fn __aenter__<'py>(slf: Bound<'py, Self>) -> PyResult<Py<ReadyAwaitable>> {
        let py = slf.py();
        ready_ok(py, slf.into_any().unbind())
    }

    pub fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let _ = (exc_type, exc_val, exc_tb);
        let handle = Arc::clone(&self.handle);
        spawn_mongo_task(
            py,
            async move {
                handle.close().await;
                Ok::<(), MongoError>(())
            },
            |py, ()| Ok(false.into_pyobject(py)?.to_owned().into_any().unbind()),
        )
    }
}

/// Register `SyncMongoDBRawCursor` and `AsyncMongoDBRawCursor` on `vertebra.db.adapters.mongodb._native`.
pub fn register_py_raw_cursors(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncMongoDBRawCursor>()?;
    m.add_class::<AsyncMongoDBRawCursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_db::py_errors::resolve_db_exceptions;

    #[test]
    fn test_closed_raw_cursor_raises_interface_error() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let cursor =
                SyncMongoDBRawCursor::from_handle(Arc::new(MongoCursorHandle::new_closed(None)));
            let err = cursor
                .fetch_one(py)
                .expect_err("fetch_one on closed raw cursor must raise InterfaceError");
            assert!(err.is_instance(py, types.interface.bind(py)));
        });
    }

    #[test]
    fn test_raw_cursor_context_manager() {
        Python::attach(|py| {
            let cursor =
                SyncMongoDBRawCursor::from_handle(Arc::new(MongoCursorHandle::new_closed(None)));
            assert!(!cursor.__exit__(py, None, None, None));
            assert!(cursor.closed());
        });
    }

    #[test]
    fn test_raw_cursor_rejects_zero_max_docs() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let cursor =
                SyncMongoDBRawCursor::from_handle(Arc::new(MongoCursorHandle::new_closed(None)));
            let err = cursor
                .fetch_batch(py, Some(0))
                .expect_err("fetch_batch(0) must raise ImproperConfigurationError");
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_raw_cursor_classes_registered() {
        Python::attach(|py| {
            let module =
                PyModule::new(py, "_mongodb_test_raw_cursors").expect("create test module");
            register_py_raw_cursors(&module).expect("register raw cursors");
            assert!(module.getattr("SyncMongoDBRawCursor").is_ok());
            assert!(module.getattr("AsyncMongoDBRawCursor").is_ok());
        });
    }
}
