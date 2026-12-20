//! Raw BSON PyO3 cursor classes (`SyncMongoDBRawCursor`, `AsyncMongoDBRawCursor`).

use std::sync::Arc;

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};
use vertebra_db::py_async::{ReadyAwaitable, TaskAwaitable, block_on_db, ready_ok};

use crate::arrow_schema::parse_schema_specs;
use crate::cursor::MongoCursorHandle;
use crate::error::MongoError;
use crate::py_cursor::{
    arrow_part_to_py, exec_mongo_sync, impl_mongo_cursor_pair, parse_max_docs, spawn_mongo_task,
};

fn raw_doc_to_py_bytes(py: Python<'_>, raw: &[u8], _codec: ()) -> PyResult<Py<PyBytes>> {
    Ok(PyBytes::new(py, raw).unbind())
}

fn raw_docs_to_bytes_list(
    py: Python<'_>,
    raw_docs: &[Vec<u8>],
    _codec: (),
) -> PyResult<Py<PyList>> {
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
    codec: (),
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
    codec: (),
}

impl_mongo_cursor_pair!(
    sync = SyncMongoDBRawCursor,
    async = AsyncMongoDBRawCursor,
    item = Py<PyBytes>,
    decode_one = raw_doc_to_py_bytes,
    decode_many = raw_docs_to_bytes_list,
);

impl SyncMongoDBRawCursor {
    /// Wrap a [`MongoCursorHandle`] (crate-internal constructor only).
    pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>) -> Self {
        Self { handle, codec: () }
    }
}

impl AsyncMongoDBRawCursor {
    /// Wrap a [`MongoCursorHandle`] (crate-internal constructor only).
    pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>) -> Self {
        Self { handle, codec: () }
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
