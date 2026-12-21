//! Typed PyO3 MongoDB cursor classes (`SyncMongoDBCursor`, `AsyncMongoDBCursor`) and shared
//! async/sync bridge helpers.

use std::future::Future;
use std::sync::Arc;

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use vertebra_db::py_async::{
    ReadyAwaitable, TaskAwaitable, block_on_db, construct_py_arrow_cursor, ready_ok,
    spawn_rust_db_task_with_attr,
};

use crate::arrow_export::ShmArrowBatchPart;
use crate::arrow_schema::parse_schema_specs;
use crate::bson_decode::{DecodeOptions, raw_bytes_to_py_dict};
use crate::cursor::MongoCursorHandle;
use crate::error::MongoError;

/// Event-loop attribute name storing the `vertebra.db.adapters.mongodb._native` completion drainer.
pub const MONGODB_COMPLETION_DRAINER_ATTR: &str = "_vertebra_mongodb_completion_drainer";

/// Validate `max_docs` so zero and negative counts raise `ImproperConfigurationError`.
pub(crate) fn parse_max_docs(py: Python<'_>, max_docs: Option<isize>) -> PyResult<Option<usize>> {
    match max_docs {
        None => Ok(None),
        Some(n) if n <= 0 => {
            Err(MongoError::config("max_docs must be greater than 0").to_py_err(py))
        }
        Some(n) => usize::try_from(n)
            .map(Some)
            .map_err(|_| MongoError::config("max_docs is out of range").to_py_err(py)),
    }
}

/// Drive a fallible Rust MongoDB future synchronously while releasing the Python GIL.
pub(crate) fn exec_mongo_sync<F, T>(py: Python<'_>, fut: F) -> PyResult<T>
where
    F: Future<Output = Result<T, MongoError>> + Send,
    T: Send,
{
    py.detach(|| block_on_db(fut)).map_err(|e| e.to_py_err(py))
}

/// Spawn a fallible Rust MongoDB future on the DB runtime using the MongoDB completion drainer.
pub(crate) fn spawn_mongo_task<F, T, MapOk>(
    py: Python<'_>,
    fut: F,
    map_ok: MapOk,
) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<T, MongoError>> + Send + 'static,
    T: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    spawn_rust_db_task_with_attr(
        py,
        fut,
        map_ok,
        |py, err| err.to_py_err(py),
        MONGODB_COMPLETION_DRAINER_ATTR,
    )
}

/// Hand off a producer-owned `ShmArrowBatchPart` to `vertebra._vertebra.ArrowCursor`.
pub(crate) fn arrow_part_to_py(py: Python<'_>, part: ShmArrowBatchPart) -> PyResult<Py<PyAny>> {
    let (shm_name, byte_len, row_count, region) = part;
    construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
}

fn decode_raw_doc_to_dict(py: Python<'_>, raw: &[u8], opts: DecodeOptions) -> PyResult<Py<PyDict>> {
    Ok(raw_bytes_to_py_dict(py, raw, opts)?.unbind())
}

fn decode_raw_docs_to_list(
    py: Python<'_>,
    raw_docs: &[Vec<u8>],
    opts: DecodeOptions,
) -> PyResult<Py<PyList>> {
    let list = PyList::empty(py);
    for raw in raw_docs {
        list.append(raw_bytes_to_py_dict(py, raw, opts)?)?;
    }
    Ok(list.unbind())
}

macro_rules! impl_mongo_cursor_pair {
    (
        sync = $sync_name:ident,
        async = $async_name:ident,
        item = $item_ty:ty,
        decode_one = $decode_one:path,
        decode_many = $decode_many:path $(,)?
    ) => {
        #[pymethods]
        impl $sync_name {
            #[getter]
            pub fn closed(&self) -> bool {
                self.handle.is_closed()
            }

            pub fn fetch_one(&self, py: Python<'_>) -> PyResult<Option<$item_ty>> {
                let handle = Arc::clone(&self.handle);
                let raw_opt = exec_mongo_sync(py, async move { handle.next_raw_doc().await })?;
                raw_opt
                    .map(|raw| $decode_one(py, &raw, self.codec))
                    .transpose()
            }

            #[pyo3(signature = (max_docs = None))]
            pub fn fetch_batch(
                &self,
                py: Python<'_>,
                max_docs: Option<isize>,
            ) -> PyResult<Py<PyList>> {
                let limit = parse_max_docs(py, max_docs)?;
                let handle = Arc::clone(&self.handle);
                let raw_docs =
                    exec_mongo_sync(py, async move { handle.next_raw_batch(limit).await })?;
                $decode_many(py, &raw_docs, self.codec)
            }

            pub fn fetch_all(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
                let handle = Arc::clone(&self.handle);
                let raw_docs = exec_mongo_sync(py, async move { handle.drain_all_raw().await })?;
                $decode_many(py, &raw_docs, self.codec)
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
                let part =
                    exec_mongo_sync(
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

            pub fn __next__(&self, py: Python<'_>) -> PyResult<Option<$item_ty>> {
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

        #[pymethods]
        impl $async_name {
            #[getter]
            pub fn closed(&self) -> bool {
                self.handle.is_closed()
            }

            pub fn fetch_one(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
                let handle = Arc::clone(&self.handle);
                let codec = self.codec;
                spawn_mongo_task(
                    py,
                    async move { handle.next_raw_doc().await },
                    move |py, raw_opt| match raw_opt {
                        Some(raw) => Ok($decode_one(py, &raw, codec)?.into_any()),
                        None => Ok(py.None()),
                    },
                )
            }

            #[pyo3(signature = (max_docs = None))]
            pub fn fetch_batch(
                &self,
                py: Python<'_>,
                max_docs: Option<isize>,
            ) -> PyResult<TaskAwaitable> {
                let limit = parse_max_docs(py, max_docs)?;
                let handle = Arc::clone(&self.handle);
                let codec = self.codec;
                spawn_mongo_task(
                    py,
                    async move { handle.next_raw_batch(limit).await },
                    move |py, raw_docs| Ok($decode_many(py, &raw_docs, codec)?.into_any()),
                )
            }

            pub fn fetch_all(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
                let handle = Arc::clone(&self.handle);
                let codec = self.codec;
                spawn_mongo_task(
                    py,
                    async move { handle.drain_all_raw().await },
                    move |py, raw_docs| Ok($decode_many(py, &raw_docs, codec)?.into_any()),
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
                let codec = self.codec;
                spawn_mongo_task(
                    py,
                    async move { handle.next_raw_doc().await },
                    move |py, raw_opt| match raw_opt {
                        Some(raw) => Ok($decode_one(py, &raw, codec)?.into_any()),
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
    };
}

pub(crate) use impl_mongo_cursor_pair;

/// Synchronous typed MongoDB document cursor yielding Python `dict` documents.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncMongoDBCursor",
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
        name = "SyncMongoDBCursor",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct SyncMongoDBCursor {
    handle: Arc<MongoCursorHandle>,
    codec: DecodeOptions,
}

/// Asynchronous typed MongoDB document cursor yielding Python `dict` documents.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncMongoDBCursor",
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
        name = "AsyncMongoDBCursor",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct AsyncMongoDBCursor {
    handle: Arc<MongoCursorHandle>,
    codec: DecodeOptions,
}

impl_mongo_cursor_pair!(
    sync = SyncMongoDBCursor,
    async = AsyncMongoDBCursor,
    item = Py<PyDict>,
    decode_one = decode_raw_doc_to_dict,
    decode_many = decode_raw_docs_to_list,
);

impl SyncMongoDBCursor {
    /// Wrap a [`MongoCursorHandle`] with decoding options (crate-internal constructor only).
    pub(crate) fn from_handle(
        handle: Arc<MongoCursorHandle>,
        decode_options: DecodeOptions,
    ) -> Self {
        Self {
            handle,
            codec: decode_options,
        }
    }
}

impl AsyncMongoDBCursor {
    /// Wrap a [`MongoCursorHandle`] with decoding options (crate-internal constructor only).
    pub(crate) fn from_handle(
        handle: Arc<MongoCursorHandle>,
        decode_options: DecodeOptions,
    ) -> Self {
        Self {
            handle,
            codec: decode_options,
        }
    }
}

/// Register `SyncMongoDBCursor` and `AsyncMongoDBCursor` on `vertebra.db.adapters.mongodb._native`.
pub fn register_py_cursors(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncMongoDBCursor>()?;
    m.add_class::<AsyncMongoDBCursor>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_db::py_errors::resolve_db_exceptions;

    #[test]
    fn test_drainer_attr_is_unique_mongodb_name() {
        assert_eq!(
            MONGODB_COMPLETION_DRAINER_ATTR,
            "_vertebra_mongodb_completion_drainer"
        );
    }

    #[test]
    fn test_sync_cursor_closed_and_context_manager() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let cursor = SyncMongoDBCursor::from_handle(
                Arc::new(MongoCursorHandle::new_closed(None)),
                DecodeOptions::default(),
            );
            assert!(!cursor.__exit__(py, None, None, None));
            assert!(cursor.closed());

            let err = cursor
                .fetch_one(py)
                .expect_err("fetch_one on closed cursor must raise InterfaceError");
            assert!(err.is_instance(py, types.interface.bind(py)));
        });
    }

    #[test]
    fn test_sync_cursor_rejects_zero_max_docs() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let cursor = SyncMongoDBCursor::from_handle(
                Arc::new(MongoCursorHandle::new_closed(None)),
                DecodeOptions::default(),
            );
            let err = cursor
                .fetch_batch(py, Some(0))
                .expect_err("fetch_batch(0) must raise ImproperConfigurationError");
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_typed_cursor_classes_registered() {
        Python::attach(|py| {
            let module = PyModule::new(py, "_mongodb_test_cursors").expect("create test module");
            register_py_cursors(&module).expect("register typed cursors");
            assert!(module.getattr("SyncMongoDBCursor").is_ok());
            assert!(module.getattr("AsyncMongoDBCursor").is_ok());
        });
    }
}
