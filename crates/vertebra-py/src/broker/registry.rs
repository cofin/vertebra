use std::ffi::c_char;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, RwLock};

use pyo3::exceptions::{PyMemoryError, PyRuntimeError, PyTypeError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule};
use vertebra_db::{BROKER_ENGINE_CAPSULE_NAME, BrokerEngineCapsule, ForeignEngineCapsule};

const MAX_DIALECT_TAG_SLOTS: usize = 32;

static ENGINE_REGISTRY: RwLock<[Option<Arc<ForeignEngineCapsule>>; MAX_DIALECT_TAG_SLOTS]> =
    RwLock::new([const { None }; MAX_DIALECT_TAG_SLOTS]);

fn lookup_engine_handle(dialect_tag: u16) -> PyResult<Arc<ForeignEngineCapsule>> {
    let idx = usize::from(dialect_tag);
    if idx < MAX_DIALECT_TAG_SLOTS {
        let guard = ENGINE_REGISTRY
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(handle) = guard[idx].as_ref() {
            return Ok(Arc::clone(handle));
        }
    }
    Err(PyRuntimeError::new_err(format!(
        "no broker engine registered for dialect_tag {dialect_tag}"
    )))
}

const SMALL_EXECUTE_PAYLOAD_BYTES: usize = 65_536;

enum ExecutePayload {
    Inline(Vec<u8>),
    Py(Py<PyBytes>),
    AllocFailed(Option<PyErr>),
    Panicked(String),
}

fn copy_slice_to_pybytes_fallible(py: Python<'_>, slice: &[u8]) -> PyResult<Py<PyBytes>> {
    let len = ffi::Py_ssize_t::try_from(slice.len())
        .map_err(|_| PyMemoryError::new_err("broker execute response exceeds Py_ssize_t::MAX"))?;
    let ptr = if slice.is_empty() {
        b"".as_ptr().cast::<c_char>()
    } else {
        slice.as_ptr().cast::<c_char>()
    };
    // SAFETY: `py` witnesses an attached interpreter, `ptr` is valid for `len` bytes
    // (non-null even when `len == 0`), and `PyBytes_FromStringAndSize` returns either an
    // owned `PyBytesObject*` or NULL with an exception set (such as `MemoryError`).
    let raw = unsafe { ffi::PyBytes_FromStringAndSize(ptr, len) };
    if raw.is_null() {
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `raw` is a non-null owned `PyBytes*` returned by `PyBytes_FromStringAndSize`.
    Ok(unsafe { Bound::from_owned_ptr(py, raw).cast_into_unchecked::<PyBytes>() }.unbind())
}

/// Process-wide registry of imported `BrokerEngineCapsule` vtables keyed by dialect tag.
#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct BrokerEngineRegistry;

#[pymethods]
impl BrokerEngineRegistry {
    #[staticmethod]
    #[pyo3(signature = (capsule))]
    pub fn register(capsule: &Bound<'_, PyAny>) -> PyResult<u16> {
        let cap = capsule.cast::<PyCapsule>().map_err(|_| {
            PyTypeError::new_err("capsule must be a vertebra.BrokerEngineCapsule PyCapsule")
        })?;
        let ptr = cap
            .pointer_checked(Some(BROKER_ENGINE_CAPSULE_NAME))
            .map_err(|_| {
                PyTypeError::new_err(
                    "PyCapsule name mismatch; expected vertebra.BrokerEngineCapsule",
                )
            })?
            .as_ptr()
            .cast::<BrokerEngineCapsule>();
        // SAFETY: `pointer_checked` verified `BROKER_ENGINE_CAPSULE_NAME` on a live `PyCapsule`
        // holding a `BrokerEngineCapsule` value initialized by `new_broker_engine_pycapsule`.
        let handle = unsafe { ForeignEngineCapsule::from_capsule_ptr(ptr) }
            .map_err(PyRuntimeError::new_err)?;
        let tag = handle.dialect_tag();
        let idx = usize::from(tag);
        if idx >= MAX_DIALECT_TAG_SLOTS {
            return Err(PyRuntimeError::new_err(format!(
                "dialect_tag {tag} exceeds maximum registry capacity ({MAX_DIALECT_TAG_SLOTS})"
            )));
        }
        let replaced = {
            let mut guard = ENGINE_REGISTRY
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard[idx].replace(Arc::new(handle))
        };
        drop(replaced);
        Ok(tag)
    }

    #[staticmethod]
    pub fn registered_tags() -> Vec<u16> {
        let guard = ENGINE_REGISTRY
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| slot.as_ref().map(|_| idx as u16))
            .collect()
    }

    #[staticmethod]
    #[pyo3(signature = (dialect_tag, sql))]
    pub fn normalize(py: Python<'_>, dialect_tag: u16, sql: &str) -> PyResult<(String, usize)> {
        let handle = lookup_engine_handle(dialect_tag)?;
        py.detach(|| handle.normalize(sql))
            .map_err(PyRuntimeError::new_err)
    }

    #[staticmethod]
    #[pyo3(signature = (dialect_tag, dsn, max_size))]
    pub fn open_pool(py: Python<'_>, dialect_tag: u16, dsn: &str, max_size: u32) -> PyResult<u64> {
        let handle = lookup_engine_handle(dialect_tag)?;
        py.detach(|| handle.open_pool(dsn, max_size))
            .map_err(PyRuntimeError::new_err)
    }

    #[staticmethod]
    #[pyo3(signature = (dialect_tag, pool_id, frame))]
    pub fn execute<'py>(
        py: Python<'py>,
        dialect_tag: u16,
        pool_id: u64,
        frame: &[u8],
    ) -> PyResult<Bound<'py, PyBytes>> {
        let handle = lookup_engine_handle(dialect_tag)?;
        let response = py
            .detach(|| {
                handle.execute_with(
                    pool_id,
                    frame,
                    |slice| match catch_unwind(AssertUnwindSafe(|| {
                        if slice.len() <= SMALL_EXECUTE_PAYLOAD_BYTES {
                            let mut buf = Vec::new();
                            if buf.try_reserve_exact(slice.len()).is_err() {
                                return ExecutePayload::AllocFailed(None);
                            }
                            buf.extend_from_slice(slice);
                            ExecutePayload::Inline(buf)
                        } else {
                            Python::attach(|py| match copy_slice_to_pybytes_fallible(py, slice) {
                                Ok(py_bytes) => ExecutePayload::Py(py_bytes),
                                Err(err) => ExecutePayload::AllocFailed(Some(err)),
                            })
                        }
                    })) {
                        Ok(payload) => payload,
                        Err(panic_payload) => {
                            let msg = if let Some(s) = panic_payload.downcast_ref::<&str>() {
                                (*s).to_owned()
                            } else if let Some(s) = panic_payload.downcast_ref::<String>() {
                                s.clone()
                            } else {
                                "panic inside broker execute response visitor".to_owned()
                            };
                            ExecutePayload::Panicked(msg)
                        }
                    },
                    |payload| match payload {
                        ExecutePayload::Inline(bytes) => {
                            String::from_utf8_lossy(&bytes).into_owned()
                        }
                        ExecutePayload::Py(err_bytes) => Python::attach(move |py| {
                            let msg = String::from_utf8_lossy(err_bytes.as_bytes(py)).into_owned();
                            drop(err_bytes);
                            msg
                        }),
                        ExecutePayload::AllocFailed(err) => match err {
                            Some(err) => Python::attach(move |_py| {
                                let msg = err.to_string();
                                drop(err);
                                msg
                            }),
                            None => "out of memory allocating broker error response".to_owned(),
                        },
                        ExecutePayload::Panicked(msg) => msg,
                    },
                )
            })
            .map_err(PyRuntimeError::new_err)?;
        match response {
            ExecutePayload::Inline(bytes) => {
                Ok(copy_slice_to_pybytes_fallible(py, &bytes)?.into_bound(py))
            }
            ExecutePayload::Py(py_bytes) => Ok(py_bytes.into_bound(py)),
            ExecutePayload::AllocFailed(Some(err)) => Err(err),
            ExecutePayload::AllocFailed(None) => Err(PyMemoryError::new_err(
                "out of memory allocating broker execute response",
            )),
            ExecutePayload::Panicked(msg) => Err(PyRuntimeError::new_err(msg)),
        }
    }

    #[staticmethod]
    #[pyo3(signature = (dialect_tag, pool_id))]
    pub fn close_pool(py: Python<'_>, dialect_tag: u16, pool_id: u64) -> PyResult<()> {
        let handle = lookup_engine_handle(dialect_tag)?;
        py.detach(|| handle.close_pool(pool_id));
        Ok(())
    }
}
