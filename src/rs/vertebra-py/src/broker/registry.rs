use std::sync::{Arc, RwLock};

use pyo3::exceptions::{PyRuntimeError, PyTypeError};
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
                    |slice| Python::attach(|py| PyBytes::new(py, slice).unbind()),
                    |err_bytes| {
                        Python::attach(move |py| {
                            let msg = String::from_utf8_lossy(err_bytes.as_bytes(py)).into_owned();
                            drop(err_bytes);
                            msg
                        })
                    },
                )
            })
            .map_err(PyRuntimeError::new_err)?;
        Ok(response.into_bound(py))
    }

    #[staticmethod]
    #[pyo3(signature = (dialect_tag, pool_id))]
    pub fn close_pool(py: Python<'_>, dialect_tag: u16, pool_id: u64) -> PyResult<()> {
        let handle = lookup_engine_handle(dialect_tag)?;
        py.detach(|| handle.close_pool(pool_id));
        Ok(())
    }
}
