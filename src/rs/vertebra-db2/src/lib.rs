//! Native pure-Rust IBM Db2 LUW (DRDA) client, connection pool, PEP 249 cursors, Arrow IPC
//! streaming, progressive LOB streaming, and SHM checkout broker for Vertebra (`vertebra._db2`).

pub mod arrow_export;
pub mod async_client;
pub mod async_pool;
pub mod broker;
pub mod codecs;
pub mod config;
pub mod connection;
pub mod cursor;
pub mod errors;
pub mod pool;
pub mod py_codecs;
pub mod py_common;
pub mod runner;
pub mod secrets;
pub mod streaming;
pub mod sync_client;
pub mod sync_pool;
pub mod transport;

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vertebra_db::new_broker_engine_pycapsule;

pub use vertebra_db::py_broker::FREE_THREADED;

use crate::async_client::{AsyncDb2ArrowStream, AsyncDb2Client, AsyncDb2LobReader};
use crate::async_pool::AsyncDb2Pool;
use crate::broker::Db2BrokerBackend;
use crate::sync_client::{SyncDb2ArrowStream, SyncDb2Client, SyncDb2LobReader};
use crate::sync_pool::SyncDb2Pool;

/// Indicates that `vertebra._db2` declares `gil_used = false` for free-threaded CPython.
pub const GIL_USED: bool = false;

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for IBM Db2 (`DIALECT_TAG_DB2 = 15`).
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(Db2BrokerBackend::new_capsule_backend()))
}

#[pymodule(gil_used = false)]
pub fn _db2(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", GIL_USED)?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_class::<SyncDb2Client>()?;
    m.add_class::<AsyncDb2Client>()?;
    m.add_class::<SyncDb2Pool>()?;
    m.add_class::<AsyncDb2Pool>()?;
    m.add_class::<SyncDb2LobReader>()?;
    m.add_class::<AsyncDb2LobReader>()?;
    m.add_class::<SyncDb2ArrowStream>()?;
    m.add_class::<AsyncDb2ArrowStream>()?;
    cursor::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_db2_module_exports_and_version() {
        Python::initialize();
        Python::attach(|py| {
            let module = PyModule::new(py, "_db2").expect("create module");
            _db2(&module).expect("init _db2");

            let expected = [
                "__version__",
                "FREE_THREADED",
                "GIL_USED",
                "broker_engine_capsule",
                "SyncDb2Client",
                "AsyncDb2Client",
                "SyncDb2Pool",
                "AsyncDb2Pool",
                "SyncDb2Cursor",
                "AsyncDb2Cursor",
                "SyncDb2LobReader",
                "AsyncDb2LobReader",
                "SyncDb2ArrowStream",
                "AsyncDb2ArrowStream",
            ];
            for name in expected {
                assert!(
                    module.hasattr(name).expect("hasattr"),
                    "missing expected export `{name}` on vertebra._db2"
                );
            }

            let version: String = module
                .getattr("__version__")
                .expect("__version__")
                .extract()
                .expect("str");
            assert_eq!(version, env!("CARGO_PKG_VERSION"));

            let gil_used: bool = module
                .getattr("GIL_USED")
                .expect("GIL_USED")
                .extract()
                .expect("bool");
            assert!(!gil_used);

            let capsule = module
                .getattr("broker_engine_capsule")
                .expect("capsule fn")
                .call0()
                .expect("call capsule");
            assert!(!capsule.is_none());
        });
    }
}
