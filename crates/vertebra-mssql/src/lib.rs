//! `vertebra-mssql` crate and `vertebra.db.adapters.mssql._native` PyO3 extension module.
//!
//! Provides pure-Rust Microsoft SQL Server (TDS 7.4) wire protocol execution, `PRELOGIN` and
//! TLS-in-TDS / strict TLS negotiation, Cloud SQL for SQL Server (`:3307`) mTLS dialing,
//! `sp_executesql` `@P1` RPC execution, `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVE TRANSACTION` control,
//! out-of-band `ATTENTION` (`0x06`) cancellation, `VTBARROW` zero-copy shared-memory Arrow IPC
//! materialization (`ShmCapsule`), and `BulkLoadRequest` ingestion.

pub mod arrow_export;
pub use crate::arrow_export::{MssqlArrowStream, mssql_error_to_transport};
pub mod broker;
pub mod browser;
pub mod bulk_load;
pub mod client;
pub mod codecs;
pub mod config;
#[cfg(feature = "pyo3")]
pub mod cursor;
pub mod errors;
pub mod params;
#[cfg(feature = "pyo3")]
mod py_client;
pub mod transport;

#[cfg(feature = "pyo3")]
use std::sync::Arc;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
#[cfg(feature = "pyo3")]
use vertebra_db::{new_broker_engine_pycapsule, rewrite_mssql_placeholders};

#[cfg(feature = "pyo3")]
use crate::broker::MssqlBrokerBackend;

#[cfg(feature = "pyo3")]
pub(crate) use py_client::run_sync_with_completion_queue;
#[cfg(feature = "pyo3")]
pub use py_client::{AsyncMSSQLClient, SyncMSSQLClient};
/// Whether this build targets free-threaded Python (3.14t+).
#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

/// Event-loop attribute name used by `vertebra.db.adapters.mssql._native` to attach its independent
/// [`vertebra_core::notify::AsyncCompletionQueue`] drainer without colliding with sibling extensions.
pub const MSSQL_COMPLETION_DRAINER_ATTR: &str = "_vertebra_mssql_completion_drainer";

#[cfg(feature = "pyo3")]
#[pyfunction(name = "rewrite_mssql_placeholders")]
fn py_rewrite_mssql_placeholders(sql: &str) -> (String, usize) {
    rewrite_mssql_placeholders(sql)
}

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for SQL Server (`DIALECT_TAG_MSSQL = 5`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(MssqlBrokerBackend::new_capsule_backend()))
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _mssql(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "mssql",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_function(wrap_pyfunction!(py_rewrite_mssql_placeholders, m)?)?;
    m.add_class::<SyncMSSQLClient>()?;
    m.add_class::<AsyncMSSQLClient>()?;
    cursor::register(m)?;
    Ok(())
}
