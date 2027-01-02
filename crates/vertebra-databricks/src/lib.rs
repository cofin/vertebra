//! `vertebra-databricks` crate and `vertebra.db.adapters.databricks._native` PyO3 extension module.

pub mod arrow_ipc;
pub mod arrow_rows;
#[cfg(feature = "pyo3")]
pub mod async_client;
#[cfg(feature = "pyo3")]
pub mod async_cursor;
pub mod broker;
pub mod client;
pub mod codec;
#[cfg(feature = "pyo3")]
pub mod cursor;
pub mod download;
pub mod errors;
pub mod rest_client;
pub mod rest_models;
pub mod rest_results;
#[cfg(feature = "pyo3")]
pub mod sync_client;
pub mod thrift_client;
pub mod thrift_decode;
pub mod thrift_fetch;
pub mod thrift_proto;
pub mod thrift_types;
pub mod token;

pub use crate::arrow_ipc::{
    DatabricksArrowStream, DatabricksCancelHandle, DatabricksIpcChunk,
    databricks_error_to_transport,
};
pub use crate::broker::DatabricksBrokerBackend;
#[cfg(feature = "pyo3")]
pub use crate::broker::broker_engine_capsule;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

#[cfg(feature = "pyo3")]
pub(crate) const DATABRICKS_COMPLETION_DRAINER_ATTR: &str =
    "_vertebra_databricks_completion_drainer";

#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _databricks(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "databricks",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_function(wrap_pyfunction!(broker::broker_engine_capsule, m)?)?;
    cursor::register(m)?;
    async_cursor::register(m)?;
    sync_client::register(m)?;
    async_client::register(m)?;
    m.add(
        "__all__",
        vec![
            "FREE_THREADED",
            "GIL_USED",
            "AsyncDatabricksClient",
            "AsyncDatabricksCursor",
            "SyncDatabricksClient",
            "SyncDatabricksCursor",
            "__version__",
            "broker_engine_capsule",
        ],
    )?;
    Ok(())
}
