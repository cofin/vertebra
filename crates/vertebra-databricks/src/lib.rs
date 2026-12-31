//! `vertebra-databricks` crate and `vertebra.db.adapters.databricks._native` PyO3 extension module.

pub mod arrow_ipc;
pub mod arrow_rows;
pub mod async_client;
pub mod async_cursor;
pub mod client;
pub mod codec;
pub mod cursor;
pub mod download;
pub mod errors;
pub mod rest_client;
pub mod rest_models;
pub mod rest_results;
pub mod sync_client;
pub mod thrift_client;
pub mod thrift_decode;
pub mod thrift_fetch;
pub mod thrift_proto;
pub mod thrift_types;
pub mod token;

use pyo3::prelude::*;

pub(crate) const DATABRICKS_COMPLETION_DRAINER_ATTR: &str =
    "_vertebra_databricks_completion_drainer";

pub use vertebra_db::py_broker::FREE_THREADED;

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
        ],
    )?;
    Ok(())
}
