//! `vertebra-spanner` crate and `vertebra.db.adapters.spanner._native` PyO3 extension module.

pub mod arrow_ipc;
pub mod client;
pub mod codec;
#[cfg(feature = "pyo3")]
pub mod cursor;
pub mod errors;
#[cfg(feature = "pyo3")]
mod py_client;
pub mod rw_tx;

pub use crate::arrow_ipc::{
    DEFAULT_SPANNER_ARROW_BATCH_ROWS, SpannerArrowStream, spanner_error_to_transport,
    spanner_rows_to_record_batch, spanner_schema_to_arrow,
};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

#[cfg(feature = "pyo3")]
pub(crate) use py_client::spanner_val_to_py;
#[cfg(feature = "pyo3")]
pub use py_client::{
    AsyncSpannerClient, AsyncSpannerReadWriteTransaction, SyncSpannerClient,
    SyncSpannerReadWriteTransaction,
};
#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

#[cfg(feature = "pyo3")]
pub(crate) const SPANNER_COMPLETION_DRAINER_ATTR: &str = "_vertebra_spanner_completion_drainer";

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _spanner(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "spanner",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_class::<SyncSpannerClient>()?;
    m.add_class::<AsyncSpannerClient>()?;
    m.add_class::<SyncSpannerReadWriteTransaction>()?;
    m.add_class::<AsyncSpannerReadWriteTransaction>()?;
    cursor::register(m)?;
    Ok(())
}
