//! Native DuckDB 2.0 client extension for Vertebra (`vertebra.db.adapters.duckdb._native`).
//!
//! Provides [`SyncDuckDBClient`] (executed on the calling thread with the GIL released) and
//! [`AsyncDuckDBClient`] (bridged through [`AsyncCompletionQueue`] + [`Notifier`]
//! via `vertebra_db::py_async::spawn_blocking_completion_with_cancel` with
//! `"_vertebra_duckdb_completion_drainer"`), zero-copy `VTBARROW` shared-memory
//! Arrow IPC cursors, and native `duckdb::Appender` bulk ingestion.

mod broker;
#[cfg(feature = "pyo3")]
mod client;
#[cfg(feature = "pyo3")]
mod cursor;
pub mod errors;
mod exec;
mod inner;
mod sql;
#[cfg(feature = "pyo3")]
mod values;
#[cfg(any(feature = "pyo3", test))]
pub(crate) mod wire_encode;
mod worker_slot;

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

pub use crate::broker::DuckDBBrokerBackend;
#[cfg(feature = "pyo3")]
pub use crate::broker::broker_engine_capsule;
#[cfg(feature = "pyo3")]
pub use crate::client::{AsyncDuckDBClient, SyncDuckDBClient};
#[cfg(feature = "pyo3")]
pub use crate::cursor::{AsyncDuckDBCursor, SyncDuckDBCursor};
pub use crate::exec::{DuckDBArrowStream, DuckDBCancelHandle};
pub use crate::inner::{
    ArrowResultPayload, BoundParams, BulkLoadSource, CancelFlag, ColumnHint,
    DEFAULT_STATEMENT_CACHE_SIZE, DuckDBInner, PointColumnMode, PointQueryResult, PointRow,
    QueryResultSet, STATEMENT_FACTS_CAPACITY, ShmArrowPayload, StatementFacts, StatementOutcome,
};
pub use crate::sql::{normalize_named_sql, validate_sql_identifier};

#[cfg(feature = "pyo3")]
pub(crate) const DUCKDB_COMPLETION_DRAINER_ATTR: &str = "_vertebra_duckdb_completion_drainer";

#[cfg(feature = "pyo3")]
#[pyfunction]
fn evict_idle_readers_after_seconds(
    py: Python<'_>,
    client: &SyncDuckDBClient,
    seconds: f64,
) -> PyResult<()> {
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "seconds must be finite and >= 0.0",
        ));
    }
    let delta = std::time::Duration::from_secs_f64(seconds);
    py.detach(|| {
        client
            .inner
            .evict_idle_readers_at(std::time::Instant::now() + delta);
    });
    Ok(())
}

#[cfg(feature = "pyo3")]
fn register_testing_helpers(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    let testing = PyModule::new(py, "vertebra.db.adapters.duckdb._native._testing")?;
    testing.setattr("__doc__", "Internal native DuckDB test helpers.")?;
    testing.add_function(wrap_pyfunction!(
        evict_idle_readers_after_seconds,
        &testing
    )?)?;
    // Attach via setattr rather than add_submodule so `_testing` stays out of `__all__`.
    m.setattr("_testing", &testing)
}

/// Native `vertebra.db.adapters.duckdb._native` Python extension module.
#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _duckdb(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let max_blocking = std::thread::available_parallelism()
        .map(|n| n.get().clamp(4, 16))
        .unwrap_or(4);
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "duckdb",
        default_workers: Some(1),
        max_blocking_threads: Some(max_blocking),
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add(
        "DatabaseError",
        vertebra_db::py_errors::resolve_db_exceptions(m.py())?
            .database
            .bind(m.py()),
    )?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_class::<SyncDuckDBClient>()?;
    m.add_class::<AsyncDuckDBClient>()?;
    m.add_class::<SyncDuckDBCursor>()?;
    m.add_class::<AsyncDuckDBCursor>()?;
    m.add(
        "__all__",
        vec![
            "FREE_THREADED",
            "GIL_USED",
            "AsyncDuckDBClient",
            "AsyncDuckDBCursor",
            "DatabaseError",
            "SyncDuckDBClient",
            "SyncDuckDBCursor",
            "__version__",
            "broker_engine_capsule",
        ],
    )?;
    register_testing_helpers(m)?;
    Ok(())
}
