//! Native DuckDB 2.0 client extension for Vertebra (`vertebra.db.adapters.duckdb._native`).
//!
//! Provides [`SyncDuckDBClient`] (executed on the calling thread with the GIL released) and
//! [`AsyncDuckDBClient`] (bridged through [`AsyncCompletionQueue`] + [`Notifier`]
//! via `vertebra_db::py_async::spawn_blocking_completion_with_cancel` with
//! `"_vertebra_duckdb_completion_drainer"`), zero-copy `VTBARROW` shared-memory
//! Arrow IPC cursors, and native `duckdb::Appender` bulk ingestion.

mod broker;
mod client;
mod cursor;
pub mod errors;
mod exec;
mod inner;
mod sql;
mod values;
pub(crate) mod wire_encode;
mod worker_slot;

use pyo3::prelude::*;
pub use vertebra_db::py_broker::FREE_THREADED;

pub use crate::broker::{DuckDBBrokerBackend, broker_engine_capsule};
pub use crate::client::{AsyncDuckDBClient, SyncDuckDBClient};
pub use crate::cursor::{AsyncDuckDBCursor, SyncDuckDBCursor};
pub use crate::inner::{
    ArrowResultPayload, BoundParams, BulkLoadSource, DuckDBInner, QueryResultSet,
    STATEMENT_FACTS_CAPACITY, ShmArrowPayload, StatementFacts, StatementOutcome,
};
pub use crate::sql::{normalize_named_sql, validate_sql_identifier};

pub(crate) const DUCKDB_COMPLETION_DRAINER_ATTR: &str = "_vertebra_duckdb_completion_drainer";

/// Native `vertebra.db.adapters.duckdb._native` Python extension module.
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
    Ok(())
}
