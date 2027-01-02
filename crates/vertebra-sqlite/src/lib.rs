//! Standalone SQLite 3.45+ PyO3 extension (`vertebra.db.adapters.sqlite._native`).

pub mod arrow_bridge;
mod broker;
#[cfg(feature = "pyo3")]
mod client;
pub mod config;
#[cfg(feature = "pyo3")]
mod cursor;
pub mod errors;
pub mod value;
pub mod worker;

pub use arrow_bridge::{SqliteArrowStream, SqliteCancelHandle};
pub use broker::SqliteBrokerBackend;
#[cfg(feature = "pyo3")]
pub use broker::broker_engine_capsule;
#[cfg(feature = "pyo3")]
pub use client::{AsyncSQLiteClient, SyncSQLiteClient};
#[cfg(feature = "pyo3")]
pub use cursor::{AsyncSQLiteCursor, SyncSQLiteCursor};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

/// Extension module initialization.
#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
fn _sqlite(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    let max_blocking = std::thread::available_parallelism()
        .map(|n| n.get().clamp(4, 8))
        .unwrap_or(4);
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "sqlite",
        default_workers: Some(1),
        max_blocking_threads: Some(max_blocking),
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add("SQLITE_VERSION", rusqlite::version())?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_class::<SyncSQLiteClient>()?;
    m.add_class::<AsyncSQLiteClient>()?;
    m.add_class::<SyncSQLiteCursor>()?;
    m.add_class::<AsyncSQLiteCursor>()?;
    m.add(
        "__all__",
        vec![
            "AsyncSQLiteClient",
            "AsyncSQLiteCursor",
            "FREE_THREADED",
            "GIL_USED",
            "SQLITE_VERSION",
            "SyncSQLiteClient",
            "SyncSQLiteCursor",
            "__version__",
            "broker_engine_capsule",
        ],
    )?;
    let _ = py;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "pyo3")]
    use super::*;

    #[test]
    fn test_sqlite_version_and_gil() {
        assert!(
            rusqlite::version_number() >= 3_045_000,
            "SQLite bundled version must be >= 3.45.0, got {}",
            rusqlite::version_number()
        );
        #[cfg(feature = "pyo3")]
        const {
            assert!(!FREE_THREADED || cfg!(Py_GIL_DISABLED))
        };
    }
}
