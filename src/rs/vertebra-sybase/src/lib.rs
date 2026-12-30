//! Native pure-Rust Sybase Adaptive Server (TDS 5.0) client extension for Vertebra.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vertebra_db::new_broker_engine_pycapsule;

pub mod arrow_export;
pub mod broker;
pub mod client;
pub mod codecs;
pub mod config;
pub mod cursor_async;
pub mod cursor_common;
pub mod cursor_sync;
pub mod errors;
pub mod exec;
pub mod params;
pub mod py_async;
pub mod py_params;
pub mod py_sync;
pub mod session;
pub mod stmt_cache;
pub mod tds;
pub mod tls;
pub mod transport;

/// Event-loop attribute name used by `vertebra.db.adapters.sybase._native` to attach its independent
/// `AsyncCompletionQueue` drainer without colliding with sibling extensions.
pub const SYBASE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_sybase_completion_drainer";

pub use py_async::AsyncSybaseClient;
pub use py_sync::SyncSybaseClient;
pub use vertebra_db::py_async::run_sync_with_completion_queue;
pub use vertebra_db::py_broker::FREE_THREADED;
pub use vertebra_db::{LeaseGuard, LeaseSlot};

use crate::broker::SybaseBrokerBackend;
use crate::params::rewrite_sybase_placeholders;

#[pyfunction(name = "rewrite_sybase_placeholders")]
fn py_rewrite_sybase_placeholders(sql: &str) -> (String, usize) {
    rewrite_sybase_placeholders(sql)
}

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for Sybase (`DIALECT_TAG_SYBASE = 16`).
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(SybaseBrokerBackend::new_capsule_backend()))
}

/// Native Sybase (TDS 5.0) Python extension module (`vertebra.db.adapters.sybase._native`).
#[pymodule(name = "_native", gil_used = false)]
pub fn _sybase(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "sybase",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_function(wrap_pyfunction!(py_rewrite_sybase_placeholders, m)?)?;
    m.add_class::<SyncSybaseClient>()?;
    m.add_class::<AsyncSybaseClient>()?;
    cursor_sync::register(m)?;
    cursor_async::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pymodule_exports_gil_used_false_classes_and_functions() {
        Python::initialize();
        Python::attach(|py| {
            let m = PyModule::new(py, "_sybase").expect("module");
            _sybase(py, &m).expect("init _sybase");

            assert!(!m.getattr("GIL_USED").unwrap().extract::<bool>().unwrap());
            assert!(m.getattr("__version__").is_ok());
            assert!(m.getattr("FREE_THREADED").is_ok());
            assert!(m.getattr("SyncSybaseClient").is_ok());
            assert!(m.getattr("AsyncSybaseClient").is_ok());
            assert!(m.getattr("SyncSybaseCursor").is_ok());
            assert!(m.getattr("AsyncSybaseCursor").is_ok());
            assert!(m.getattr("broker_engine_capsule").is_ok());

            let rewritten: (String, usize) = m
                .getattr("rewrite_sybase_placeholders")
                .unwrap()
                .call1(("SELECT :a",))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(rewritten, ("SELECT ?".to_string(), 1));
        });
    }
}
