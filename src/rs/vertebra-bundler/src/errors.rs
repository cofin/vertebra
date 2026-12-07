//! Error types for vertebra-bundler

use pyo3::PyErr;
use pyo3::exceptions::PyRuntimeError;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum BundlerError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Parse error in {path}: {message}")]
    Parse { path: String, message: String },

    #[error("Transform error: {0}")]
    Transform(String),

    #[error("Watcher error: {0}")]
    Watcher(String),

    #[error("SSR error: {0}")]
    Ssr(String),

    #[error("SSR pool exhausted — all workers busy")]
    PoolExhausted,

    #[error("npm error: {0}")]
    Npm(String),

    #[error("Lockfile error: {0}")]
    Lockfile(String),

    #[error("JS test runner error: {0}")]
    TestRunner(String),

    #[error("Lock poisoned: {0}")]
    Poisoned(&'static str),
}

impl From<BundlerError> for PyErr {
    fn from(err: BundlerError) -> PyErr {
        PyRuntimeError::new_err(err.to_string())
    }
}

pub type Result<T> = std::result::Result<T, BundlerError>;
