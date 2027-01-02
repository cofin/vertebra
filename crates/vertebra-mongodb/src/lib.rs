//! `vertebra-mongodb` — Pure-Rust MongoDB and wire-compatible document database extension (`vertebra.db.adapters.mongodb._native`).

pub mod arrow_export;
pub mod arrow_schema;
#[cfg(feature = "pyo3")]
pub mod bson_decode;
#[cfg(feature = "pyo3")]
pub mod bson_encode;
#[cfg(feature = "pyo3")]
pub mod bson_markers;
#[cfg(feature = "pyo3")]
pub mod bson_types;
pub mod config;
pub mod cursor;
pub mod engine;
pub mod error;
#[cfg(feature = "pyo3")]
pub mod oidc;
#[cfg(feature = "pyo3")]
pub mod py_async_client;
#[cfg(feature = "pyo3")]
pub mod py_client_args;
#[cfg(feature = "pyo3")]
pub mod py_cursor;
#[cfg(feature = "pyo3")]
pub mod py_raw_cursor;
#[cfg(feature = "pyo3")]
pub mod py_sync_client;
pub mod tls_ca;

pub use crate::arrow_export::{
    MongoArrowStream, MongoCursorCancelHandle, mongo_error_to_transport,
};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

#[cfg(feature = "pyo3")]
pub const FREE_THREADED: bool = cfg!(Py_GIL_DISABLED);
pub const AWS_AUTH_COMPILED: bool = cfg!(feature = "aws-auth");
pub const GSSAPI_AUTH_COMPILED: bool = cfg!(feature = "gssapi-auth");

/// Sorted public exports exposed on `vertebra.db.adapters.mongodb._native.__all__`.
#[cfg(feature = "pyo3")]
pub const MODULE_EXPORTS: &[&str] = &[
    "AWS_AUTH_COMPILED",
    "AsyncMongoDBClient",
    "AsyncMongoDBCursor",
    "AsyncMongoDBRawCursor",
    "BsonBinary",
    "BsonJavaScript",
    "BsonRegex",
    "BsonSymbol",
    "BsonTimestamp",
    "BsonUndefined",
    "Decimal128",
    "FREE_THREADED",
    "GIL_USED",
    "GSSAPI_AUTH_COMPILED",
    "Int32",
    "Int64",
    "MaxKey",
    "MinKey",
    "ObjectId",
    "SyncMongoDBClient",
    "SyncMongoDBCursor",
    "SyncMongoDBRawCursor",
    "__version__",
    "bson_size",
    "bson_type_name",
    "decode_bson",
    "encode_bson",
];

#[cfg(feature = "pyo3")]
fn populate_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::install_rustls_provider();
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add("AWS_AUTH_COMPILED", AWS_AUTH_COMPILED)?;
    m.add("GSSAPI_AUTH_COMPILED", GSSAPI_AUTH_COMPILED)?;
    bson_types::register_bson_types(m)?;
    bson_markers::register_bson_markers(m)?;
    bson_encode::register_bson_encode(m)?;
    bson_decode::register_bson_decode(m)?;
    py_cursor::register_py_cursors(m)?;
    py_raw_cursor::register_py_raw_cursors(m)?;
    py_sync_client::register_py_sync_client(m)?;
    py_async_client::register_py_async_client(m)?;
    m.add("__all__", MODULE_EXPORTS.to_vec())?;
    Ok(())
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
fn _mongodb(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "mongodb",
        default_workers: None,
        max_blocking_threads: None,
    });
    populate_module(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aws_auth_compiled_matches_feature() {
        assert_eq!(AWS_AUTH_COMPILED, cfg!(feature = "aws-auth"));
    }

    #[test]
    fn gssapi_auth_compiled_matches_feature() {
        assert_eq!(GSSAPI_AUTH_COMPILED, cfg!(feature = "gssapi-auth"));
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn module_exports_resolve_and_gil_used_is_false() {
        Python::attach(|py| {
            let module = PyModule::new(py, "_mongodb").expect("create _mongodb test module");
            populate_module(&module).expect("populate _mongodb module");

            let gil_used: bool = module
                .getattr("GIL_USED")
                .expect("GIL_USED")
                .extract()
                .expect("GIL_USED bool");
            assert!(!gil_used);

            let exports: Vec<String> = module
                .getattr("__all__")
                .expect("__all__")
                .extract()
                .expect("__all__ list[str]");
            assert_eq!(exports.len(), MODULE_EXPORTS.len());
            for name in &exports {
                assert!(
                    module.getattr(name.as_str()).is_ok(),
                    "missing __all__ export {name:?}"
                );
            }
        });
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn module_all_is_sorted() {
        Python::attach(|py| {
            let module = PyModule::new(py, "_mongodb").expect("create _mongodb test module");
            populate_module(&module).expect("populate _mongodb module");

            let exports: Vec<String> = module
                .getattr("__all__")
                .expect("__all__")
                .extract()
                .expect("__all__ list[str]");
            let mut sorted = exports.clone();
            sorted.sort();
            assert_eq!(exports, sorted, "__all__ must be sorted");
        });
    }
}
