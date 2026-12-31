//! Synchronous `SyncMongoDBClient` PyO3 binding releasing the GIL on blocking calls.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

use crate::py_client_args::impl_mongo_client;
use crate::py_cursor::SyncMongoDBCursor;
use crate::py_raw_cursor::SyncMongoDBRawCursor;

impl_mongo_client!(
    mode = sync,
    name = SyncMongoDBClient(
        "SyncMongoDBClient",
        "Synchronous MongoDB client releasing the GIL via `py.detach` for every blocking call."
    ),
    cursor = SyncMongoDBCursor,
    raw_cursor = SyncMongoDBRawCursor,
    ret_bool = bool,
    ret_dict = Py<PyDict>,
    ret_bytes = Py<PyBytes>,
    ret_any = Py<PyAny>,
    ret_list = Py<PyList>,
    ret_names = Vec<String>,
    extra = {
        pub fn close(&self, py: Python<'_>) {
            let engine = Arc::clone(&self.engine);
            py.detach(|| vertebra_db::py_async::block_on_db(async move { engine.close().await }));
        }

        pub fn __enter__<'py>(slf: Bound<'py, Self>) -> Bound<'py, Self> {
            slf
        }

        pub fn __exit__(
            &self,
            py: Python<'_>,
            exc_type: Option<&Bound<'_, PyAny>>,
            exc_val: Option<&Bound<'_, PyAny>>,
            exc_tb: Option<&Bound<'_, PyAny>>,
        ) -> bool {
            let _ = (exc_type, exc_val, exc_tb);
            self.close(py);
            false
        }
    },
);

/// Register `SyncMongoDBClient` on `vertebra.db.adapters.mongodb._native`.
pub fn register_py_sync_client(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncMongoDBClient>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::py_client_args::{
        DEFAULT_APP_NAME, DEFAULT_CLIENT_CONNECT_TIMEOUT_MS,
        DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS, DEFAULT_TLS_PROFILE,
        DEFAULT_UUID_REPRESENTATION,
    };
    use vertebra_db::py_errors::resolve_db_exceptions;

    fn make_client(py: Python<'_>, uri: &str) -> SyncMongoDBClient {
        SyncMongoDBClient::new(
            py,
            uri.to_string(),
            None,
            Some(DEFAULT_APP_NAME.to_string()),
            None,
            None,
            None,
            None,
            None,
            DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS,
            Some(DEFAULT_CLIENT_CONNECT_TIMEOUT_MS),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            DEFAULT_TLS_PROFILE.to_string(),
            None,
            None,
            None,
            false,
            false,
            false,
            false,
            false,
            DEFAULT_UUID_REPRESENTATION.to_string(),
            None,
            None,
            None,
        )
        .expect("construct SyncMongoDBClient")
    }

    #[test]
    fn test_sync_client_repr_redacts_password() {
        Python::attach(|py| {
            let client = make_client(py, "mongodb://u:secret@127.0.0.1:1/app");
            assert!(!client.closed());
            let repr = client.__repr__();
            assert!(!repr.contains("secret"), "repr leaked password: {repr}");
            assert!(repr.contains("closed=false"));
        });
    }

    #[test]
    fn test_sync_client_close_and_context_manager() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let client = make_client(py, "mongodb://127.0.0.1:1/app");
            assert!(!client.__exit__(py, None, None, None));
            assert!(client.closed());

            let err = client
                .ping(py, None)
                .expect_err("ping on closed client must raise InterfaceError");
            assert!(err.is_instance(py, types.interface.bind(py)));

            client.close(py);
            assert!(client.closed());
        });
    }

    #[test]
    fn test_sync_client_rejects_malformed_raw_command() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let client = make_client(py, "mongodb://127.0.0.1:1/app");
            let err = client
                .run_raw_command(py, b"\x01\x02", None)
                .expect_err("malformed raw BSON command must raise DataError offline");
            assert!(err.is_instance(py, types.data.bind(py)));
        });
    }
}
