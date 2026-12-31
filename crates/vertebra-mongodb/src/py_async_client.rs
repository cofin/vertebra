//! Asynchronous `AsyncMongoDBClient` PyO3 binding routing work through the MongoDB completion drainer.

use std::sync::Arc;

use pyo3::prelude::*;
use vertebra_db::py_async::TaskAwaitable;

use crate::py_client_args::impl_mongo_client;
use crate::py_cursor::AsyncMongoDBCursor;
use crate::py_raw_cursor::AsyncMongoDBRawCursor;

impl_mongo_client!(
    mode = async,
    name = AsyncMongoDBClient(
        "AsyncMongoDBClient",
        "Asynchronous MongoDB client returning awaitable `TaskAwaitable` handles."
    ),
    cursor = AsyncMongoDBCursor,
    raw_cursor = AsyncMongoDBRawCursor,
    ret_bool = TaskAwaitable,
    ret_dict = TaskAwaitable,
    ret_bytes = TaskAwaitable,
    ret_any = TaskAwaitable,
    ret_list = TaskAwaitable,
    ret_names = TaskAwaitable,
    extra = {
        pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
            let engine = Arc::clone(&self.engine);
            crate::py_cursor::spawn_mongo_task(
                py,
                async move {
                    engine.close().await;
                    Ok::<(), crate::error::MongoError>(())
                },
                |py, ()| Ok(py.None()),
            )
        }

        pub fn aclose(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
            self.close(py)
        }

        pub fn __aenter__<'py>(
            slf: Bound<'py, Self>,
        ) -> PyResult<Py<vertebra_db::py_async::ReadyAwaitable>> {
            let py = slf.py();
            vertebra_db::py_async::ready_ok(py, slf.into_any().unbind())
        }

        pub fn __aexit__(
            &self,
            py: Python<'_>,
            exc_type: Option<&Bound<'_, PyAny>>,
            exc_val: Option<&Bound<'_, PyAny>>,
            exc_tb: Option<&Bound<'_, PyAny>>,
        ) -> PyResult<TaskAwaitable> {
            let _ = (exc_type, exc_val, exc_tb);
            let engine = Arc::clone(&self.engine);
            crate::py_cursor::spawn_mongo_task(
                py,
                async move {
                    engine.close().await;
                    Ok::<(), crate::error::MongoError>(())
                },
                |py, ()| Ok(false.into_pyobject(py)?.to_owned().into_any().unbind()),
            )
        }
    },
);

/// Register `AsyncMongoDBClient` on `vertebra.db.adapters.mongodb._native`.
pub fn register_py_async_client(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<AsyncMongoDBClient>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use pyo3::types::PyDict;
    use vertebra_db::py_async::block_on_db;
    use vertebra_db::py_errors::resolve_db_exceptions;

    use super::*;
    use crate::py_client_args::{
        DEFAULT_APP_NAME, DEFAULT_CLIENT_CONNECT_TIMEOUT_MS,
        DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS, DEFAULT_TLS_PROFILE,
        DEFAULT_UUID_REPRESENTATION,
    };

    fn make_async_client(py: Python<'_>, uri: &str) -> PyResult<AsyncMongoDBClient> {
        AsyncMongoDBClient::new(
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
    }

    #[test]
    fn test_async_client_construction_and_repr() {
        Python::attach(|py| {
            let client =
                make_async_client(py, "mongodb://u:secret@127.0.0.1:1/app").expect("build client");
            assert!(!client.closed());
            let repr = client.__repr__();
            assert!(!repr.contains("secret"), "repr leaked password: {repr}");
            assert!(repr.contains("closed=false"));
        });
    }

    #[test]
    fn test_async_client_rejects_invalid_uri() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let err = match make_async_client(py, "http://localhost") {
                Ok(_) => panic!("invalid URI must fail"),
                Err(err) => err,
            };
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_async_client_closed_ping_raises_interface_error() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let client =
                make_async_client(py, "mongodb://127.0.0.1:1/app").expect("build async client");
            let engine = Arc::clone(&client.engine);
            py.detach(|| block_on_db(async move { engine.close().await }));
            assert!(client.closed());

            let py_client = Bound::new(py, client).expect("bind async client");
            let globals = PyDict::new(py);
            globals.set_item("client", &py_client).unwrap();
            globals
                .set_item("InterfaceError", types.interface.bind(py))
                .unwrap();

            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    try:\n",
                "        await client.ping()\n",
                "    except InterfaceError:\n",
                "        return True\n",
                "    return False\n",
                "raised = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None)
                .expect("run asyncio test");
            let raised: bool = globals
                .get_item("raised")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(
                raised,
                "closed AsyncMongoDBClient.ping() must raise InterfaceError"
            );
        });
    }
}
