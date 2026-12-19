//! Asynchronous `AsyncMongoDBClient` PyO3 binding routing work through the MongoDB completion drainer.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_db::py_async::{ReadyAwaitable, TaskAwaitable, ready_ok};

use crate::arrow_schema::parse_schema_specs;
use crate::bson_decode::document_to_py_dict;
use crate::engine::{AggregateParams, FindParams, MongoEngine};
use crate::error::MongoError;
use crate::py_client_args::{
    ClientArgs, DEFAULT_APP_NAME, DEFAULT_CLIENT_CONNECT_TIMEOUT_MS,
    DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS, DEFAULT_TLS_PROFILE, DEFAULT_UUID_REPRESENTATION,
    build_engine, docs_to_py_list, filter_or_empty, optional_document, pipeline, required_document,
};
use crate::py_cursor::{AsyncMongoDBCursor, arrow_part_to_py, spawn_mongo_task};
use crate::py_raw_cursor::AsyncMongoDBRawCursor;

/// Asynchronous MongoDB client returning awaitable `TaskAwaitable` handles.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "AsyncMongoDBClient",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "AsyncMongoDBClient",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct AsyncMongoDBClient {
    engine: Arc<MongoEngine>,
}

#[pymethods]
impl AsyncMongoDBClient {
    #[new]
    #[pyo3(signature = (
        uri,
        database = None,
        app_name = Some(DEFAULT_APP_NAME.to_string()),
        username = None,
        password = None,
        auth_source = None,
        auth_mechanism = None,
        oidc_callback = None,
        server_selection_timeout_ms = DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS,
        connect_timeout_ms = Some(DEFAULT_CLIENT_CONNECT_TIMEOUT_MS),
        socket_timeout_ms = None,
        max_pool_size = None,
        min_pool_size = None,
        max_idle_time_ms = None,
        retry_writes = None,
        retry_reads = None,
        direct_connection = None,
        load_balanced = None,
        tls = None,
        tls_profile = DEFAULT_TLS_PROFILE.to_string(),
        tls_ca_file = None,
        tls_ca_pem = None,
        tls_cert_key_file = None,
        tls_allow_invalid_certificates = false,
        tls_allow_invalid_hostnames = false,
        use_aws_rds_ca = false,
        preserve_int_types = false,
        preserve_binary = false,
        uuid_representation = DEFAULT_UUID_REPRESENTATION.to_string(),
        gssapi_service_name = None,
        gssapi_service_realm = None,
        gssapi_canonicalize_host_name = None
    ))]
    pub fn new(
        py: Python<'_>,
        uri: String,
        database: Option<String>,
        app_name: Option<String>,
        username: Option<String>,
        password: Option<String>,
        auth_source: Option<String>,
        auth_mechanism: Option<String>,
        oidc_callback: Option<Bound<'_, PyAny>>,
        server_selection_timeout_ms: u64,
        connect_timeout_ms: Option<u64>,
        socket_timeout_ms: Option<u64>,
        max_pool_size: Option<u32>,
        min_pool_size: Option<u32>,
        max_idle_time_ms: Option<u64>,
        retry_writes: Option<bool>,
        retry_reads: Option<bool>,
        direct_connection: Option<bool>,
        load_balanced: Option<bool>,
        tls: Option<bool>,
        tls_profile: String,
        tls_ca_file: Option<String>,
        tls_ca_pem: Option<String>,
        tls_cert_key_file: Option<String>,
        tls_allow_invalid_certificates: bool,
        tls_allow_invalid_hostnames: bool,
        use_aws_rds_ca: bool,
        preserve_int_types: bool,
        preserve_binary: bool,
        uuid_representation: String,
        gssapi_service_name: Option<String>,
        gssapi_service_realm: Option<String>,
        gssapi_canonicalize_host_name: Option<String>,
    ) -> PyResult<Self> {
        let engine = build_engine(
            py,
            ClientArgs {
                uri,
                database,
                app_name,
                username,
                password,
                auth_source,
                auth_mechanism,
                oidc_callback,
                server_selection_timeout_ms,
                connect_timeout_ms,
                socket_timeout_ms,
                max_pool_size,
                min_pool_size,
                max_idle_time_ms,
                retry_writes,
                retry_reads,
                direct_connection,
                load_balanced,
                tls,
                tls_profile,
                tls_ca_file,
                tls_ca_pem,
                tls_cert_key_file,
                tls_allow_invalid_certificates,
                tls_allow_invalid_hostnames,
                use_aws_rds_ca,
                preserve_int_types,
                preserve_binary,
                uuid_representation,
                gssapi_service_name,
                gssapi_service_realm,
                gssapi_canonicalize_host_name,
            },
        )?;
        Ok(Self { engine })
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.engine.is_closed()
    }

    pub fn __repr__(&self) -> String {
        format!(
            "AsyncMongoDBClient(uri={:?}, closed={})",
            self.engine.redacted_uri(),
            self.engine.is_closed()
        )
    }

    #[pyo3(signature = (database = None))]
    pub fn ping(&self, py: Python<'_>, database: Option<String>) -> PyResult<TaskAwaitable> {
        let engine = Arc::clone(&self.engine);
        spawn_mongo_task(
            py,
            async move { engine.ping(database.as_deref()).await },
            |py, ok| Ok(ok.into_pyobject(py)?.to_owned().into_any().unbind()),
        )
    }

    #[pyo3(signature = (command, database = None))]
    pub fn run_command(
        &self,
        py: Python<'_>,
        command: &Bound<'_, PyAny>,
        database: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        let doc = required_document(command)?;
        let engine = Arc::clone(&self.engine);
        let opts = self.engine.decode_options();
        spawn_mongo_task(
            py,
            async move { engine.run_command(database.as_deref(), doc).await },
            move |py, reply| Ok(document_to_py_dict(py, &reply, opts)?.into_any().unbind()),
        )
    }

    #[pyo3(signature = (command, database = None))]
    pub fn run_raw_command(
        &self,
        py: Python<'_>,
        command: &[u8],
        database: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        let owned = command.to_vec();
        let engine = Arc::clone(&self.engine);
        spawn_mongo_task(
            py,
            async move { engine.run_raw_command(database.as_deref(), owned).await },
            |py, reply| Ok(PyBytes::new(py, &reply).into_any().unbind()),
        )
    }

    #[pyo3(signature = (command, database = None, batch_size = None, raw = false))]
    pub fn run_cursor_command(
        &self,
        py: Python<'_>,
        command: &Bound<'_, PyAny>,
        database: Option<String>,
        batch_size: Option<u32>,
        raw: bool,
    ) -> PyResult<TaskAwaitable> {
        let doc = required_document(command)?;
        let engine = Arc::clone(&self.engine);
        let opts = self.engine.decode_options();
        spawn_mongo_task(
            py,
            async move {
                engine
                    .run_cursor_command(database.as_deref(), doc, batch_size)
                    .await
            },
            move |py, handle| {
                let shared = Arc::new(handle);
                if raw {
                    Ok(Py::new(py, AsyncMongoDBRawCursor::from_handle(shared))?.into_any())
                } else {
                    Ok(Py::new(py, AsyncMongoDBCursor::from_handle(shared, opts))?.into_any())
                }
            },
        )
    }

    #[pyo3(signature = (collection, pipeline, database = None, max_time_ms = None, allow_disk_use = None, batch_size = None, raw = false))]
    pub fn aggregate(
        &self,
        py: Python<'_>,
        collection: Option<String>,
        pipeline: &Bound<'_, PyAny>,
        database: Option<String>,
        max_time_ms: Option<u64>,
        allow_disk_use: Option<bool>,
        batch_size: Option<u32>,
        raw: bool,
    ) -> PyResult<TaskAwaitable> {
        let stages = self::pipeline(pipeline)?;
        let params = AggregateParams {
            database,
            collection,
            pipeline: stages,
            max_time_ms,
            allow_disk_use,
            batch_size,
        };
        let engine = Arc::clone(&self.engine);
        let opts = self.engine.decode_options();
        spawn_mongo_task(
            py,
            async move { engine.aggregate(params).await },
            move |py, handle| {
                let shared = Arc::new(handle);
                if raw {
                    Ok(Py::new(py, AsyncMongoDBRawCursor::from_handle(shared))?.into_any())
                } else {
                    Ok(Py::new(py, AsyncMongoDBCursor::from_handle(shared, opts))?.into_any())
                }
            },
        )
    }

    #[pyo3(signature = (collection, pipeline, database = None, schema = None, max_time_ms = None, allow_disk_use = None, batch_size = None))]
    pub fn aggregate_arrow(
        &self,
        py: Python<'_>,
        collection: Option<String>,
        pipeline: &Bound<'_, PyAny>,
        database: Option<String>,
        schema: Option<Vec<(String, String)>>,
        max_time_ms: Option<u64>,
        allow_disk_use: Option<bool>,
        batch_size: Option<u32>,
    ) -> PyResult<TaskAwaitable> {
        if let Some(ref raw_specs) = schema {
            parse_schema_specs(raw_specs).map_err(|e| e.to_py_err(py))?;
        }
        let stages = self::pipeline(pipeline)?;
        let params = AggregateParams {
            database,
            collection,
            pipeline: stages,
            max_time_ms,
            allow_disk_use,
            batch_size,
        };
        let engine = Arc::clone(&self.engine);
        spawn_mongo_task(
            py,
            async move {
                let handle = engine.aggregate(params).await?;
                let result = handle.to_shm_arrow(schema.as_deref()).await;
                handle.close().await;
                result
            },
            arrow_part_to_py,
        )
    }

    #[pyo3(signature = (collection, filter = None, database = None, projection = None, sort = None, limit = None, skip = None, max_time_ms = None, batch_size = None, raw = false))]
    pub fn find(
        &self,
        py: Python<'_>,
        collection: String,
        filter: Option<&Bound<'_, PyAny>>,
        database: Option<String>,
        projection: Option<&Bound<'_, PyAny>>,
        sort: Option<&Bound<'_, PyAny>>,
        limit: Option<i64>,
        skip: Option<u64>,
        max_time_ms: Option<u64>,
        batch_size: Option<u32>,
        raw: bool,
    ) -> PyResult<TaskAwaitable> {
        let params = FindParams {
            database,
            collection,
            filter: filter_or_empty(filter)?,
            projection: optional_document(projection)?,
            sort: optional_document(sort)?,
            limit,
            skip,
            max_time_ms,
            batch_size,
        };
        let engine = Arc::clone(&self.engine);
        let opts = self.engine.decode_options();
        spawn_mongo_task(
            py,
            async move { engine.find(params).await },
            move |py, handle| {
                let shared = Arc::new(handle);
                if raw {
                    Ok(Py::new(py, AsyncMongoDBRawCursor::from_handle(shared))?.into_any())
                } else {
                    Ok(Py::new(py, AsyncMongoDBCursor::from_handle(shared, opts))?.into_any())
                }
            },
        )
    }

    #[pyo3(signature = (collection, filter = None, database = None, projection = None, schema = None, sort = None, limit = None, skip = None, max_time_ms = None, batch_size = None))]
    pub fn find_arrow(
        &self,
        py: Python<'_>,
        collection: String,
        filter: Option<&Bound<'_, PyAny>>,
        database: Option<String>,
        projection: Option<&Bound<'_, PyAny>>,
        schema: Option<Vec<(String, String)>>,
        sort: Option<&Bound<'_, PyAny>>,
        limit: Option<i64>,
        skip: Option<u64>,
        max_time_ms: Option<u64>,
        batch_size: Option<u32>,
    ) -> PyResult<TaskAwaitable> {
        if let Some(ref raw_specs) = schema {
            parse_schema_specs(raw_specs).map_err(|e| e.to_py_err(py))?;
        }
        let params = FindParams {
            database,
            collection,
            filter: filter_or_empty(filter)?,
            projection: optional_document(projection)?,
            sort: optional_document(sort)?,
            limit,
            skip,
            max_time_ms,
            batch_size,
        };
        let engine = Arc::clone(&self.engine);
        spawn_mongo_task(
            py,
            async move {
                let handle = engine.find(params).await?;
                let result = handle.to_shm_arrow(schema.as_deref()).await;
                handle.close().await;
                result
            },
            arrow_part_to_py,
        )
    }

    #[pyo3(signature = (filter = None, name_only = None))]
    pub fn list_databases(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<'_, PyAny>>,
        name_only: Option<bool>,
    ) -> PyResult<TaskAwaitable> {
        let filter_doc = optional_document(filter)?;
        let engine = Arc::clone(&self.engine);
        let opts = self.engine.decode_options();
        spawn_mongo_task(
            py,
            async move { engine.list_databases(filter_doc, name_only).await },
            move |py, docs| Ok(docs_to_py_list(py, &docs, opts)?.into_any()),
        )
    }

    #[pyo3(signature = (database = None, filter = None, name_only = None, batch_size = None))]
    pub fn list_collections(
        &self,
        py: Python<'_>,
        database: Option<String>,
        filter: Option<&Bound<'_, PyAny>>,
        name_only: Option<bool>,
        batch_size: Option<u32>,
    ) -> PyResult<TaskAwaitable> {
        let filter_doc = optional_document(filter)?;
        let engine = Arc::clone(&self.engine);
        let opts = self.engine.decode_options();
        spawn_mongo_task(
            py,
            async move {
                engine
                    .list_collections(database.as_deref(), filter_doc, name_only, batch_size)
                    .await
            },
            move |py, docs| Ok(docs_to_py_list(py, &docs, opts)?.into_any()),
        )
    }

    #[pyo3(signature = (database = None, filter = None))]
    pub fn list_collection_names(
        &self,
        py: Python<'_>,
        database: Option<String>,
        filter: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let filter_doc = optional_document(filter)?;
        let engine = Arc::clone(&self.engine);
        spawn_mongo_task(
            py,
            async move {
                engine
                    .list_collection_names(database.as_deref(), filter_doc)
                    .await
            },
            |py, names| Ok(names.into_pyobject(py)?.into_any().unbind()),
        )
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let engine = Arc::clone(&self.engine);
        spawn_mongo_task(
            py,
            async move {
                engine.close().await;
                Ok::<(), MongoError>(())
            },
            |py, ()| Ok(py.None()),
        )
    }

    pub fn aclose(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.close(py)
    }

    pub fn __aenter__<'py>(slf: Bound<'py, Self>) -> PyResult<Py<ReadyAwaitable>> {
        let py = slf.py();
        ready_ok(py, slf.into_any().unbind())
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
        spawn_mongo_task(
            py,
            async move {
                engine.close().await;
                Ok::<(), MongoError>(())
            },
            |py, ()| Ok(false.into_pyobject(py)?.to_owned().into_any().unbind()),
        )
    }
}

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
