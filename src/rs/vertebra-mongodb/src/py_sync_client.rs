//! Synchronous `SyncMongoDBClient` PyO3 binding releasing the GIL on blocking calls.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use vertebra_db::py_async::block_on_db;

use crate::arrow_schema::parse_schema_specs;
use crate::bson_decode::document_to_py_dict;
use crate::engine::{AggregateParams, FindParams, MongoEngine};
use crate::py_client_args::{
    ClientArgs, DEFAULT_APP_NAME, DEFAULT_CLIENT_CONNECT_TIMEOUT_MS,
    DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS, DEFAULT_TLS_PROFILE, DEFAULT_UUID_REPRESENTATION,
    build_engine, docs_to_py_list, filter_or_empty, optional_document, pipeline, required_document,
};
use crate::py_cursor::{SyncMongoDBCursor, arrow_part_to_py, exec_mongo_sync};
use crate::py_raw_cursor::SyncMongoDBRawCursor;

/// Synchronous MongoDB client releasing the GIL via `py.detach` for every blocking call.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncMongoDBClient",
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
        name = "SyncMongoDBClient",
        module = "vertebra.db.adapters.mongodb._native",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct SyncMongoDBClient {
    engine: Arc<MongoEngine>,
}

#[pymethods]
impl SyncMongoDBClient {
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
            "SyncMongoDBClient(uri={:?}, closed={})",
            self.engine.redacted_uri(),
            self.engine.is_closed()
        )
    }

    #[pyo3(signature = (database = None))]
    pub fn ping(&self, py: Python<'_>, database: Option<String>) -> PyResult<bool> {
        let engine = Arc::clone(&self.engine);
        exec_mongo_sync(py, async move { engine.ping(database.as_deref()).await })
    }

    #[pyo3(signature = (command, database = None))]
    pub fn run_command(
        &self,
        py: Python<'_>,
        command: &Bound<'_, PyAny>,
        database: Option<String>,
    ) -> PyResult<Py<PyDict>> {
        let doc = required_document(command)?;
        let engine = Arc::clone(&self.engine);
        let reply = exec_mongo_sync(py, async move {
            engine.run_command(database.as_deref(), doc).await
        })?;
        Ok(document_to_py_dict(py, &reply, self.engine.decode_options())?.unbind())
    }

    #[pyo3(signature = (command, database = None))]
    pub fn run_raw_command(
        &self,
        py: Python<'_>,
        command: &[u8],
        database: Option<String>,
    ) -> PyResult<Py<PyBytes>> {
        let owned = command.to_vec();
        let engine = Arc::clone(&self.engine);
        let reply = exec_mongo_sync(py, async move {
            engine.run_raw_command(database.as_deref(), owned).await
        })?;
        Ok(PyBytes::new(py, &reply).unbind())
    }

    #[pyo3(signature = (command, database = None, batch_size = None, raw = false))]
    pub fn run_cursor_command(
        &self,
        py: Python<'_>,
        command: &Bound<'_, PyAny>,
        database: Option<String>,
        batch_size: Option<u32>,
        raw: bool,
    ) -> PyResult<Py<PyAny>> {
        let doc = required_document(command)?;
        let engine = Arc::clone(&self.engine);
        let handle = exec_mongo_sync(py, async move {
            engine
                .run_cursor_command(database.as_deref(), doc, batch_size)
                .await
        })?;
        let shared = Arc::new(handle);
        if raw {
            Ok(Py::new(py, SyncMongoDBRawCursor::from_handle(shared))?.into_any())
        } else {
            Ok(Py::new(
                py,
                SyncMongoDBCursor::from_handle(shared, self.engine.decode_options()),
            )?
            .into_any())
        }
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
    ) -> PyResult<Py<PyAny>> {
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
        let handle = exec_mongo_sync(py, async move { engine.aggregate(params).await })?;
        let shared = Arc::new(handle);
        if raw {
            Ok(Py::new(py, SyncMongoDBRawCursor::from_handle(shared))?.into_any())
        } else {
            Ok(Py::new(
                py,
                SyncMongoDBCursor::from_handle(shared, self.engine.decode_options()),
            )?
            .into_any())
        }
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
    ) -> PyResult<Py<PyAny>> {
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
        let part = exec_mongo_sync(py, async move {
            let handle = engine.aggregate(params).await?;
            let result = handle.to_shm_arrow(schema.as_deref()).await;
            handle.close().await;
            result
        })?;
        arrow_part_to_py(py, part)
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
    ) -> PyResult<Py<PyAny>> {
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
        let handle = exec_mongo_sync(py, async move { engine.find(params).await })?;
        let shared = Arc::new(handle);
        if raw {
            Ok(Py::new(py, SyncMongoDBRawCursor::from_handle(shared))?.into_any())
        } else {
            Ok(Py::new(
                py,
                SyncMongoDBCursor::from_handle(shared, self.engine.decode_options()),
            )?
            .into_any())
        }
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
    ) -> PyResult<Py<PyAny>> {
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
        let part = exec_mongo_sync(py, async move {
            let handle = engine.find(params).await?;
            let result = handle.to_shm_arrow(schema.as_deref()).await;
            handle.close().await;
            result
        })?;
        arrow_part_to_py(py, part)
    }

    #[pyo3(signature = (filter = None, name_only = None))]
    pub fn list_databases(
        &self,
        py: Python<'_>,
        filter: Option<&Bound<'_, PyAny>>,
        name_only: Option<bool>,
    ) -> PyResult<Py<PyList>> {
        let filter_doc = optional_document(filter)?;
        let engine = Arc::clone(&self.engine);
        let docs = exec_mongo_sync(py, async move {
            engine.list_databases(filter_doc, name_only).await
        })?;
        docs_to_py_list(py, &docs, self.engine.decode_options())
    }

    #[pyo3(signature = (database = None, filter = None, name_only = None, batch_size = None))]
    pub fn list_collections(
        &self,
        py: Python<'_>,
        database: Option<String>,
        filter: Option<&Bound<'_, PyAny>>,
        name_only: Option<bool>,
        batch_size: Option<u32>,
    ) -> PyResult<Py<PyList>> {
        let filter_doc = optional_document(filter)?;
        let engine = Arc::clone(&self.engine);
        let docs = exec_mongo_sync(py, async move {
            engine
                .list_collections(database.as_deref(), filter_doc, name_only, batch_size)
                .await
        })?;
        docs_to_py_list(py, &docs, self.engine.decode_options())
    }

    #[pyo3(signature = (database = None, filter = None))]
    pub fn list_collection_names(
        &self,
        py: Python<'_>,
        database: Option<String>,
        filter: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Vec<String>> {
        let filter_doc = optional_document(filter)?;
        let engine = Arc::clone(&self.engine);
        exec_mongo_sync(py, async move {
            engine
                .list_collection_names(database.as_deref(), filter_doc)
                .await
        })
    }

    pub fn close(&self, py: Python<'_>) {
        let engine = Arc::clone(&self.engine);
        py.detach(|| block_on_db(async move { engine.close().await }));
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
}

/// Register `SyncMongoDBClient` on `vertebra.db.adapters.mongodb._native`.
pub fn register_py_sync_client(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncMongoDBClient>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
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
