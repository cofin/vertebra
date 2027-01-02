//! PyO3 native bridge (`vertebra.extensions.wire._native`, `gil_used = false`) exposing
//! free-threaded `PgWireServerHandle`, `DeltaSharingServerHandle`, `FlightServerHandle`,
//! and `FlightSqlServerHandle` backed by `vertebra-wire`.

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use std::net::{IpAddr, SocketAddr};
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use std::path::PathBuf;
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use std::sync::Mutex;
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use std::time::Duration;

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use tokio::sync::watch;
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use tokio::task::JoinHandle;
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use vertebra_core::runtime::runtime_handle;
use vertebra_core::runtime::{RuntimeConfig, configure_runtime};
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use vertebra_http::config::TlsConfig;
#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
use vertebra_http::tls::{ClientAuthMode, MtlsConfig, TlsAcceptor};

#[cfg(feature = "flight")]
#[path = "py_flight.rs"]
mod flight_bridge;

#[cfg(feature = "pgwire")]
mod pgwire_bridge {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
        StringArray,
    };
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use bytes::Bytes;
    use pyo3::exceptions::{PyRuntimeError, PyValueError};
    use pyo3::prelude::*;
    use pyo3::types::{PyAny, PyBytes, PyDict, PyList, PyTuple};
    use vertebra_db::postgres::{Format, VERTEBRA_PG_MAX_LENGTH_KEY};
    use vertebra_db::{ArrowStreamSource, BoxFuture, VecArrowStreamSource};

    use super::{
        RunningServer, abort_server_nonblocking, build_tls_acceptor, parse_bind_addr,
        shutdown_server, spawn_server,
    };
    use crate::pgwire::{
        AuthProvider, CatalogProvider, DEFAULT_MAX_MESSAGE_BYTES, DEFAULT_SCRAM_ITERATIONS,
        DefaultCatalogProvider, PgQueryOutcome, PgWireConfig, PgWireError, PgWireServer,
        PreparedPlan, QueryExecutor, SessionInfo, StaticAuthProvider, TrustAuthProvider,
    };

    #[derive(Clone)]
    struct ColumnSpec {
        name: String,
        kind: String,
        varchar_max_len: Option<u32>,
    }

    fn parse_column_spec(name: String, raw_type: &str) -> Result<ColumnSpec, String> {
        let lower = raw_type.trim().to_ascii_lowercase();
        if let Some(rest) = lower
            .strip_prefix("varchar(")
            .and_then(|s| s.strip_suffix(')'))
        {
            let max_len: u32 = rest
                .trim()
                .parse()
                .map_err(|_| format!("invalid varchar length in `{raw_type}`"))?;
            if max_len == 0 {
                return Err("varchar length must be >= 1".to_string());
            }
            return Ok(ColumnSpec {
                name,
                kind: "varchar".to_string(),
                varchar_max_len: Some(max_len),
            });
        }
        Ok(ColumnSpec {
            name,
            kind: lower,
            varchar_max_len: None,
        })
    }

    fn column_spec_to_field(spec: &ColumnSpec) -> Result<Field, String> {
        match spec.kind.as_str() {
            "bool" | "boolean" => Ok(Field::new(&spec.name, DataType::Boolean, true)),
            "int" | "int4" | "int32" | "integer" => {
                Ok(Field::new(&spec.name, DataType::Int32, true))
            }
            "bigint" | "int8" | "int64" => Ok(Field::new(&spec.name, DataType::Int64, true)),
            "float" | "float8" | "float64" | "double" => {
                Ok(Field::new(&spec.name, DataType::Float64, true))
            }
            "bytea" | "bytes" | "binary" => Ok(Field::new(&spec.name, DataType::Binary, true)),
            "varchar" => {
                let mut field = Field::new(&spec.name, DataType::Utf8, true);
                if let Some(max_len) = spec.varchar_max_len {
                    let mut meta = HashMap::new();
                    meta.insert(VERTEBRA_PG_MAX_LENGTH_KEY.to_string(), max_len.to_string());
                    field = field.with_metadata(meta);
                }
                Ok(field)
            }
            "text" | "str" | "string" | "utf8" => Ok(Field::new(&spec.name, DataType::Utf8, true)),
            other => Err(format!("unsupported PGWire Python column type `{other}`")),
        }
    }

    fn build_record_batch_from_py(
        py: Python<'_>,
        cols: &[ColumnSpec],
        rows_obj: &Bound<'_, PyAny>,
    ) -> Result<(SchemaRef, RecordBatch), String> {
        let mut fields = Vec::with_capacity(cols.len());
        for col in cols {
            fields.push(column_spec_to_field(col)?);
        }
        let schema = Arc::new(Schema::new(fields));
        let rows: Vec<Vec<Py<PyAny>>> = rows_obj
            .try_iter()
            .map_err(|err| err.to_string())?
            .map(|row_res| {
                let row = row_res.map_err(|err| err.to_string())?;
                let cells: Result<Vec<Py<PyAny>>, String> = row
                    .try_iter()
                    .map_err(|err| err.to_string())?
                    .map(|cell| cell.map(Bound::unbind).map_err(|err| err.to_string()))
                    .collect();
                let cells = cells?;
                if cells.len() != cols.len() {
                    return Err(format!(
                        "row width {} does not match column count {}",
                        cells.len(),
                        cols.len()
                    ));
                }
                Ok(cells)
            })
            .collect::<Result<_, _>>()?;

        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
        for (col_idx, col) in cols.iter().enumerate() {
            let array: ArrayRef = match col.kind.as_str() {
                "bool" | "boolean" => {
                    let mut vals = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let cell = row[col_idx].bind(py);
                        if cell.is_none() {
                            vals.push(None);
                        } else {
                            vals.push(Some(cell.extract::<bool>().map_err(|e| e.to_string())?));
                        }
                    }
                    Arc::new(BooleanArray::from(vals))
                }
                "int" | "int4" | "int32" | "integer" => {
                    let mut vals = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let cell = row[col_idx].bind(py);
                        if cell.is_none() {
                            vals.push(None);
                        } else {
                            vals.push(Some(cell.extract::<i32>().map_err(|e| e.to_string())?));
                        }
                    }
                    Arc::new(Int32Array::from(vals))
                }
                "bigint" | "int8" | "int64" => {
                    let mut vals = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let cell = row[col_idx].bind(py);
                        if cell.is_none() {
                            vals.push(None);
                        } else {
                            vals.push(Some(cell.extract::<i64>().map_err(|e| e.to_string())?));
                        }
                    }
                    Arc::new(Int64Array::from(vals))
                }
                "float" | "float8" | "float64" | "double" => {
                    let mut vals = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let cell = row[col_idx].bind(py);
                        if cell.is_none() {
                            vals.push(None);
                        } else {
                            vals.push(Some(cell.extract::<f64>().map_err(|e| e.to_string())?));
                        }
                    }
                    Arc::new(Float64Array::from(vals))
                }
                "bytea" | "bytes" | "binary" => {
                    let mut vals: Vec<Option<Vec<u8>>> = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let cell = row[col_idx].bind(py);
                        if cell.is_none() {
                            vals.push(None);
                        } else {
                            vals.push(Some(cell.extract::<Vec<u8>>().map_err(|e| e.to_string())?));
                        }
                    }
                    let slices: Vec<Option<&[u8]>> = vals.iter().map(|v| v.as_deref()).collect();
                    Arc::new(BinaryArray::from(slices))
                }
                _ => {
                    let mut vals: Vec<Option<String>> = Vec::with_capacity(rows.len());
                    for row in &rows {
                        let cell = row[col_idx].bind(py);
                        if cell.is_none() {
                            vals.push(None);
                        } else {
                            vals.push(Some(cell.extract::<String>().map_err(|e| e.to_string())?));
                        }
                    }
                    Arc::new(StringArray::from(vals))
                }
            };
            arrays.push(array);
        }

        let batch =
            RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|err| err.to_string())?;
        Ok((schema, batch))
    }

    struct PyCallbackExecutor {
        callback: Option<Arc<Py<PyAny>>>,
    }

    impl PyCallbackExecutor {
        fn invoke_default(sql: &str) -> Result<PgQueryOutcome, PgWireError> {
            let trimmed = sql.trim().trim_end_matches(';').trim();
            if trimmed.is_empty() {
                return Ok(PgQueryOutcome::Empty);
            }
            let upper = trimmed.to_ascii_uppercase();
            if upper.starts_with("SET ") || upper.starts_with("RESET ") {
                return Ok(PgQueryOutcome::CommandComplete {
                    tag: "SET".to_string(),
                });
            }
            if upper == "SELECT 1" {
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "?column?",
                    DataType::Int32,
                    false,
                )]));
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(vec![1]))],
                )
                .map_err(|err| PgWireError::query("XX000", err.to_string()))?;
                let stream: Box<dyn ArrowStreamSource> =
                    Box::new(VecArrowStreamSource::new(Arc::clone(&schema), vec![batch]));
                return Ok(PgQueryOutcome::Rows {
                    schema,
                    stream,
                    command_tag: "SELECT".to_string(),
                });
            }
            Err(PgWireError::query(
                "0A000",
                "no query_callback registered on PgWireServerHandle",
            ))
        }

        fn invoke_python(
            callback: Arc<Py<PyAny>>,
            session: SessionInfo,
            sql: String,
            params: Vec<Option<Bytes>>,
        ) -> Result<PgQueryOutcome, PgWireError> {
            Python::attach(|py| {
                let py_params = PyList::empty(py);
                for param in &params {
                    match param {
                        Some(b) => py_params
                            .append(PyBytes::new(py, b))
                            .map_err(|err| PgWireError::query("XX000", err.to_string()))?,
                        None => py_params
                            .append(py.None())
                            .map_err(|err| PgWireError::query("XX000", err.to_string()))?,
                    }
                }
                let py_session = PyDict::new(py);
                let _ = py_session.set_item("user", &session.user);
                let _ = py_session.set_item("database", &session.database);
                let _ = py_session.set_item("backend_pid", session.backend_pid);
                let _ = py_session.set_item("is_tls", session.is_tls);

                let result = callback
                    .bind(py)
                    .call1((sql.as_str(), py_params, py_session))
                    .map_err(|err| PgWireError::query("42000", err.to_string()))?;

                if result.hasattr("__await__").unwrap_or(false) {
                    if result.hasattr("close").unwrap_or(false) {
                        let _ = result.call_method0("close");
                    }
                    return Err(PgWireError::query(
                        "0A000",
                        "PgWireServer query_callback must be synchronous; async coroutines/awaitables are not supported",
                    ));
                }

                if result.is_none() {
                    return Ok(PgQueryOutcome::Empty);
                }
                if let Ok(tag) = result.extract::<String>() {
                    return Ok(PgQueryOutcome::CommandComplete { tag });
                }
                let pair = result.cast::<PyTuple>().map_err(|_| {
                    PgWireError::query(
                        "XX000",
                        "query_callback must return None, str, or (columns, rows)",
                    )
                })?;
                if pair.len() != 2 {
                    return Err(PgWireError::query(
                        "XX000",
                        "query_callback tuple result must have length 2: (columns, rows)",
                    ));
                }
                let cols_raw: Vec<(String, String)> = pair
                    .get_item(0)
                    .and_then(|item| item.extract())
                    .map_err(|err| PgWireError::query("XX000", err.to_string()))?;
                let cols: Vec<ColumnSpec> = cols_raw
                    .into_iter()
                    .map(|(name, ty)| parse_column_spec(name, &ty))
                    .collect::<Result<_, _>>()
                    .map_err(|msg| PgWireError::query("22000", msg))?;
                let rows_obj = pair
                    .get_item(1)
                    .map_err(|err| PgWireError::query("XX000", err.to_string()))?;
                let (schema, batch) = build_record_batch_from_py(py, &cols, &rows_obj)
                    .map_err(|msg| PgWireError::query("22000", msg))?;
                let stream: Box<dyn ArrowStreamSource> =
                    Box::new(VecArrowStreamSource::new(Arc::clone(&schema), vec![batch]));
                Ok(PgQueryOutcome::Rows {
                    schema,
                    stream,
                    command_tag: "SELECT".to_string(),
                })
            })
        }
    }

    impl QueryExecutor for PyCallbackExecutor {
        fn prepare(
            &self,
            _session: &SessionInfo,
            sql: &str,
            param_oids: &[u32],
        ) -> BoxFuture<'_, Result<PreparedPlan, PgWireError>> {
            let sql = sql.to_string();
            let param_oids = param_oids.to_vec();
            let upper = sql.trim().to_ascii_uppercase();
            let result_schema = if upper == "SELECT 1" {
                Some(Arc::new(Schema::new(vec![Field::new(
                    "?column?",
                    DataType::Int32,
                    false,
                )])))
            } else {
                None
            };
            Box::pin(async move {
                Ok(PreparedPlan {
                    sql,
                    param_oids,
                    result_schema,
                })
            })
        }

        fn execute_simple(
            &self,
            session: &SessionInfo,
            sql: &str,
        ) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>> {
            let sql = sql.to_string();
            let session = session.clone();
            let callback = self.callback.clone();
            Box::pin(async move {
                match callback {
                    Some(cb) => tokio::task::spawn_blocking(move || {
                        Self::invoke_python(cb, session, sql, Vec::new())
                    })
                    .await
                    .map_err(|err| PgWireError::query("XX000", err.to_string()))?,
                    None => Self::invoke_default(&sql),
                }
            })
        }

        fn execute_portal(
            &self,
            session: &SessionInfo,
            plan: &PreparedPlan,
            params: &[Option<Bytes>],
            _param_formats: &[Format],
        ) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>> {
            let sql = plan.sql.clone();
            let session = session.clone();
            let params = params.to_vec();
            let callback = self.callback.clone();
            Box::pin(async move {
                match callback {
                    Some(cb) => tokio::task::spawn_blocking(move || {
                        Self::invoke_python(cb, session, sql, params)
                    })
                    .await
                    .map_err(|err| PgWireError::query("XX000", err.to_string()))?,
                    None => Self::invoke_default(&sql),
                }
            })
        }
    }

    /// Free-threaded native handle managing an embedded [`PgWireServer`] lifecycle.
    #[cfg_attr(
        not(Py_GIL_DISABLED),
        pyclass(
            module = "vertebra.extensions.wire._native",
            name = "PgWireServerHandle",
            freelist = 128,
            frozen,
            immutable_type
        )
    )]
    #[cfg_attr(
        Py_GIL_DISABLED,
        pyclass(
            module = "vertebra.extensions.wire._native",
            name = "PgWireServerHandle",
            frozen,
            immutable_type
        )
    )]
    pub struct PgWireServerHandle {
        host: String,
        port: u16,
        config: PgWireConfig,
        auth: Arc<dyn AuthProvider>,
        catalog: Arc<dyn CatalogProvider>,
        executor: Arc<dyn QueryExecutor>,
        running: std::sync::Mutex<Option<RunningServer>>,
    }

    impl Drop for PgWireServerHandle {
        fn drop(&mut self) {
            abort_server_nonblocking(&self.running);
        }
    }

    #[pymethods]
    impl PgWireServerHandle {
        #[new]
        #[pyo3(signature = (
            host = "127.0.0.1",
            port = 5432,
            *,
            auth_mode = "trust",
            users = None,
            scram_iterations = DEFAULT_SCRAM_ITERATIONS,
            tls_cert_path = None,
            tls_key_path = None,
            tls_client_ca_path = None,
            require_tls = false,
            max_connections = 1024,
            max_message_bytes = DEFAULT_MAX_MESSAGE_BYTES,
            default_batch_rows = 1024,
            server_version = "16.0 (Vertebra)",
            query_callback = None,
        ))]
        fn new(
            py: Python<'_>,
            host: &str,
            port: u16,
            auth_mode: &str,
            users: Option<HashMap<String, String>>,
            scram_iterations: u32,
            tls_cert_path: Option<String>,
            tls_key_path: Option<String>,
            tls_client_ca_path: Option<String>,
            require_tls: bool,
            max_connections: usize,
            max_message_bytes: usize,
            default_batch_rows: usize,
            server_version: &str,
            query_callback: Option<Py<PyAny>>,
        ) -> PyResult<Self> {
            let bind = parse_bind_addr(host, port)?;
            if max_connections == 0 {
                return Err(PyValueError::new_err("max_connections must be >= 1"));
            }
            if max_message_bytes < 64 {
                return Err(PyValueError::new_err("max_message_bytes must be >= 64"));
            }
            let auth_mode_norm = auth_mode.trim().to_ascii_lowercase();
            let server_version_owned = server_version.to_string();
            let (tls, auth, catalog) = py.detach(move || -> PyResult<_> {
                let tls = build_tls_acceptor(
                    tls_cert_path,
                    tls_key_path,
                    tls_client_ca_path,
                    Some(Vec::new()),
                )?;
                let auth: Arc<dyn AuthProvider> = match auth_mode_norm.as_str() {
                    "trust" => Arc::new(TrustAuthProvider),
                    "cleartext" => {
                        Arc::new(StaticAuthProvider::cleartext(users.unwrap_or_default()))
                    }
                    "scram-sha-256" | "scram" => {
                        let provider = StaticAuthProvider::scram_from_passwords(
                            users.unwrap_or_default(),
                            scram_iterations,
                        )
                        .map_err(|err| PyValueError::new_err(err.to_string()))?;
                        Arc::new(provider)
                    }
                    other => {
                        return Err(PyValueError::new_err(format!(
                            "unsupported auth_mode `{other}`; expected trust, cleartext, or scram-sha-256"
                        )));
                    }
                };
                let catalog: Arc<dyn CatalogProvider> = Arc::new(
                    DefaultCatalogProvider::new().with_server_version(server_version_owned),
                );
                Ok((tls, auth, catalog))
            })?;
            let executor: Arc<dyn QueryExecutor> = Arc::new(PyCallbackExecutor {
                callback: query_callback.map(Arc::new),
            });
            let config = PgWireConfig {
                bind,
                tls,
                require_tls,
                max_connections,
                max_message_bytes,
                default_batch_rows,
                ..PgWireConfig::default()
            };
            Ok(Self {
                host: host.to_string(),
                port,
                config,
                auth,
                catalog,
                executor,
                running: std::sync::Mutex::new(None),
            })
        }

        /// Bind the TCP listener and spawn the PGWire accept loop, releasing the GIL.
        fn start(&self, py: Python<'_>) -> PyResult<String> {
            py.detach(|| {
                let mut guard = self
                    .running
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(existing) = guard.as_ref() {
                    return Ok(existing.local_addr.to_string());
                }
                let server = PgWireServer::bind(
                    self.config.clone(),
                    Arc::clone(&self.auth),
                    Arc::clone(&self.catalog),
                    Arc::clone(&self.executor),
                )
                .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
                let local_addr = server
                    .local_addr()
                    .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
                let running = spawn_server(local_addr, move |rx| async move {
                    let _ = server.serve(rx).await;
                });
                *guard = Some(running);
                Ok(local_addr.to_string())
            })
        }

        /// Gracefully stop the running PGWire server (idempotent), releasing the GIL.
        fn stop(&self, py: Python<'_>) -> PyResult<()> {
            py.detach(|| {
                shutdown_server(&self.running);
            });
            Ok(())
        }

        #[getter]
        fn local_addr(&self) -> Option<String> {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.as_ref().map(|r| r.local_addr.to_string())
        }

        #[getter]
        fn is_running(&self) -> bool {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.is_some()
        }

        #[getter]
        fn host(&self) -> &str {
            &self.host
        }

        #[getter]
        fn port(&self) -> u16 {
            self.port
        }

        fn __repr__(&self) -> String {
            let running = self.is_running();
            format!(
                "PgWireServerHandle(host={:?}, port={}, tls={}, require_tls={}, running={})",
                self.host,
                self.port,
                self.config.tls.is_some(),
                self.config.require_tls,
                running
            )
        }
    }
}

#[cfg(feature = "delta-sharing")]
mod delta_sharing_bridge {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use _storage::oci::OciParConfig;
    use _storage::signing::{AzureSasConfig, GcsSignConfig, HmacSigner, S3SignConfig};
    use async_trait::async_trait;
    use pyo3::exceptions::{PyRuntimeError, PyValueError};
    use pyo3::prelude::*;
    use serde::Deserialize;
    use url::Url;
    use vertebra_http::jwks::{JwksConfig, JwksVerifier};

    use super::{
        RunningServer, abort_server_nonblocking, build_tls_acceptor, parse_bind_addr,
        shutdown_server, spawn_server,
    };
    use crate::delta_sharing::server::{DEFAULT_MAX_REQUEST_BODY_BYTES, DEFAULT_PRESIGN_TTL_SECS};
    use crate::delta_sharing::{
        BearerTokenEntry, DeltaSharingAuth, DeltaSharingConfig, DeltaSharingError,
        DeltaSharingPrincipal, DeltaSharingServer, FormatDescriptor, MetadataAction,
        OciPresignConfig, PageRequest, PageResponse, PresignBackend, ProtocolAction, Schema, Share,
        ShareProfile, ShareTableProvider, Table, TableFileDescriptor, TableMetadataResponse,
        TableQueryRequest, TableQueryResponse,
    };

    #[derive(Clone, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct StaticFileEntry {
        object_path: String,
        id: String,
        #[serde(default)]
        partition_values: BTreeMap<String, String>,
        size: u64,
        #[serde(default)]
        stats: Option<String>,
        #[serde(default)]
        version: Option<u64>,
        #[serde(default)]
        timestamp: Option<i64>,
    }

    #[derive(Clone, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct StaticTableEntry {
        name: String,
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        description: Option<String>,
        #[serde(default = "default_version")]
        version: u64,
        #[serde(default = "default_schema_string")]
        schema_string: String,
        #[serde(default)]
        partition_columns: Vec<String>,
        #[serde(default)]
        files: Vec<StaticFileEntry>,
    }

    const fn default_version() -> u64 {
        1
    }

    fn default_schema_string() -> String {
        r#"{"type":"struct","fields":[]}"#.to_string()
    }

    #[derive(Clone, Deserialize)]
    struct StaticSchemaEntry {
        name: String,
        #[serde(default)]
        tables: Vec<StaticTableEntry>,
    }

    #[derive(Clone, Deserialize)]
    struct StaticShareEntry {
        name: String,
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        schemas: Vec<StaticSchemaEntry>,
    }

    #[derive(Clone, Default)]
    struct StaticCatalogProvider {
        shares: Vec<StaticShareEntry>,
    }

    impl StaticCatalogProvider {
        fn from_json(raw: Option<&str>) -> Result<Self, String> {
            let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
                return Ok(Self::default());
            };
            let shares: Vec<StaticShareEntry> =
                serde_json::from_str(text).map_err(|err| format!("invalid shares_json: {err}"))?;
            Ok(Self { shares })
        }

        fn paginate<T: Clone>(items: &[T], page: &PageRequest) -> PageResponse<T> {
            let start = page
                .page_token
                .as_deref()
                .and_then(|t| t.parse::<usize>().ok())
                .unwrap_or(0);
            let limit = page
                .max_results
                .map_or(items.len(), |n| usize::try_from(n).unwrap_or(items.len()));
            let end = (start + limit).min(items.len());
            let slice = if start < items.len() {
                items[start..end].to_vec()
            } else {
                Vec::new()
            };
            let next_page_token = (end < items.len()).then(|| end.to_string());
            PageResponse {
                items: slice,
                next_page_token,
            }
        }

        fn find_share(&self, share: &str) -> Result<&StaticShareEntry, DeltaSharingError> {
            self.shares
                .iter()
                .find(|s| s.name == share)
                .ok_or_else(|| DeltaSharingError::NotFound(format!("share `{share}` not found")))
        }

        fn find_table(
            &self,
            share: &str,
            schema: &str,
            table: &str,
        ) -> Result<&StaticTableEntry, DeltaSharingError> {
            let sh = self.find_share(share)?;
            let sc = sh
                .schemas
                .iter()
                .find(|s| s.name == schema)
                .ok_or_else(|| {
                    DeltaSharingError::NotFound(format!("schema `{share}.{schema}` not found"))
                })?;
            sc.tables.iter().find(|t| t.name == table).ok_or_else(|| {
                DeltaSharingError::NotFound(format!("table `{share}.{schema}.{table}` not found"))
            })
        }
    }

    #[async_trait]
    impl ShareTableProvider for StaticCatalogProvider {
        async fn list_shares(
            &self,
            _principal: &DeltaSharingPrincipal,
            page: PageRequest,
        ) -> Result<PageResponse<Share>, DeltaSharingError> {
            let items: Vec<Share> = self
                .shares
                .iter()
                .map(|s| Share {
                    name: s.name.clone(),
                    id: s.id.clone(),
                })
                .collect();
            Ok(Self::paginate(&items, &page))
        }

        async fn get_share(
            &self,
            _principal: &DeltaSharingPrincipal,
            share: &str,
        ) -> Result<Share, DeltaSharingError> {
            let s = self.find_share(share)?;
            Ok(Share {
                name: s.name.clone(),
                id: s.id.clone(),
            })
        }

        async fn list_schemas(
            &self,
            _principal: &DeltaSharingPrincipal,
            share: &str,
            page: PageRequest,
        ) -> Result<PageResponse<Schema>, DeltaSharingError> {
            let s = self.find_share(share)?;
            let items: Vec<Schema> = s
                .schemas
                .iter()
                .map(|sc| Schema {
                    name: sc.name.clone(),
                    share: s.name.clone(),
                })
                .collect();
            Ok(Self::paginate(&items, &page))
        }

        async fn list_tables(
            &self,
            _principal: &DeltaSharingPrincipal,
            share: &str,
            schema: &str,
            page: PageRequest,
        ) -> Result<PageResponse<Table>, DeltaSharingError> {
            let s = self.find_share(share)?;
            let sc = s
                .schemas
                .iter()
                .find(|entry| entry.name == schema)
                .ok_or_else(|| {
                    DeltaSharingError::NotFound(format!("schema `{share}.{schema}` not found"))
                })?;
            let items: Vec<Table> = sc
                .tables
                .iter()
                .map(|t| Table {
                    name: t.name.clone(),
                    share: s.name.clone(),
                    schema: sc.name.clone(),
                    share_id: s.id.clone(),
                    id: t.id.clone(),
                })
                .collect();
            Ok(Self::paginate(&items, &page))
        }

        async fn list_all_tables(
            &self,
            _principal: &DeltaSharingPrincipal,
            share: &str,
            page: PageRequest,
        ) -> Result<PageResponse<Table>, DeltaSharingError> {
            let s = self.find_share(share)?;
            let mut items = Vec::new();
            for sc in &s.schemas {
                for t in &sc.tables {
                    items.push(Table {
                        name: t.name.clone(),
                        share: s.name.clone(),
                        schema: sc.name.clone(),
                        share_id: s.id.clone(),
                        id: t.id.clone(),
                    });
                }
            }
            Ok(Self::paginate(&items, &page))
        }

        async fn table_version(
            &self,
            _principal: &DeltaSharingPrincipal,
            share: &str,
            schema: &str,
            table: &str,
            _starting_timestamp: Option<&str>,
        ) -> Result<u64, DeltaSharingError> {
            Ok(self.find_table(share, schema, table)?.version)
        }

        async fn table_metadata(
            &self,
            _principal: &DeltaSharingPrincipal,
            share: &str,
            schema: &str,
            table: &str,
        ) -> Result<TableMetadataResponse, DeltaSharingError> {
            let t = self.find_table(share, schema, table)?;
            let total_size: u64 = t.files.iter().map(|f| f.size).sum();
            Ok(TableMetadataResponse {
                version: t.version,
                protocol: ProtocolAction {
                    min_reader_version: 1,
                },
                metadata: MetadataAction {
                    id: t.id.clone().unwrap_or_else(|| t.name.clone()),
                    name: Some(t.name.clone()),
                    description: t.description.clone(),
                    format: FormatDescriptor::default(),
                    schema_string: t.schema_string.clone(),
                    partition_columns: t.partition_columns.clone(),
                    configuration: BTreeMap::new(),
                    version: Some(t.version),
                    size: Some(total_size),
                    num_files: Some(t.files.len() as u64),
                },
            })
        }

        async fn query_table(
            &self,
            principal: &DeltaSharingPrincipal,
            share: &str,
            schema: &str,
            table: &str,
            request: TableQueryRequest,
        ) -> Result<TableQueryResponse, DeltaSharingError> {
            let meta = self.table_metadata(principal, share, schema, table).await?;
            let t = self.find_table(share, schema, table)?;
            let files: Vec<TableFileDescriptor> = t
                .files
                .iter()
                .map(|f| TableFileDescriptor {
                    object_path: f.object_path.clone(),
                    id: f.id.clone(),
                    partition_values: f.partition_values.clone(),
                    size: f.size,
                    stats: f.stats.clone(),
                    version: f.version.or(Some(t.version)),
                    timestamp: f.timestamp,
                })
                .collect();
            Ok(TableQueryResponse {
                version: request.version.unwrap_or(meta.version),
                protocol: meta.protocol,
                metadata: meta.metadata,
                files,
            })
        }
    }

    /// Free-threaded native handle managing an embedded [`DeltaSharingServer`] lifecycle.
    #[cfg_attr(
        not(Py_GIL_DISABLED),
        pyclass(
            module = "vertebra.extensions.wire._native",
            name = "DeltaSharingServerHandle",
            freelist = 128,
            frozen,
            immutable_type
        )
    )]
    #[cfg_attr(
        Py_GIL_DISABLED,
        pyclass(
            module = "vertebra.extensions.wire._native",
            name = "DeltaSharingServerHandle",
            frozen,
            immutable_type
        )
    )]
    pub struct DeltaSharingServerHandle {
        host: String,
        port: u16,
        config: DeltaSharingConfig,
        auth: DeltaSharingAuth,
        provider: Arc<dyn ShareTableProvider>,
        presign: Arc<PresignBackend>,
        running: std::sync::Mutex<Option<RunningServer>>,
    }

    impl Drop for DeltaSharingServerHandle {
        fn drop(&mut self) {
            abort_server_nonblocking(&self.running);
        }
    }

    #[pymethods]
    impl DeltaSharingServerHandle {
        #[new]
        #[pyo3(signature = (
            host = "127.0.0.1",
            port = 8080,
            *,
            path_prefix = "",
            presign_ttl_secs = DEFAULT_PRESIGN_TTL_SECS,
            max_request_body_bytes = DEFAULT_MAX_REQUEST_BODY_BYTES,
            max_connections = 1024,
            tls_cert_path = None,
            tls_key_path = None,
            bearer_tokens = None,
            share_profile_json = None,
            jwks_uri = None,
            static_jwks_json = None,
            presign_backend = "hmac",
            hmac_secret = None,
            hmac_base_url = None,
            s3_bucket = None,
            s3_region = None,
            s3_access_key_id = None,
            s3_secret_access_key = None,
            s3_session_token = None,
            s3_endpoint = None,
            s3_virtual_hosted_style = true,
            gcs_bucket = None,
            gcs_service_account_email = None,
            gcs_private_key_pem = None,
            gcs_endpoint = None,
            azure_account = None,
            azure_container = None,
            azure_access_key_b64 = None,
            azure_endpoint = None,
            oci_region = None,
            oci_namespace = None,
            oci_bucket = None,
            oci_par_token = None,
            oci_endpoint = None,
            shares_json = None,
        ))]
        fn new(
            py: Python<'_>,
            host: &str,
            port: u16,
            path_prefix: &str,
            presign_ttl_secs: u64,
            max_request_body_bytes: usize,
            max_connections: usize,
            tls_cert_path: Option<String>,
            tls_key_path: Option<String>,
            bearer_tokens: Option<Vec<String>>,
            share_profile_json: Option<String>,
            jwks_uri: Option<String>,
            static_jwks_json: Option<String>,
            presign_backend: &str,
            hmac_secret: Option<Vec<u8>>,
            hmac_base_url: Option<String>,
            s3_bucket: Option<String>,
            s3_region: Option<String>,
            s3_access_key_id: Option<String>,
            s3_secret_access_key: Option<String>,
            s3_session_token: Option<String>,
            s3_endpoint: Option<String>,
            s3_virtual_hosted_style: bool,
            gcs_bucket: Option<String>,
            gcs_service_account_email: Option<String>,
            gcs_private_key_pem: Option<String>,
            gcs_endpoint: Option<String>,
            azure_account: Option<String>,
            azure_container: Option<String>,
            azure_access_key_b64: Option<String>,
            azure_endpoint: Option<String>,
            oci_region: Option<String>,
            oci_namespace: Option<String>,
            oci_bucket: Option<String>,
            oci_par_token: Option<String>,
            oci_endpoint: Option<String>,
            shares_json: Option<String>,
        ) -> PyResult<Self> {
            let bind = parse_bind_addr(host, port)?;
            if !(1..=604_800).contains(&presign_ttl_secs) {
                return Err(PyValueError::new_err(
                    "presign_ttl_secs must be in 1..=604800",
                ));
            }
            if max_connections == 0 {
                return Err(PyValueError::new_err("max_connections must be >= 1"));
            }
            if max_request_body_bytes < 64 {
                return Err(PyValueError::new_err(
                    "max_request_body_bytes must be >= 64",
                ));
            }

            let has_jwks = jwks_uri.is_some() || static_jwks_json.is_some();
            let has_profile = share_profile_json.is_some();
            let has_tokens = bearer_tokens.is_some();
            let configured_auth_modes =
                usize::from(has_jwks) + usize::from(has_profile) + usize::from(has_tokens);
            if configured_auth_modes > 1 {
                return Err(PyValueError::new_err(
                    "conflicting Delta Sharing auth modes: specify only one of JWKS (jwks_uri/static_jwks_json), share_profile_json, or bearer_tokens",
                ));
            }

            let presign_backend_norm = presign_backend.trim().to_ascii_lowercase();
            let path_prefix_owned = path_prefix.to_string();
            let host_owned = host.to_string();

            let (tls, auth, presign, provider) = py.detach(move || -> PyResult<_> {
                let tls = build_tls_acceptor(tls_cert_path, tls_key_path, None, None)?;

                let auth = if has_jwks {
                    if jwks_uri
                        .as_deref()
                        .is_some_and(|uri| uri.trim().is_empty())
                    {
                        return Err(PyValueError::new_err("jwks_uri must not be empty"));
                    }
                    if static_jwks_json
                        .as_deref()
                        .is_some_and(|raw| raw.trim().is_empty())
                    {
                        return Err(PyValueError::new_err("static_jwks_json must not be empty"));
                    }
                    let verifier = JwksVerifier::from_config(JwksConfig {
                        jwks_uri,
                        static_jwks_json,
                        ..JwksConfig::default()
                    })
                    .map_err(|err| PyValueError::new_err(err.to_string()))?;
                    DeltaSharingAuth::Jwks(Arc::new(verifier))
                } else if let Some(profile_raw) = share_profile_json {
                    let profile = ShareProfile::from_json(&profile_raw)
                        .map_err(|err| PyValueError::new_err(err.to_string()))?;
                    DeltaSharingAuth::Profile(profile)
                } else if let Some(tokens) = bearer_tokens {
                    if tokens.is_empty() {
                        return Err(PyValueError::new_err(
                            "bearer_tokens must contain at least one token",
                        ));
                    }
                    if tokens.iter().any(|t| t.trim().is_empty()) {
                        return Err(PyValueError::new_err(
                            "bearer_tokens must not contain empty or whitespace-only entries",
                        ));
                    }
                    let entries = tokens
                        .into_iter()
                        .enumerate()
                        .map(|(idx, token)| BearerTokenEntry {
                            token,
                            token_id: Some(format!("token-{idx}")),
                            subject: None,
                            expiration_time: None,
                        })
                        .collect();
                    DeltaSharingAuth::StaticTokens(entries)
                } else {
                    return Err(PyValueError::new_err(
                        "DeltaSharingServerHandle requires bearer_tokens, share_profile_json, or JWKS settings",
                    ));
                };

                let presign = match presign_backend_norm.as_str() {
                    "hmac" => {
                        let secret = hmac_secret.filter(|s| !s.is_empty()).ok_or_else(|| {
                            PyValueError::new_err("hmac_secret is required for hmac backend")
                        })?;
                        let base_url = hmac_base_url
                            .filter(|s| !s.trim().is_empty())
                            .ok_or_else(|| {
                                PyValueError::new_err("hmac_base_url is required for hmac backend")
                            })?;
                        let parsed = Url::parse(&base_url).map_err(|err| {
                            PyValueError::new_err(format!("invalid hmac_base_url: {err}"))
                        })?;
                        if parsed.cannot_be_a_base() {
                            return Err(PyValueError::new_err(
                                "hmac_base_url must be a hierarchical base URL (e.g. https://host/prefix)",
                            ));
                        }
                        PresignBackend::Hmac {
                            signer: HmacSigner::new(secret),
                            base_url,
                        }
                    }
                    "s3" => PresignBackend::S3(S3SignConfig {
                        bucket: s3_bucket
                            .ok_or_else(|| PyValueError::new_err("s3_bucket is required"))?,
                        region: s3_region
                            .ok_or_else(|| PyValueError::new_err("s3_region is required"))?,
                        access_key_id: s3_access_key_id
                            .ok_or_else(|| PyValueError::new_err("s3_access_key_id is required"))?,
                        secret_access_key: s3_secret_access_key.ok_or_else(|| {
                            PyValueError::new_err("s3_secret_access_key is required")
                        })?,
                        session_token: s3_session_token,
                        endpoint: s3_endpoint,
                        virtual_hosted_style: s3_virtual_hosted_style,
                    }),
                    "gcs" => {
                        let private_key_pem = gcs_private_key_pem
                            .filter(|s| !s.trim().is_empty())
                            .ok_or_else(|| {
                                PyValueError::new_err(
                                    "gcs_private_key_pem is required for gcs backend",
                                )
                            })?;
                        PresignBackend::Gcs(GcsSignConfig {
                            bucket: gcs_bucket
                                .ok_or_else(|| PyValueError::new_err("gcs_bucket is required"))?,
                            service_account_email: gcs_service_account_email.ok_or_else(|| {
                                PyValueError::new_err("gcs_service_account_email is required")
                            })?,
                            private_key_pem: Some(private_key_pem),
                            access_token: None,
                            endpoint: gcs_endpoint,
                            kms_key_name: None,
                        })
                    }
                    "azure" => PresignBackend::Azure(AzureSasConfig {
                        account: azure_account
                            .ok_or_else(|| PyValueError::new_err("azure_account is required"))?,
                        container: azure_container
                            .ok_or_else(|| PyValueError::new_err("azure_container is required"))?,
                        access_key_b64: azure_access_key_b64.ok_or_else(|| {
                            PyValueError::new_err("azure_access_key_b64 is required")
                        })?,
                        endpoint: azure_endpoint,
                    }),
                    "oci" => PresignBackend::Oci(OciPresignConfig::Static(OciParConfig {
                        region: oci_region
                            .ok_or_else(|| PyValueError::new_err("oci_region is required"))?,
                        namespace: oci_namespace
                            .ok_or_else(|| PyValueError::new_err("oci_namespace is required"))?,
                        bucket: oci_bucket
                            .ok_or_else(|| PyValueError::new_err("oci_bucket is required"))?,
                        par_token: oci_par_token
                            .ok_or_else(|| PyValueError::new_err("oci_par_token is required"))?,
                        endpoint: oci_endpoint,
                    })),
                    other => {
                        return Err(PyValueError::new_err(format!(
                            "unsupported presign_backend `{other}`; expected hmac, s3, gcs, azure, or oci"
                        )));
                    }
                };

                let provider: Arc<dyn ShareTableProvider> = Arc::new(
                    StaticCatalogProvider::from_json(shares_json.as_deref())
                        .map_err(PyValueError::new_err)?,
                );
                Ok((tls, auth, presign, provider))
            })?;

            let config = DeltaSharingConfig {
                bind,
                tls,
                path_prefix: path_prefix_owned,
                presign_ttl_secs,
                max_request_body_bytes,
                max_connections,
                ..DeltaSharingConfig::default()
            };
            Ok(Self {
                host: host_owned,
                port,
                config,
                auth,
                provider,
                presign: Arc::new(presign),
                running: std::sync::Mutex::new(None),
            })
        }

        /// Bind the TCP listener and spawn the Delta Sharing accept loop, releasing the GIL.
        fn start(&self, py: Python<'_>) -> PyResult<String> {
            py.detach(|| {
                let mut guard = self
                    .running
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(existing) = guard.as_ref() {
                    return Ok(existing.local_addr.to_string());
                }
                let server = DeltaSharingServer::bind(
                    self.config.clone(),
                    self.auth.clone(),
                    Arc::clone(&self.provider),
                    Arc::clone(&self.presign),
                )
                .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
                let local_addr = server
                    .local_addr()
                    .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
                let running = spawn_server(local_addr, move |rx| async move {
                    let _ = server.serve(rx).await;
                });
                *guard = Some(running);
                Ok(local_addr.to_string())
            })
        }

        /// Gracefully stop the running Delta Sharing server (idempotent), releasing the GIL.
        fn stop(&self, py: Python<'_>) -> PyResult<()> {
            py.detach(|| {
                shutdown_server(&self.running);
            });
            Ok(())
        }

        #[getter]
        fn local_addr(&self) -> Option<String> {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.as_ref().map(|r| r.local_addr.to_string())
        }

        #[getter]
        fn is_running(&self) -> bool {
            let guard = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.is_some()
        }

        #[getter]
        fn host(&self) -> &str {
            &self.host
        }

        #[getter]
        fn port(&self) -> u16 {
            self.port
        }

        fn __repr__(&self) -> String {
            let running = self.is_running();
            format!(
                "DeltaSharingServerHandle(host={:?}, port={}, path_prefix={:?}, tls={}, running={})",
                self.host,
                self.port,
                self.config.path_prefix,
                self.config.tls.is_some(),
                running
            )
        }
    }
}

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
struct RunningServer {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
fn parse_bind_addr(host: &str, port: u16) -> PyResult<SocketAddr> {
    let ip: IpAddr = host
        .trim()
        .parse()
        .map_err(|_| PyValueError::new_err(format!("invalid bind IP address `{host}`")))?;
    Ok(SocketAddr::new(ip, port))
}

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
fn build_tls_acceptor(
    cert_path: Option<String>,
    key_path: Option<String>,
    client_ca_path: Option<String>,
    alpn_override: Option<Vec<Vec<u8>>>,
) -> PyResult<Option<TlsAcceptor>> {
    match (cert_path, key_path) {
        (None, None) => Ok(None),
        (Some(cert), Some(key)) => {
            let mtls = match client_ca_path {
                Some(ca) => MtlsConfig {
                    mode: ClientAuthMode::Required,
                    client_ca_path: Some(PathBuf::from(ca)),
                },
                None => MtlsConfig::default(),
            };
            let cfg = TlsConfig {
                cert_path: PathBuf::from(cert),
                key_path: PathBuf::from(key),
                mtls,
                ..TlsConfig::default()
            };
            let acceptor = match alpn_override {
                Some(alpn) => TlsAcceptor::from_config_with_alpn(&cfg, alpn),
                None => TlsAcceptor::from_config(&cfg),
            }
            .map_err(|err| PyValueError::new_err(format!("invalid TLS configuration: {err}")))?;
            Ok(Some(acceptor))
        }
        _ => Err(PyValueError::new_err(
            "tls_cert_path and tls_key_path must both be provided to enable TLS",
        )),
    }
}

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
fn spawn_server<F, Fut>(local_addr: SocketAddr, runner: F) -> RunningServer
where
    F: FnOnce(watch::Receiver<bool>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = runtime_handle().spawn(runner(shutdown_rx));
    RunningServer {
        local_addr,
        shutdown_tx,
        task,
    }
}

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
fn abort_server_nonblocking(slot: &Mutex<Option<RunningServer>>) {
    let running = slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(srv) = running {
        let _ = srv.shutdown_tx.send(true);
        srv.task.abort();
    }
}

#[cfg(any(feature = "pgwire", feature = "delta-sharing", feature = "flight"))]
fn shutdown_server(slot: &Mutex<Option<RunningServer>>) {
    let running = slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(srv) = running {
        let _ = srv.shutdown_tx.send(true);
        let abort_handle = srv.task.abort_handle();
        let rt = runtime_handle();
        let wait_fut = async move {
            if tokio::time::timeout(Duration::from_secs(3), srv.task)
                .await
                .is_err()
            {
                abort_handle.abort();
            }
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            let _ = std::thread::scope(|s| s.spawn(|| rt.block_on(wait_fut)).join());
        } else {
            rt.block_on(wait_fut);
        }
    }
}

#[pymodule(name = "_native", gil_used = false)]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    configure_runtime(RuntimeConfig {
        label: "wire",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("FREE_THREADED", cfg!(Py_GIL_DISABLED))?;
    m.add("GIL_USED", false)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    #[cfg(feature = "pgwire")]
    m.add_class::<pgwire_bridge::PgWireServerHandle>()?;
    #[cfg(feature = "delta-sharing")]
    m.add_class::<delta_sharing_bridge::DeltaSharingServerHandle>()?;
    #[cfg(feature = "flight")]
    {
        m.add_class::<flight_bridge::FlightServerHandle>()?;
        m.add_class::<flight_bridge::FlightSqlServerHandle>()?;
    }
    Ok(())
}
